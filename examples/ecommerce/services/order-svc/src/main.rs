//! Standalone `order-svc` gRPC server + background `OutboxRelay` binary.
//!
//! Run independently (after starting `inventory-svc`, `payment-svc`, Postgres, and Redpanda):
//! ```bash
//! ORDER_ADDR=0.0.0.0:50053 \
//! INVENTORY_URL=http://127.0.0.1:50051 \
//! PAYMENT_URL=http://127.0.0.1:50052 \
//! CHRONOS_KAFKA_BROKERS=localhost:19092 \
//! cargo run -p order-svc
//! ```

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use chronos_broker_kafka::prelude::*;
use chronos_core::prelude::*;
use chronos_store_pg::prelude::*;
use order_svc::projection::{ORDER_SUMMARY_PROJECTION_NAME, OrderViewStore};
use sqlx::postgres::PgPoolOptions;
use tokio::sync::watch;
use tokio::time::sleep;
use tonic::transport::{Channel, Server};
use tracing::info;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    ecommerce_contracts::telemetry::init_service_tracing("order-svc");

    let addr: SocketAddr = std::env::var("ORDER_ADDR")
        .unwrap_or_else(|_| "127.0.0.1:50053".to_owned())
        .parse()?;
    let inventory_url =
        std::env::var("INVENTORY_URL").unwrap_or_else(|_| "http://127.0.0.1:50051".to_owned());
    let payment_url =
        std::env::var("PAYMENT_URL").unwrap_or_else(|_| "http://127.0.0.1:50052".to_owned());
    let write_url = std::env::var("ORDER_WRITE_DB_URL")
        .or_else(|_| std::env::var("CHRONOS_WRITE_DB_URL"))
        .unwrap_or_else(|_| {
            "postgres://chronos:chronos_dev_password@localhost:5432/order_write_db".to_owned()
        });
    let read_url = std::env::var("ORDER_READ_DB_URL")
        .or_else(|_| std::env::var("CHRONOS_READ_DB_URL"))
        .unwrap_or_else(|_| {
            "postgres://chronos:chronos_dev_password@localhost:5432/order_read_db".to_owned()
        });

    let write_pool = PgPoolOptions::new()
        .max_connections(10)
        .connect(&write_url)
        .await?;
    let read_pool = PgPoolOptions::new()
        .max_connections(10)
        .connect(&read_url)
        .await?;

    let store = Arc::new(PgEventStore::new(write_pool.clone()));
    let checkpoints = Arc::new(PgCheckpointStore::new(read_pool.clone()));
    store.init_schema().await?;
    checkpoints.init_schema().await?;

    // Start background OutboxRelay & PgMaintenanceWorker under PostgreSQL advisory-lock
    // leader election so multiple identical `order-svc` pods never duplicate work.
    let (_bg_shutdown_tx, bg_shutdown_rx) = watch::channel(false);
    let maintenance = Arc::new(PgMaintenanceWorker::with_config(
        Arc::clone(&store),
        PgMaintenanceConfig::default().with_leader_election("order-svc:pg-maintenance"),
    ));
    let _maintenance_handle = maintenance.spawn(bg_shutdown_rx.clone());

    if let Ok(brokers) = std::env::var("CHRONOS_KAFKA_BROKERS")
        && !brokers.is_empty()
    {
        let publisher = Arc::new(KafkaPublisher::new(
            &KafkaPublisherConfig::new(&brokers).client_id("order-svc-outbox"),
        )?);
        let relay = Arc::new(OutboxRelay::new(Arc::clone(&store), publisher));
        let election = PgLeaderElection::new(write_pool, "order-svc:outbox-relay");
        info!(
            service = "order-svc",
            brokers, "starting leader-elected OutboxRelay for CloudEvents v1.0"
        );
        let relay_shutdown_rx = bg_shutdown_rx.clone();
        tokio::spawn(async move {
            let _ = election
                .run_as_leader(relay_shutdown_rx, |rx| {
                    let relay = Arc::clone(&relay);
                    async move { relay.run(rx).await }
                })
                .await;
        });
    }

    let views = OrderViewStore::Postgres(PgProtoReadStore::new(
        read_pool,
        ORDER_SUMMARY_PROJECTION_NAME,
    ));
    let inv_channel = connect_with_retry(&inventory_url, 30).await?;
    let pay_channel = connect_with_retry(&payment_url, 30).await?;

    let (svc, _runner) =
        order_svc::build_grpc_server(store, checkpoints, views, inv_channel, pay_channel).await?;

    info!(service = "order-svc", %addr, "listening for gRPC requests");
    Server::builder().add_service(svc).serve(addr).await?;
    Ok(())
}

async fn connect_with_retry(
    url: &str,
    max_attempts: u32,
) -> Result<Channel, Box<dyn std::error::Error + Send + Sync>> {
    let mut last_err: Option<tonic::transport::Error> = None;
    for attempt in 1..=max_attempts {
        match Channel::from_shared(url.to_owned())?.connect().await {
            Ok(channel) => return Ok(channel),
            Err(err) => {
                last_err = Some(err);
                if attempt < max_attempts {
                    sleep(Duration::from_millis(500)).await;
                }
            }
        }
    }
    Err(Box::new(last_err.expect("at least one attempt")))
}
