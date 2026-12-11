//! Runnable Chronos E-Commerce Saga Showcase CLI.
//!
//! Usage:
//! - Standalone (Zero-Extra-DB + In-Memory broker, no Docker needed):
//!   `cargo run -p ecommerce-saga`
//! - Live Infrastructure (PostgreSQL Write DB + Dedicated Read DB #2 + Redpanda):
//!   `docker compose up -d && cargo run -p ecommerce-saga -- --live`

use std::sync::Arc;

use chronos_broker_kafka::prelude::*;
use chronos_core::prelude::*;
use chronos_grpc::prelude::*;
use chronos_proto::cloudevents::{ATTR_CORRELATION_ID, attr_str, decode_data};
use chronos_store_pg::prelude::*;
use ecommerce_saga::cluster::EcommerceCluster;
use ecommerce_saga::order::OrderViewStore;
use ecommerce_saga::pb::{
    GetOrderRequest, GetStockRequest, OrderLifecycleIntegrationEvent, PlaceOrderRequest,
    SeedStockRequest,
};
use sqlx::postgres::PgPoolOptions;
use tonic::Request;
use tracing::info;

const PAYMENT_LIMIT_CENTS: u64 = 50_000; // $500.00 max charge

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info")),
        )
        .init();

    let live_mode = std::env::args().any(|arg| arg == "--live")
        || std::env::var("CHRONOS_LIVE").is_ok_and(|v| v == "1" || v == "true");

    if live_mode {
        run_live_demo().await
    } else {
        run_standalone_demo().await
    }
}

async fn run_standalone_demo() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    info!("=== Chronos E-Commerce Showcase (Standalone Zero-Extra-DB Mode) ===");

    let order_store = Arc::new(InMemoryEventStore::new());
    let order_checkpoints = Arc::new(InMemoryCheckpointStore::new());
    let order_views = OrderViewStore::InMemory(Arc::new(InMemoryReadStore::new()));
    let broker = Arc::new(InMemoryBroker::new());

    let mut cluster = EcommerceCluster::start(
        Arc::clone(&order_store),
        Arc::clone(&order_checkpoints),
        order_views,
        PAYMENT_LIMIT_CENTS,
    )
    .await?;

    execute_scenarios(&mut cluster).await?;

    // Relay external CNCF CloudEvents v1.0 from the Transactional Outbox!
    let relay = OutboxRelay::new(Arc::clone(&order_store), Arc::clone(&broker));
    let relayed = relay.drain().await?;
    info!(relayed, "OutboxRelay published CNCF CloudEvents v1.0");
    for env in broker.published().await {
        if let Some(ce) = &env.event {
            let payload: OrderLifecycleIntegrationEvent = decode_data(ce)?;
            info!(
                topic = env.topic,
                ce_id = ce.id,
                ce_type = ce.r#type,
                ce_source = ce.source,
                correlation_id = attr_str(ce, ATTR_CORRELATION_ID).unwrap_or(""),
                order_id = payload.order_id,
                status = payload.status,
                "published CloudEvent"
            );
        }
    }

    cluster.shutdown();
    info!("=== Standalone Showcase Complete ===");
    Ok(())
}

async fn run_live_demo() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    info!("=== Chronos E-Commerce Showcase (LIVE PostgreSQL 2-DB + Redpanda Mode) ===");

    let write_url = std::env::var("CHRONOS_WRITE_DB_URL").unwrap_or_else(|_| {
        "postgres://chronos:chronos_dev_password@localhost:5432/chronos_write".to_owned()
    });
    let read_url = std::env::var("CHRONOS_READ_DB_URL").unwrap_or_else(|_| {
        "postgres://chronos:chronos_dev_password@localhost:5432/chronos_read".to_owned()
    });
    let brokers =
        std::env::var("CHRONOS_KAFKA_BROKERS").unwrap_or_else(|_| "localhost:19092".to_owned());

    let write_pool = PgPoolOptions::new()
        .max_connections(10)
        .connect(&write_url)
        .await?;
    let read_pool = PgPoolOptions::new()
        .max_connections(10)
        .connect(&read_url)
        .await?;

    let order_store = Arc::new(PgEventStore::new(write_pool));
    let order_checkpoints = Arc::new(PgCheckpointStore::new(read_pool.clone()));
    order_store.reset_schema().await?;
    order_checkpoints.reset_schema().await?;

    let order_views =
        OrderViewStore::Postgres(PgProtoReadStore::new(read_pool, "ecommerce_order_summary"));

    let mut cluster = EcommerceCluster::start(
        Arc::clone(&order_store),
        Arc::clone(&order_checkpoints),
        order_views,
        PAYMENT_LIMIT_CENTS,
    )
    .await?;

    execute_scenarios(&mut cluster).await?;

    // Relay external CNCF CloudEvents v1.0 straight to live Redpanda / Kafka!
    let publisher = Arc::new(KafkaPublisher::new(&KafkaPublisherConfig::new(&brokers))?);
    let relay = OutboxRelay::new(Arc::clone(&order_store), publisher);
    let relayed = relay.drain().await?;
    info!(
        relayed,
        brokers, "OutboxRelay published CNCF CloudEvents v1.0 to Redpanda/Kafka"
    );

    cluster.shutdown();
    info!("=== Live Showcase Complete ===");
    Ok(())
}

async fn execute_scenarios<S, C>(
    cluster: &mut EcommerceCluster<S, C>,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>>
where
    S: EventStore + 'static,
    C: CheckpointStore + 'static,
{
    // Seed 5 units of RUST-BOOK into inventory-svc via gRPC.
    let seeded = cluster
        .inventory_client
        .seed_stock(SeedStockRequest {
            sku: "RUST-BOOK".to_owned(),
            quantity: 5,
        })
        .await?
        .into_inner();
    info!(
        sku = seeded.sku,
        available = seeded.available,
        "seeded inventory"
    );

    // -----------------------------------------------------------------------
    // Scenario A: Happy Path ($45.00 <= $500.00 limit)
    // -----------------------------------------------------------------------
    let meta_a = Metadata::with_correlation_id("corr-happy-path")
        .traceparent("00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01");
    let req_a = Request::new(PlaceOrderRequest {
        order_id: "ord-1001".to_owned(),
        customer_id: "cust-alice".to_owned(),
        sku: "RUST-BOOK".to_owned(),
        quantity: 1,
        total_cents: 4_500,
    })
    .with_chronos_metadata(&meta_a)?;

    let resp_a = cluster.order_client.place_order(req_a).await?.into_inner();
    let view_a = cluster
        .order_client
        .get_order(GetOrderRequest {
            order_id: "ord-1001".to_owned(),
        })
        .await?
        .into_inner();
    let stock_a = cluster
        .inventory_client
        .get_stock(GetStockRequest {
            sku: "RUST-BOOK".to_owned(),
        })
        .await?
        .into_inner();

    info!(
        order_id = resp_a.order_id,
        status = resp_a.status,
        compacted_rows = resp_a.write_db_event_count,
        read_model_status = view_a.status,
        remaining_stock = stock_a.available,
        "Scenario A (Happy Path) succeeded"
    );

    // -----------------------------------------------------------------------
    // Scenario B: Saga Rollback ($999.00 > $500.00 limit -> Payment Declined!)
    // -----------------------------------------------------------------------
    let meta_b = Metadata::with_correlation_id("corr-saga-rollback")
        .traceparent("00-11111111111111111111111111111111-2222222222222222-01");
    let req_b = Request::new(PlaceOrderRequest {
        order_id: "ord-1002".to_owned(),
        customer_id: "cust-bob".to_owned(),
        sku: "RUST-BOOK".to_owned(),
        quantity: 2,
        total_cents: 99_900,
    })
    .with_chronos_metadata(&meta_b)?;

    let resp_b = cluster.order_client.place_order(req_b).await?.into_inner();
    let view_b = cluster
        .order_client
        .get_order(GetOrderRequest {
            order_id: "ord-1002".to_owned(),
        })
        .await?
        .into_inner();
    let stock_b = cluster
        .inventory_client
        .get_stock(GetStockRequest {
            sku: "RUST-BOOK".to_owned(),
        })
        .await?
        .into_inner();

    info!(
        order_id = resp_b.order_id,
        status = resp_b.status,
        detail = resp_b.detail,
        read_model_status = view_b.status,
        restored_stock = stock_b.available,
        "Scenario B (Saga Compensation Rollback) restored inventory cleanly"
    );

    Ok(())
}
