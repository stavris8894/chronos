//! Standalone `notification-svc` binary:
//! - Consumes `ecommerce.orders.v1` `CloudEvents` v1.0 from Kafka/Redpanda with
//!   `PgInboxStore` deduplication and persists dispatched notifications in `notification_db`.
//! - Serves `NotificationService/ListNotifications` over gRPC (`NOTIFICATION_ADDR`, default `:50054`)
//!   so clients/CLI can query sent notifications.

use std::net::SocketAddr;
use std::sync::Arc;

use chronos_broker_kafka::prelude::*;
use chronos_core::prelude::*;
use chronos_store_pg::prelude::*;
use ecommerce_contracts::ORDERS_EVENTS_TOPIC;
use notification_svc::{NotificationHandler, PgNotificationStore, build_grpc_server};
use sqlx::postgres::PgPoolOptions;
use tokio::sync::watch;
use tonic::transport::Server;
use tracing::info;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    ecommerce_contracts::telemetry::init_service_tracing("notification-svc");

    let addr: SocketAddr = std::env::var("NOTIFICATION_ADDR")
        .unwrap_or_else(|_| "0.0.0.0:50054".to_owned())
        .parse()?;
    let brokers =
        std::env::var("CHRONOS_KAFKA_BROKERS").unwrap_or_else(|_| "localhost:19092".to_owned());
    let group_id =
        std::env::var("NOTIFICATION_GROUP_ID").unwrap_or_else(|_| "notification-svc".to_owned());
    let db_url = std::env::var("NOTIFICATION_DB_URL")
        .or_else(|_| std::env::var("CHRONOS_WRITE_DB_URL"))
        .unwrap_or_else(|_| {
            "postgres://chronos:chronos_dev_password@localhost:5432/notification_db".to_owned()
        });

    let pool = PgPoolOptions::new()
        .max_connections(5)
        .connect(&db_url)
        .await?;
    let event_store = PgEventStore::new(pool.clone());
    event_store.init_schema().await?;

    let notif_store = Arc::new(PgNotificationStore::new(pool.clone()));
    notif_store.init_schema().await?;

    let inbox = Arc::new(PgInboxStore::new(pool));
    let dlq_publisher = Arc::new(KafkaPublisher::new(&KafkaPublisherConfig::new(&brokers))?);
    let processor = Arc::new(ConsumerProcessor::new(
        group_id.clone(),
        Arc::new(NotificationHandler::with_store(
            Arc::clone(&notif_store) as Arc<_>
        )),
        inbox,
        Arc::clone(&dlq_publisher),
        RetryPolicy::default(),
    ));

    let workers: usize = std::env::var("NOTIFICATION_WORKERS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(1);
    let start_offset = match std::env::var("NOTIFICATION_START_OFFSET")
        .unwrap_or_default()
        .to_ascii_lowercase()
        .as_str()
    {
        "committed_or_earliest" | "committed-or-earliest" => StartOffset::CommittedOrEarliest,
        "earliest" => StartOffset::Earliest,
        "latest" => StartOffset::Latest,
        _ => StartOffset::CommittedOrLatest,
    };

    let worker = KafkaConsumerWorker::new(
        &KafkaConsumerConfig::new(&brokers, &group_id, vec![ORDERS_EVENTS_TOPIC.to_owned()])
            .workers(workers)
            .start_offset(start_offset),
        processor,
        dlq_publisher,
        ".dlq",
    )?;

    let (_tx, rx) = watch::channel(false);
    let grpc_svc = build_grpc_server(notif_store);

    info!(
        service = "notification-svc",
        %addr,
        brokers,
        group_id,
        workers = worker.worker_count(),
        ?start_offset,
        topic = ORDERS_EVENTS_TOPIC,
        "starting Kafka CloudEvents consumer + NotificationService gRPC query server"
    );

    tokio::try_join!(
        async {
            worker
                .run(rx)
                .await
                .map_err(|e| Box::new(e) as Box<dyn std::error::Error + Send + Sync>)
        },
        async {
            Server::builder()
                .add_service(grpc_svc)
                .serve(addr)
                .await
                .map_err(|e| Box::new(e) as Box<dyn std::error::Error + Send + Sync>)
        }
    )?;

    Ok(())
}
