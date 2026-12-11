//! Standalone `notification-svc` Kafka `CloudEvents` consumer binary.
//!
//! Run independently (with `docker compose up -d --wait`):
//! ```bash
//! cargo run -p notification-svc
//! ```

use std::sync::Arc;

use chronos_broker_kafka::prelude::*;
use chronos_core::prelude::*;
use chronos_store_pg::prelude::*;
use ecommerce_contracts::ORDERS_EVENTS_TOPIC;
use notification_svc::NotificationHandler;
use sqlx::postgres::PgPoolOptions;
use tokio::sync::watch;
use tracing::info;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info")),
        )
        .init();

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
    let store = PgEventStore::new(pool.clone());
    store.init_schema().await?;

    let inbox = Arc::new(PgInboxStore::new(pool));
    let dlq_publisher = Arc::new(KafkaPublisher::new(&KafkaPublisherConfig::new(&brokers))?);
    let processor = Arc::new(ConsumerProcessor::new(
        group_id.clone(),
        Arc::new(NotificationHandler::new()),
        inbox,
        Arc::clone(&dlq_publisher),
        RetryPolicy::default(),
    ));

    let worker = KafkaConsumerWorker::new(
        &KafkaConsumerConfig::new(&brokers, &group_id, vec![ORDERS_EVENTS_TOPIC.to_owned()]),
        processor,
        dlq_publisher,
        ".dlq",
    )?;

    let (_tx, rx) = watch::channel(false);
    info!(
        service = "notification-svc",
        brokers,
        group_id,
        topic = ORDERS_EVENTS_TOPIC,
        "starting Kafka CloudEvents consumer"
    );
    worker.run(rx).await?;
    Ok(())
}
