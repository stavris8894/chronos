//! Standalone **Chronos Flow Inspector** binary.
//!
//! Environment variables:
//! - `CHRONOS_INSPECTOR_BIND`: Bind address (default: `0.0.0.0:3000`)
//! - `CHRONOS_KAFKA_BROKERS`: Optional comma-separated Kafka/Redpanda brokers for
//!   dynamic topic discovery & generic `CloudEvents` v1.0 observation
//! - `CHRONOS_INSPECTOR_TOPICS`: Optional comma-separated topic allowlist (default:
//!   auto-discover all non-internal topics)

use std::net::SocketAddr;

use chronos_inspector::kafka::spawn_kafka_observer;
use chronos_inspector::server::build_router;
use chronos_inspector::state::InspectorState;
use tokio::net::TcpListener;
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

    let bind: SocketAddr = std::env::var("CHRONOS_INSPECTOR_BIND")
        .unwrap_or_else(|_| "0.0.0.0:3000".to_owned())
        .parse()?;
    let kafka_brokers = std::env::var("CHRONOS_KAFKA_BROKERS").unwrap_or_default();
    let topic_filter: Option<Vec<String>> = std::env::var("CHRONOS_INSPECTOR_TOPICS")
        .ok()
        .map(|raw| {
            raw.split(',')
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(ToOwned::to_owned)
                .collect::<Vec<_>>()
        })
        .filter(|v| !v.is_empty());

    let state = InspectorState::new(kafka_brokers.clone());
    let (_shutdown_tx, shutdown_rx) = watch::channel(false);

    if !kafka_brokers.is_empty() {
        spawn_kafka_observer(
            kafka_brokers.clone(),
            topic_filter,
            state.clone(),
            shutdown_rx,
        );
    }

    let router = build_router(state);
    let listener = TcpListener::bind(bind).await?;
    info!(
        url = %format!("http://{bind}"),
        kafka_brokers = if kafka_brokers.is_empty() { "disabled" } else { &kafka_brokers },
        "Chronos Standalone Flow Inspector ready"
    );

    axum::serve(listener, router).await?;
    Ok(())
}
