//! Standalone `payment-svc` gRPC server binary.
//!
//! Uses its own dedicated PostgreSQL database when `PAYMENT_DB_URL` is set
//! (Database-per-Service pattern), or falls back to `InMemoryEventStore` for
//! zero-Docker local runs.
//!
//! ```bash
//! PAYMENT_ADDR=0.0.0.0:50052 \
//! PAYMENT_DB_URL=postgres://chronos:chronos_dev_password@localhost:5432/payment_db \
//! PAYMENT_LIMIT_CENTS=50000 \
//! cargo run -p payment-svc
//! ```

use std::net::SocketAddr;
use std::sync::Arc;

use chronos_core::prelude::*;
use chronos_store_pg::prelude::*;
use sqlx::postgres::PgPoolOptions;
use tonic::transport::Server;
use tracing::info;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info")),
        )
        .init();

    let addr: SocketAddr = std::env::var("PAYMENT_ADDR")
        .unwrap_or_else(|_| "127.0.0.1:50052".to_owned())
        .parse()?;
    let limit_cents: u64 = std::env::var("PAYMENT_LIMIT_CENTS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(50_000);

    if let Ok(db_url) = std::env::var("PAYMENT_DB_URL")
        && !db_url.is_empty()
    {
        let pool = PgPoolOptions::new()
            .max_connections(10)
            .connect(&db_url)
            .await?;
        let store = Arc::new(PgEventStore::new(pool));
        store.init_schema().await?;
        let checkpoints = Arc::new(InMemoryCheckpointStore::new());
        let svc = payment_svc::build_grpc_server(store, checkpoints, limit_cents);

        info!(
            service = "payment-svc",
            %addr,
            limit_cents,
            storage = "postgres (payment_db)",
            "listening for gRPC requests"
        );
        Server::builder().add_service(svc).serve(addr).await?;
    } else {
        let store = Arc::new(InMemoryEventStore::new());
        let checkpoints = Arc::new(InMemoryCheckpointStore::new());
        let svc = payment_svc::build_grpc_server(store, checkpoints, limit_cents);

        info!(
            service = "payment-svc",
            %addr,
            limit_cents,
            storage = "in-memory",
            "listening for gRPC requests"
        );
        Server::builder().add_service(svc).serve(addr).await?;
    }

    Ok(())
}
