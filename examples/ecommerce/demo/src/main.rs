//! Lightweight CLI driver for the **Chronos E-Commerce** microservices.
//!
//! Usage:
//! - Standalone in-memory demo (zero Docker required):
//!   `cargo run -p ecommerce-demo`
//! - Live remote Docker demo (fires `SeedStock` + Happy Path + Saga Rollback + Idempotency Replay
//!   against running gRPC services so you can inspect live flows in Chronos Inspector at
//!   `http://localhost:3000` and Jaeger at `http://localhost:16686`):
//!   `cargo run -p ecommerce-demo -- --remote`

use std::sync::Arc;

use chronos_core::prelude::*;
use chronos_grpc::prelude::*;
use ecommerce_contracts::inventory::v1::inventory_service_client::InventoryServiceClient;
use ecommerce_contracts::inventory::v1::{GetStockRequest, SeedStockRequest};
use ecommerce_contracts::order::v1::order_service_client::OrderServiceClient;
use ecommerce_contracts::order::v1::{GetOrderRequest, ListOrdersRequest, PlaceOrderRequest};
use ecommerce_demo::cluster::EcommerceCluster;
use order_svc::projection::OrderViewStore;
use tonic::Request;
use tonic::transport::Channel;
use tracing::info;
use uuid::Uuid;

const PAYMENT_LIMIT_CENTS: u64 = 50_000;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info")),
        )
        .init();

    let remote = std::env::args().any(|a| a == "--remote");
    if remote {
        run_remote_demo().await
    } else {
        run_standalone_demo().await
    }
}

async fn run_standalone_demo() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    info!("=== Chronos E-Commerce Standalone Demo (In-Memory) ===");
    let order_store = Arc::new(InMemoryEventStore::new());
    let checkpoints = Arc::new(InMemoryCheckpointStore::new());
    let views = OrderViewStore::InMemory(Arc::new(InMemoryReadStore::new()));

    let mut cluster = EcommerceCluster::start(
        Arc::clone(&order_store),
        Arc::clone(&checkpoints),
        views,
        PAYMENT_LIMIT_CENTS,
    )
    .await?;

    cluster
        .inventory_client
        .seed_stock(SeedStockRequest {
            sku: "RUST-BOOK".to_owned(),
            quantity: 10,
        })
        .await?;

    // 1. Happy path ($25.00)
    let ok = cluster
        .order_client
        .place_order(with_trace(
            PlaceOrderRequest {
                order_id: "ord-demo-1".to_owned(),
                customer_id: "cust-alice".to_owned(),
                sku: "RUST-BOOK".to_owned(),
                quantity: 2,
                total_cents: 2500,
            },
            "demo-happy-1",
            "idem-demo-1",
        ))
        .await?
        .into_inner();
    info!(
        order_id = ok.order_id,
        status = ok.status,
        detail = ok.detail,
        "happy path complete"
    );

    // 2. Payment declined -> Saga compensation ($999.00 > $500 limit)
    let declined = cluster
        .order_client
        .place_order(with_trace(
            PlaceOrderRequest {
                order_id: "ord-demo-2".to_owned(),
                customer_id: "cust-bob".to_owned(),
                sku: "RUST-BOOK".to_owned(),
                quantity: 1,
                total_cents: 99_900,
            },
            "demo-rollback-2",
            "idem-demo-2",
        ))
        .await?
        .into_inner();
    info!(
        order_id = declined.order_id,
        status = declined.status,
        detail = declined.detail,
        "saga compensation complete"
    );

    let stock = cluster
        .inventory_client
        .get_stock(GetStockRequest {
            sku: "RUST-BOOK".to_owned(),
        })
        .await?
        .into_inner();
    info!(
        sku = stock.sku,
        available = stock.available,
        reserved = stock.reserved,
        "final stock"
    );

    let view = cluster
        .order_client
        .get_order(GetOrderRequest {
            order_id: "ord-demo-1".to_owned(),
        })
        .await?
        .into_inner();
    info!(
        order_id = view.order_id,
        status = view.status,
        "queried CQRS read model"
    );

    Ok(())
}

#[allow(clippy::too_many_lines)]
async fn run_remote_demo() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let inventory_url =
        std::env::var("INVENTORY_URL").unwrap_or_else(|_| "http://127.0.0.1:50051".to_owned());
    let order_url =
        std::env::var("ORDER_URL").unwrap_or_else(|_| "http://127.0.0.1:50053".to_owned());

    info!(
        inventory_url,
        order_url, "connecting to remote E-Commerce gRPC services"
    );
    let inv_ch = Channel::from_shared(inventory_url)?.connect().await?;
    let ord_ch = Channel::from_shared(order_url)?.connect().await?;

    let mut inv_client = InventoryServiceClient::with_interceptor(
        inv_ch,
        ClientMetadataInterceptor::from_task_local(),
    );
    let mut ord_client =
        OrderServiceClient::with_interceptor(ord_ch, ClientMetadataInterceptor::from_task_local());

    // 1. Seed stock
    let seeded = inv_client
        .seed_stock(with_trace(
            SeedStockRequest {
                sku: "RUST-BOOK".to_owned(),
                quantity: 10,
            },
            "remote-seed",
            &format!("seed-{}", Uuid::new_v4()),
        ))
        .await?
        .into_inner();
    info!(
        sku = seeded.sku,
        available = seeded.available,
        "seeded inventory-svc"
    );

    // 2. Happy path order ($25.00)
    let id1 = format!("ord-{}", &Uuid::new_v4().simple().to_string()[..6]);
    let idem1 = format!("place-{id1}");
    let r1 = ord_client
        .place_order(with_trace(
            PlaceOrderRequest {
                order_id: id1.clone(),
                customer_id: "cust-alice".to_owned(),
                sku: "RUST-BOOK".to_owned(),
                quantity: 1,
                total_cents: 2500,
            },
            &format!("flow-{id1}"),
            &idem1,
        ))
        .await?
        .into_inner();
    info!(
        order_id = r1.order_id,
        status = r1.status,
        detail = r1.detail,
        "happy path order"
    );

    // 3. Idempotent retry with exact same key
    let r1_dup = ord_client
        .place_order(with_trace(
            PlaceOrderRequest {
                order_id: id1.clone(),
                customer_id: "cust-alice".to_owned(),
                sku: "RUST-BOOK".to_owned(),
                quantity: 1,
                total_cents: 2500,
            },
            &format!("flow-{id1}-retry"),
            &idem1,
        ))
        .await?
        .into_inner();
    info!(
        order_id = r1_dup.order_id,
        status = r1_dup.status,
        "idempotent replay response"
    );

    // 4. Payment declined Saga rollback ($999.00)
    let id2 = format!("ord-{}", &Uuid::new_v4().simple().to_string()[..6]);
    let r2 = ord_client
        .place_order(with_trace(
            PlaceOrderRequest {
                order_id: id2.clone(),
                customer_id: "cust-bob".to_owned(),
                sku: "RUST-BOOK".to_owned(),
                quantity: 1,
                total_cents: 99_900,
            },
            &format!("flow-{id2}"),
            &format!("place-{id2}"),
        ))
        .await?
        .into_inner();
    info!(
        order_id = r2.order_id,
        status = r2.status,
        detail = r2.detail,
        "saga rollback order"
    );

    // 5. List CQRS read model
    let list = ord_client
        .list_orders(ListOrdersRequest {})
        .await?
        .into_inner();
    info!(
        total_orders = list.orders.len(),
        "done! Inspect live topology & Kafka CloudEvents at http://localhost:3000 and Jaeger at http://localhost:16686"
    );
    Ok(())
}

fn with_trace<T>(payload: T, correlation_id: &str, idempotency_key: &str) -> Request<T> {
    let trace_id = Uuid::new_v7(uuid::Timestamp::now(uuid::NoContext))
        .simple()
        .to_string();
    let span_id = &trace_id[..16];
    let traceparent = format!("00-{trace_id}-{span_id}-01");

    let meta = Metadata::with_correlation_id(correlation_id)
        .traceparent(traceparent)
        .idempotency_key(idempotency_key);
    let mut req = Request::new(payload);
    let _ = inject_metadata(&meta, req.metadata_mut());
    req
}
