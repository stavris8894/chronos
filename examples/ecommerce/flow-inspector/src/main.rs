//! Runnable **Chronos E-Commerce Flow Inspector** & Local Multi-Service Launcher.
//!
//! Boots the 4 independent microservice crates (`inventory-svc`, `payment-svc`,
//! `order-svc`, `notification-svc`) together with a decoupled `TracingFlowLayer`
//! streaming live inter-service flows into the Flow Inspector Web UI.
//!
//! Usage:
//! - Standalone CLI demo (Zero-Extra-DB + In-Memory broker, no Docker needed):
//!   `cargo run -p ecommerce-flow-inspector`
//! - Live Flow Inspector Web UI (`http://127.0.0.1:3000`):
//!   `cargo run -p ecommerce-flow-inspector -- --ui`
//! - Live Infrastructure + Flow Inspector UI (PostgreSQL 2-DB + Redpanda):
//!   `docker compose up -d --wait && cargo run -p ecommerce-flow-inspector -- --ui --live`

use std::net::SocketAddr;
use std::sync::Arc;

use chronos_broker_kafka::prelude::*;
use chronos_core::prelude::*;
use chronos_grpc::prelude::*;
use chronos_proto::cloudevents::{ATTR_CORRELATION_ID, attr_str, decode_data};
use chronos_store_pg::prelude::*;
use ecommerce_contracts::ORDERS_EVENTS_TOPIC;
use ecommerce_contracts::events::v1::OrderLifecycleIntegrationEvent;
use ecommerce_contracts::inventory::v1::{GetStockRequest, SeedStockRequest};
use ecommerce_contracts::order::v1::{GetOrderRequest, PlaceOrderRequest};
use ecommerce_contracts::telemetry::RemoteTelemetryLayer;
use ecommerce_flow_inspector::cluster::EcommerceCluster;
use ecommerce_flow_inspector::telemetry::{TelemetryHub, TracingFlowLayer};
use ecommerce_flow_inspector::ui::{
    NotificationStats, ObservingInboxStore, ObservingPublisher, TrackingNotificationHandler,
    UiState, build_router,
};
use notification_svc::NotificationHandler;
use order_svc::projection::{ORDER_SUMMARY_PROJECTION_NAME, OrderViewStore};
use sqlx::postgres::PgPoolOptions;
use tokio::net::TcpListener;
use tokio::sync::watch;
use tonic::Request;
use tracing::info;
use tracing_subscriber::EnvFilter;
use tracing_subscriber::layer::SubscriberExt as _;
use tracing_subscriber::util::SubscriberInitExt as _;
use uuid::Uuid;

const PAYMENT_LIMIT_CENTS: u64 = 50_000; // $500.00 max charge

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let telemetry = Arc::new(TelemetryHub::new());
    let otlp_url = std::env::var("OTEL_EXPORTER_OTLP_ENDPOINT")
        .ok()
        .filter(|s| !s.trim().is_empty());
    let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info"));
    tracing_subscriber::registry()
        .with(filter)
        .with(tracing_subscriber::fmt::layer())
        .with(TracingFlowLayer::new(Arc::clone(&telemetry)))
        .with(RemoteTelemetryLayer::new("flow-inspector", None, otlp_url))
        .init();

    let args: Vec<String> = std::env::args().collect();
    let live_mode = args.iter().any(|arg| arg == "--live")
        || std::env::var("CHRONOS_LIVE").is_ok_and(|v| v == "1" || v == "true");
    let ui_mode = args.iter().any(|arg| arg == "--ui")
        || std::env::var("CHRONOS_UI").is_ok_and(|v| v == "1" || v == "true");
    let remote_mode = args.iter().any(|arg| arg == "--remote")
        || (std::env::var("ORDER_URL").is_ok() && std::env::var("INVENTORY_URL").is_ok());
    let ui_port: u16 = args
        .windows(2)
        .find(|w| w[0] == "--port")
        .and_then(|w| w[1].parse().ok())
        .or_else(|| std::env::var("CHRONOS_UI_PORT").ok()?.parse().ok())
        .unwrap_or(3000);

    match (ui_mode, live_mode, remote_mode) {
        (_, _, true) => run_ui_remote(ui_port, telemetry).await,
        (true, false, false) => run_ui_standalone(ui_port, telemetry).await,
        (true, true, false) => run_ui_live(ui_port, telemetry).await,
        (false, false, false) => run_standalone_demo().await,
        (false, true, false) => run_live_demo().await,
    }
}

async fn run_ui_standalone(
    port: u16,
    telemetry: Arc<TelemetryHub>,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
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

    seed_initial_stock(&mut cluster, 10).await?;

    let stats = Arc::new(NotificationStats::new());
    let inbox = Arc::new(ObservingInboxStore::new(
        Arc::new(InMemoryInboxStore::new()),
        Arc::clone(&telemetry),
        Arc::clone(&stats),
    ));
    let notif_handler = Arc::new(TrackingNotificationHandler::new(
        NotificationHandler::new(),
        Arc::clone(&stats),
    ));
    let consumer_processor = Arc::new(ConsumerProcessor::new(
        "notification-svc",
        notif_handler,
        inbox,
        Arc::clone(&broker),
        RetryPolicy::default(),
    ));
    let publisher = Arc::new(ObservingPublisher::new(
        broker,
        Arc::clone(&telemetry),
        stats,
        Some(consumer_processor),
    ));

    let ui_state = Arc::new(UiState::new(
        "Standalone (Zero-Extra-DB + In-Memory)",
        PAYMENT_LIMIT_CENTS,
        false,
        cluster,
        telemetry,
        publisher,
    ));
    serve_ui(port, build_router(ui_state)).await
}

async fn run_ui_remote(
    port: u16,
    telemetry: Arc<TelemetryHub>,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let inventory_url =
        std::env::var("INVENTORY_URL").unwrap_or_else(|_| "http://127.0.0.1:50051".to_owned());
    let order_url =
        std::env::var("ORDER_URL").unwrap_or_else(|_| "http://127.0.0.1:50053".to_owned());
    let brokers =
        std::env::var("CHRONOS_KAFKA_BROKERS").unwrap_or_else(|_| "localhost:19092".to_owned());
    let raw_publisher = Arc::new(KafkaPublisher::new(&KafkaPublisherConfig::new(&brokers))?);

    // Zero direct database access from `flow-inspector` — every service owns its own DB!
    let mut cluster = EcommerceCluster::connect_remote(
        &inventory_url,
        &order_url,
        Arc::new(InMemoryEventStore::new()),
        Arc::new(InMemoryCheckpointStore::new()),
        OrderViewStore::InMemory(Arc::new(InMemoryReadStore::new())),
    )
    .await?;

    let current = cluster
        .inventory_client
        .get_stock(GetStockRequest {
            sku: "RUST-BOOK".to_owned(),
        })
        .await?
        .into_inner();
    if current.available == 0 && current.reserved == 0 {
        seed_initial_stock(&mut cluster, 10).await?;
    }

    let stats = Arc::new(NotificationStats::new());
    let publisher = Arc::new(ObservingPublisher::<
        KafkaPublisher,
        ObservingInboxStore<InMemoryInboxStore>,
    >::new(
        Arc::clone(&raw_publisher),
        Arc::clone(&telemetry),
        Arc::clone(&stats),
        None,
    ));
    let ui_inbox = Arc::new(ObservingInboxStore::new(
        Arc::new(InMemoryInboxStore::new()),
        Arc::clone(&telemetry),
        Arc::clone(&stats),
    ));
    let notif_handler = Arc::new(
        TrackingNotificationHandler::new(NotificationHandler::new(), Arc::clone(&stats))
            .with_observed_log(publisher.observed_log()),
    );
    let consumer_group = format!(
        "flow-inspector-{}",
        &Uuid::now_v7().simple().to_string()[..8]
    );
    let consumer_processor = Arc::new(ConsumerProcessor::new(
        consumer_group.clone(),
        notif_handler,
        ui_inbox,
        Arc::clone(&raw_publisher),
        RetryPolicy::default(),
    ));

    let kafka_worker = KafkaConsumerWorker::new(
        &KafkaConsumerConfig::new(
            &brokers,
            &consumer_group,
            vec![ORDERS_EVENTS_TOPIC.to_owned()],
        )
        .auto_offset_reset("latest"),
        consumer_processor,
        Arc::clone(&raw_publisher),
        ".dlq",
    )?;
    let (_shutdown_tx, shutdown_rx) = watch::channel(false);
    tokio::spawn(async move {
        let _ = kafka_worker.run(shutdown_rx).await;
    });

    let ui_state = Arc::new(UiState::new(
        "Distributed Microservices (DB-per-Service + Redpanda)",
        PAYMENT_LIMIT_CENTS,
        true,
        cluster,
        telemetry,
        publisher,
    ));
    serve_ui(port, build_router(ui_state)).await
}

async fn run_ui_live(
    port: u16,
    telemetry: Arc<TelemetryHub>,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let (order_store, order_checkpoints, order_views, brokers) = connect_live_infra(true).await?;
    let raw_publisher = Arc::new(KafkaPublisher::new(&KafkaPublisherConfig::new(&brokers))?);

    let mut cluster = EcommerceCluster::start(
        Arc::clone(&order_store),
        Arc::clone(&order_checkpoints),
        order_views,
        PAYMENT_LIMIT_CENTS,
    )
    .await?;

    seed_initial_stock(&mut cluster, 10).await?;

    let stats = Arc::new(NotificationStats::new());
    let pg_inbox = Arc::new(ObservingInboxStore::new(
        Arc::new(PgInboxStore::new(order_store.pool().clone())),
        Arc::clone(&telemetry),
        Arc::clone(&stats),
    ));
    let notif_handler = Arc::new(TrackingNotificationHandler::new(
        NotificationHandler::new(),
        Arc::clone(&stats),
    ));
    let consumer_group = format!(
        "notification-svc-{}",
        &Uuid::now_v7().simple().to_string()[..8]
    );
    let consumer_processor = Arc::new(ConsumerProcessor::new(
        consumer_group.clone(),
        notif_handler,
        pg_inbox,
        Arc::clone(&raw_publisher),
        RetryPolicy::default(),
    ));

    let kafka_worker = KafkaConsumerWorker::new(
        &KafkaConsumerConfig::new(
            &brokers,
            &consumer_group,
            vec![ORDERS_EVENTS_TOPIC.to_owned()],
        )
        .auto_offset_reset("latest"),
        consumer_processor,
        Arc::clone(&raw_publisher),
        ".dlq",
    )?;
    let (_shutdown_tx, shutdown_rx) = watch::channel(false);
    tokio::spawn(async move {
        let _ = kafka_worker.run(shutdown_rx).await;
    });

    let publisher = Arc::new(ObservingPublisher::<
        KafkaPublisher,
        ObservingInboxStore<PgInboxStore>,
    >::new(
        raw_publisher, Arc::clone(&telemetry), stats, None
    ));

    let ui_state = Arc::new(UiState::new(
        "Live PostgreSQL (2-DB) + Redpanda",
        PAYMENT_LIMIT_CENTS,
        false,
        cluster,
        telemetry,
        publisher,
    ));
    serve_ui(port, build_router(ui_state)).await
}

async fn serve_ui(
    port: u16,
    router: axum::Router,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let bind_host = std::env::var("UI_BIND_HOST").unwrap_or_else(|_| "127.0.0.1".to_owned());
    let addr: SocketAddr = format!("{bind_host}:{port}").parse()?;
    let listener = TcpListener::bind(addr).await?;
    info!(
        url = format!("http://{addr}"),
        "Chronos Flow Inspector UI ready — open in your browser!"
    );
    axum::serve(listener, router).await?;
    Ok(())
}

async fn seed_initial_stock<S, C>(
    cluster: &mut EcommerceCluster<S, C>,
    quantity: u32,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>>
where
    S: EventStore + 'static,
    C: CheckpointStore + 'static,
{
    let req = Request::new(SeedStockRequest {
        sku: "RUST-BOOK".to_owned(),
        quantity,
    })
    .with_chronos_metadata(&Metadata::with_correlation_id("bootstrap-seed"))?;
    cluster.inventory_client.seed_stock(req).await?;
    Ok(())
}

async fn connect_live_infra(
    reset: bool,
) -> Result<
    (
        Arc<PgEventStore>,
        Arc<PgCheckpointStore>,
        OrderViewStore,
        String,
    ),
    Box<dyn std::error::Error + Send + Sync>,
> {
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
    if reset {
        order_store.reset_schema().await?;
        order_checkpoints.reset_schema().await?;
    } else {
        order_store.init_schema().await?;
        order_checkpoints.init_schema().await?;
    }

    let order_views = OrderViewStore::Postgres(PgProtoReadStore::new(
        read_pool,
        ORDER_SUMMARY_PROJECTION_NAME,
    ));

    Ok((order_store, order_checkpoints, order_views, brokers))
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

    let relay = OutboxRelay::new(Arc::clone(&order_store), Arc::clone(&broker));
    let relayed = relay.drain().await?;
    info!(relayed, "OutboxRelay published CNCF CloudEvents v1.0");
    for env in broker.published().await {
        if let Some(ce) = &env.event {
            let payload: OrderLifecycleIntegrationEvent = decode_data(ce)?;
            info!(
                topic = env.topic,
                partition_key = env.partition_key,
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

    let (order_store, order_checkpoints, order_views, brokers) = connect_live_infra(true).await?;

    let mut cluster = EcommerceCluster::start(
        Arc::clone(&order_store),
        Arc::clone(&order_checkpoints),
        order_views,
        PAYMENT_LIMIT_CENTS,
    )
    .await?;

    execute_scenarios(&mut cluster).await?;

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

    // Scenario A: Happy Path ($45.00 <= $500.00 limit)
    let meta_a = Metadata::with_correlation_id("corr-happy-path")
        .traceparent("00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01")
        .idempotency_key("place-order-ord-1001");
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

    // Scenario B: Saga Rollback ($999.00 > $500.00 limit -> Payment Declined!)
    let meta_b = Metadata::with_correlation_id("corr-saga-rollback")
        .traceparent("00-11111111111111111111111111111111-2222222222222222-01")
        .idempotency_key("place-order-ord-1002");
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
