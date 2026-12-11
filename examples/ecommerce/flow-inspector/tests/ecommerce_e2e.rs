//! End-to-end multi-microservice gRPC + CQRS + `CloudEvents` + Write-Side
//! Idempotency + Custom Ordering + Saga Rollback + `TracingFlowLayer` integration test
//! across all 4 independent service crates (`inventory-svc`, `payment-svc`,
//! `order-svc`, `notification-svc`).

use std::sync::Arc;

use chronos_core::prelude::*;
use chronos_grpc::prelude::*;
use chronos_proto::cloudevents::{
    ATTR_CORRELATION_ID, ATTR_PARTITION_KEY, SPEC_VERSION, attr_str, decode_data,
};
use ecommerce_contracts::events::v1::OrderLifecycleIntegrationEvent;
use ecommerce_contracts::inventory::v1::{GetStockRequest, SeedStockRequest};
use ecommerce_contracts::order::v1::{GetOrderRequest, PlaceOrderRequest};
use ecommerce_flow_inspector::cluster::EcommerceCluster;
use ecommerce_flow_inspector::telemetry::{TelemetryHub, TracingFlowLayer};
use order_svc::projection::{ORDER_SUMMARY_PROJECTION_NAME, OrderViewStore};
use tonic::Request;
use tracing_subscriber::layer::SubscriberExt as _;
use tracing_subscriber::util::SubscriberInitExt as _;

#[tokio::test]
#[allow(clippy::too_many_lines)]
async fn four_independent_microservices_grpc_saga_idempotency_ordering_and_rollback() {
    let telemetry = Arc::new(TelemetryHub::new());
    let _ = tracing_subscriber::registry()
        .with(TracingFlowLayer::new(Arc::clone(&telemetry)))
        .try_init();

    let order_store = Arc::new(InMemoryEventStore::new());
    let order_checkpoints = Arc::new(InMemoryCheckpointStore::new());
    let order_views = OrderViewStore::InMemory(Arc::new(InMemoryReadStore::new()));
    let broker = Arc::new(InMemoryBroker::new());

    // Payment limit: $500.00 (50_000 cents)
    let mut cluster = EcommerceCluster::start(
        Arc::clone(&order_store),
        Arc::clone(&order_checkpoints),
        order_views,
        50_000,
    )
    .await
    .expect("start independent microservices cluster");

    // Seed 5 units into inventory-svc via gRPC.
    let seeded = cluster
        .inventory_client
        .seed_stock(SeedStockRequest {
            sku: "RUST-BOOK".into(),
            quantity: 5,
        })
        .await
        .expect("seed stock")
        .into_inner();
    assert_eq!(seeded.available, 5);

    // 1. Happy Path: $45.00 order succeeds across all 3 gRPC microservices!
    let req_ok = Request::new(PlaceOrderRequest {
        order_id: "ord-e2e-1".into(),
        customer_id: "cust-alice".into(),
        sku: "RUST-BOOK".into(),
        quantity: 1,
        total_cents: 4_500,
    })
    .with_chronos_metadata(
        &Metadata::with_correlation_id("corr-e2e-ok").idempotency_key("place-order-ord-e2e-1"),
    )
    .expect("inject metadata");

    let resp_ok = cluster
        .order_client
        .place_order(req_ok)
        .await
        .expect("place order ok")
        .into_inner();
    assert_eq!(resp_ok.status, "CONFIRMED");

    // Safe terminal compaction collapsed the Order stream down to 1 checkpoint row.
    assert_eq!(
        order_store.stream_event_count("order", "ord-e2e-1").await,
        1
    );

    // Read Model query returns exact materialized state.
    let view_ok = cluster
        .order_client
        .get_order(GetOrderRequest {
            order_id: "ord-e2e-1".into(),
        })
        .await
        .expect("get order view")
        .into_inner();
    assert_eq!(view_ok.status, "CONFIRMED");
    assert_eq!(view_ok.reservation_id, "res-RUST-BOOK-ord-e2e-1");
    assert_eq!(view_ok.payment_id, "pay-ord-e2e-1");

    let stock_after_ok = cluster
        .inventory_client
        .get_stock(GetStockRequest {
            sku: "RUST-BOOK".into(),
        })
        .await
        .expect("get stock")
        .into_inner();
    assert_eq!(stock_after_ok.available, 4);
    assert_eq!(stock_after_ok.reserved, 1);

    // 2. Saga Rollback: $999.00 order reserves 2 units in inventory-svc, then fails in payment-svc!
    let req_fail = Request::new(PlaceOrderRequest {
        order_id: "ord-e2e-2".into(),
        customer_id: "cust-bob".into(),
        sku: "RUST-BOOK".into(),
        quantity: 2,
        total_cents: 99_900,
    })
    .with_chronos_metadata(
        &Metadata::with_correlation_id("corr-e2e-rollback")
            .idempotency_key("place-order-ord-e2e-2"),
    )
    .expect("inject metadata");

    let resp_fail = cluster
        .order_client
        .place_order(req_fail)
        .await
        .expect("place order rollback")
        .into_inner();
    assert_eq!(resp_fail.status, "CANCELLED");
    assert!(resp_fail.detail.contains("charge_payment"));
    assert!(resp_fail.detail.contains("reserve_inventory"));

    // Compensation restored inventory back to 4 available / 1 reserved!
    let stock_after_rollback = cluster
        .inventory_client
        .get_stock(GetStockRequest {
            sku: "RUST-BOOK".into(),
        })
        .await
        .expect("get stock after rollback")
        .into_inner();
    assert_eq!(stock_after_rollback.available, 4);
    assert_eq!(stock_after_rollback.reserved, 1);

    // 3. OutboxRelay publishes both CNCF CloudEvents v1.0 ordered per customer_id!
    let relay = OutboxRelay::new(Arc::clone(&order_store), Arc::clone(&broker));
    assert_eq!(relay.drain().await.expect("relay outbox"), 2);

    let published = broker.published().await;
    assert_eq!(published.len(), 2);

    let ce_ok = published[0].event.as_ref().expect("CloudEvent 1");
    assert_eq!(published[0].partition_key, "cust-alice");
    assert_eq!(ce_ok.spec_version, SPEC_VERSION);
    assert_eq!(ce_ok.source, "/services/order-svc");
    assert_eq!(ce_ok.r#type, "ecommerce.integration.v1.OrderConfirmed");
    assert_eq!(attr_str(ce_ok, ATTR_CORRELATION_ID), Some("corr-e2e-ok"));
    assert_eq!(attr_str(ce_ok, ATTR_PARTITION_KEY), Some("cust-alice"));
    let payload_ok: OrderLifecycleIntegrationEvent = decode_data(ce_ok).expect("decode payload 1");
    assert_eq!(payload_ok.order_id, "ord-e2e-1");

    let ce_cancel = published[1].event.as_ref().expect("CloudEvent 2");
    assert_eq!(published[1].partition_key, "cust-bob");
    assert_eq!(ce_cancel.r#type, "ecommerce.integration.v1.OrderCancelled");
    assert_eq!(
        attr_str(ce_cancel, ATTR_CORRELATION_ID),
        Some("corr-e2e-rollback")
    );
    assert_eq!(attr_str(ce_cancel, ATTR_PARTITION_KEY), Some("cust-bob"));

    // 4. Write-side idempotency: retrying PlaceOrder with same x-idempotency-key
    // returns cached Saga result with 0 stock change and 0 duplicate CloudEvents!
    let retry_ok_req = Request::new(PlaceOrderRequest {
        order_id: "ord-e2e-1".into(),
        customer_id: "cust-alice".into(),
        sku: "RUST-BOOK".into(),
        quantity: 1,
        total_cents: 4_500,
    })
    .with_chronos_metadata(
        &Metadata::with_correlation_id("corr-e2e-retry-ok")
            .idempotency_key("place-order-ord-e2e-1"),
    )
    .expect("attach retry metadata");
    let retry_ok = cluster
        .order_client
        .place_order(retry_ok_req)
        .await
        .expect("idempotent retry of confirmed order")
        .into_inner();
    assert_eq!(retry_ok.status, "CONFIRMED");

    let retry_fail_req = Request::new(PlaceOrderRequest {
        order_id: "ord-e2e-2".into(),
        customer_id: "cust-bob".into(),
        sku: "RUST-BOOK".into(),
        quantity: 2,
        total_cents: 99_900,
    })
    .with_chronos_metadata(
        &Metadata::with_correlation_id("corr-e2e-retry-fail")
            .idempotency_key("place-order-ord-e2e-2"),
    )
    .expect("attach retry metadata");
    let retry_fail = cluster
        .order_client
        .place_order(retry_fail_req)
        .await
        .expect("idempotent retry of cancelled order")
        .into_inner();
    assert_eq!(retry_fail.status, "CANCELLED");

    let stock_after_retries = cluster
        .inventory_client
        .get_stock(GetStockRequest {
            sku: "RUST-BOOK".into(),
        })
        .await
        .expect("stock after retries")
        .into_inner();
    assert_eq!(stock_after_retries.available, 4);
    assert_eq!(stock_after_retries.reserved, 1);
    assert_eq!(relay.drain().await.expect("no new outbox rows"), 0);

    // 5. Rebuilding the Read Model after compaction restores both orders in 1 compacted event each!
    cluster
        .order_projection_runner
        .rebuild(ORDER_SUMMARY_PROJECTION_NAME, 100)
        .await
        .expect("rebuild from compacted streams");
    let rebuilt_ok = cluster
        .order_client
        .get_order(GetOrderRequest {
            order_id: "ord-e2e-1".into(),
        })
        .await
        .expect("rebuilt view")
        .into_inner();
    assert_eq!(rebuilt_ok, view_ok);

    // 6. Verify decoupled TracingFlowLayer captured hops across all independent services!
    let history = telemetry.history();
    assert!(
        history
            .iter()
            .any(|m| m.from == "order-svc" && m.to == "inventory-svc" && m.kind == "compensate"),
        "TracingFlowLayer should capture Saga compensation hop"
    );
    assert!(
        history
            .iter()
            .any(|m| m.from == "payment-svc" && m.to == "order-svc" && m.kind == "error"),
        "TracingFlowLayer should capture payment decline hop"
    );
    assert!(
        history.iter().any(|m| m.protocol == "Idempotency"),
        "TracingFlowLayer should capture write-side Idempotency dedup hop"
    );
    assert!(
        history.iter().any(|m| m.protocol == "Compaction"),
        "TracingFlowLayer should capture Safe Compaction hop"
    );

    cluster.shutdown();
}
