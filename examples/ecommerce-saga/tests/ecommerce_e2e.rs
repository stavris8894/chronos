//! End-to-end 3-microservice gRPC + CQRS + `CloudEvents` + Saga Rollback integration test.

use std::sync::Arc;

use chronos_core::prelude::*;
use chronos_grpc::prelude::*;
use chronos_proto::cloudevents::{ATTR_CORRELATION_ID, SPEC_VERSION, attr_str, decode_data};
use ecommerce_saga::cluster::EcommerceCluster;
use ecommerce_saga::order::OrderViewStore;
use ecommerce_saga::pb::{
    GetOrderRequest, GetStockRequest, OrderLifecycleIntegrationEvent, PlaceOrderRequest,
    SeedStockRequest,
};
use tonic::Request;

#[tokio::test]
#[allow(clippy::too_many_lines)]
async fn three_microservice_grpc_saga_happy_path_compaction_and_rollback() {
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
    .expect("start 3-microservice cluster");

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

    // 1. Happy Path: $45.00 order succeeds across all 3 microservices!
    let req_ok = Request::new(PlaceOrderRequest {
        order_id: "ord-e2e-1".into(),
        customer_id: "cust-alice".into(),
        sku: "RUST-BOOK".into(),
        quantity: 1,
        total_cents: 4_500,
    })
    .with_chronos_metadata(&Metadata::with_correlation_id("corr-e2e-ok"))
    .expect("inject metadata");

    let resp_ok = cluster
        .order_client
        .place_order(req_ok)
        .await
        .expect("place order ok")
        .into_inner();
    assert_eq!(resp_ok.status, "CONFIRMED");

    // Verify safe terminal compaction collapsed the Order stream down to 1 single checkpoint row!
    assert_eq!(
        order_store.stream_event_count("order", "ord-e2e-1").await,
        1
    );

    // Verify Read Model query returns exact materialized state.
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

    // Stock decreased from 5 -> 4.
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
    .with_chronos_metadata(&Metadata::with_correlation_id("corr-e2e-rollback"))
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

    // Cancelled order was also safely compacted to 1 row and materialized in the Read Model.
    assert_eq!(
        order_store.stream_event_count("order", "ord-e2e-2").await,
        1
    );
    let view_fail = cluster
        .order_client
        .get_order(GetOrderRequest {
            order_id: "ord-e2e-2".into(),
        })
        .await
        .expect("get cancelled order view")
        .into_inner();
    assert_eq!(view_fail.status, "CANCELLED");

    // 3. OutboxRelay publishes both CNCF CloudEvents v1.0 (OrderConfirmed & OrderCancelled)!
    let relay = OutboxRelay::new(Arc::clone(&order_store), Arc::clone(&broker));
    assert_eq!(relay.drain().await.expect("relay outbox"), 2);

    let published = broker.published().await;
    assert_eq!(published.len(), 2);

    let ce_ok = published[0].event.as_ref().expect("CloudEvent 1");
    assert_eq!(ce_ok.spec_version, SPEC_VERSION);
    assert_eq!(ce_ok.source, "/services/order-svc");
    assert_eq!(ce_ok.r#type, "ecommerce.integration.v1.OrderConfirmed");
    assert_eq!(attr_str(ce_ok, ATTR_CORRELATION_ID), Some("corr-e2e-ok"));
    let payload_ok: OrderLifecycleIntegrationEvent = decode_data(ce_ok).expect("decode payload 1");
    assert_eq!(payload_ok.order_id, "ord-e2e-1");

    let ce_cancel = published[1].event.as_ref().expect("CloudEvent 2");
    assert_eq!(ce_cancel.r#type, "ecommerce.integration.v1.OrderCancelled");
    assert_eq!(
        attr_str(ce_cancel, ATTR_CORRELATION_ID),
        Some("corr-e2e-rollback")
    );
    let payload_cancel: OrderLifecycleIntegrationEvent =
        decode_data(ce_cancel).expect("decode payload 2");
    assert_eq!(payload_cancel.order_id, "ord-e2e-2");

    // 4. Rebuilding the Read Model after compaction restores both orders in 1 compacted event each!
    cluster
        .order_projection_runner
        .rebuild("ecommerce_order_summary", 100)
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

    cluster.shutdown();
}
