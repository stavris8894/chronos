//! `order-svc`: Independent Order & Checkout Saga microservice built on Chronos.
//!
//! - Owns its private internal Protobuf events, snapshots, and Saga context (`proto/internal.proto`).
//! - Implements CQRS Read Model (`OrderSummaryProjection` with per-row `last_global_sequence` guard),
//!   safe terminal compaction, CNCF `CloudEvents` v1.0 Transactional Outbox (ordered per `customer_id`),
//!   and write-side command idempotency.
//! - Communicates with `inventory-svc` and `payment-svc` exclusively through `ecommerce-contracts` over gRPC.

pub mod domain;
pub mod grpc;
pub mod projection;
pub mod saga;

#[allow(missing_docs, clippy::all, clippy::pedantic)]
pub(crate) mod internal_pb {
    include!(concat!(env!("OUT_DIR"), "/order.internal.v1.rs"));
}

use std::sync::Arc;

use chronos_core::prelude::*;
use chronos_grpc::prelude::*;
use ecommerce_contracts::order::v1::order_service_server::OrderServiceServer;
use tonic::service::interceptor::InterceptedService;
use tonic::transport::Channel;

use crate::domain::OrderAggregate;
use crate::grpc::OrderGrpcService;
use crate::projection::{OrderSummaryProjection, OrderViewStore};
use crate::saga::build_checkout_saga;

/// Builds a `tonic` [`OrderServiceServer`] plus its registered [`ProjectionRunner`].
pub async fn build_grpc_server<S, C>(
    store: Arc<S>,
    checkpoints: Arc<C>,
    views: OrderViewStore,
    inventory_channel: Channel,
    payment_channel: Channel,
) -> Result<
    (
        InterceptedService<OrderServiceServer<OrderGrpcService<S, C>>, ServerMetadataInterceptor>,
        Arc<ProjectionRunner<S, C>>,
    ),
    ChronosError,
>
where
    S: EventStore + 'static,
    C: CheckpointStore + 'static,
{
    let mut proj_runner = ProjectionRunner::new(Arc::clone(&store), Arc::clone(&checkpoints));
    proj_runner
        .register(Arc::new(OrderSummaryProjection::new(views.clone())))
        .await?;
    let proj_runner = Arc::new(proj_runner);

    let order_handler = Arc::new(
        CommandHandler::<OrderAggregate, _, _>::new(
            Arc::clone(&store),
            Arc::clone(&checkpoints),
            CompactionPolicy::CompactOnTerminal,
        )
        .with_event_source("/services/order-svc"),
    );

    let saga_def = build_checkout_saga(
        inventory_channel,
        payment_channel,
        Arc::clone(&order_handler),
    );
    let order_grpc = OrderGrpcService::new(
        store,
        order_handler,
        Arc::clone(&proj_runner),
        views,
        saga_def,
    );

    Ok((
        OrderServiceServer::with_interceptor(order_grpc, ServerMetadataInterceptor::new()),
        proj_runner,
    ))
}
