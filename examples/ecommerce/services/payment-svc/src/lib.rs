//! `payment-svc`: Independent event-sourced Payment microservice built on Chronos.
//!
//! - Owns its private internal Protobuf events & snapshots (`proto/internal.proto`).
//! - Declines charges above its configured limit to demonstrate Saga compensation.
//! - Communicates exclusively through public `ecommerce-contracts` schemas.

pub mod domain;
pub mod grpc;

#[allow(missing_docs, clippy::all, clippy::pedantic)]
pub(crate) mod internal_pb {
    include!(concat!(env!("OUT_DIR"), "/payment.internal.v1.rs"));
}

use std::sync::Arc;

use chronos_core::prelude::*;
use chronos_grpc::prelude::*;
use ecommerce_contracts::payment::v1::payment_service_server::PaymentServiceServer;
use tonic::service::interceptor::InterceptedService;

use crate::domain::PaymentAggregate;
use crate::grpc::PaymentGrpcService;

/// Builds a `tonic` [`PaymentServiceServer`] equipped with Chronos's
/// [`ServerMetadataInterceptor`].
#[must_use]
pub fn build_grpc_server<S, C>(
    store: Arc<S>,
    checkpoints: Arc<C>,
    max_charge_cents: u64,
) -> InterceptedService<PaymentServiceServer<PaymentGrpcService<S, C>>, ServerMetadataInterceptor>
where
    S: EventStore + 'static,
    C: CheckpointStore + 'static,
{
    let handler = Arc::new(CommandHandler::<PaymentAggregate, _, _>::new(
        store,
        checkpoints,
        CompactionPolicy::Never,
    ));
    PaymentServiceServer::with_interceptor(
        PaymentGrpcService::new(handler, max_charge_cents),
        ServerMetadataInterceptor::new(),
    )
}
