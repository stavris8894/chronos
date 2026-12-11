//! `inventory-svc`: Independent event-sourced Inventory microservice built on Chronos.
//!
//! - Owns its private internal Protobuf events & snapshots (`proto/internal.proto`).
//! - Runs in **Zero-Extra-DB** on-demand replay mode over `tonic` gRPC.
//! - Communicates exclusively through public `ecommerce-contracts` schemas.

pub mod domain;
pub mod grpc;

#[allow(missing_docs, clippy::all, clippy::pedantic)]
pub(crate) mod internal_pb {
    include!(concat!(env!("OUT_DIR"), "/inventory.internal.v1.rs"));
}

use std::sync::Arc;

use chronos_core::prelude::*;
use chronos_grpc::prelude::*;
use ecommerce_contracts::inventory::v1::inventory_service_server::InventoryServiceServer;
use tonic::service::interceptor::InterceptedService;

use crate::domain::InventoryAggregate;
use crate::grpc::InventoryGrpcService;

/// Builds a `tonic` [`InventoryServiceServer`] equipped with Chronos's
/// [`ServerMetadataInterceptor`] for trace & idempotency propagation.
#[must_use]
pub fn build_grpc_server<S, C>(
    store: Arc<S>,
    checkpoints: Arc<C>,
) -> InterceptedService<InventoryServiceServer<InventoryGrpcService<S, C>>, ServerMetadataInterceptor>
where
    S: EventStore + 'static,
    C: CheckpointStore + 'static,
{
    let handler = Arc::new(CommandHandler::<InventoryAggregate, _, _>::new(
        store,
        checkpoints,
        CompactionPolicy::Never,
    ));
    InventoryServiceServer::with_interceptor(
        InventoryGrpcService::new(handler),
        ServerMetadataInterceptor::new(),
    )
}
