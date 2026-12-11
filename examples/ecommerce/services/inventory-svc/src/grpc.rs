//! `tonic` gRPC transport adapter for `inventory-svc`.

use std::sync::Arc;
use std::time::Instant;

use chronos_core::prelude::*;
use chronos_grpc::prelude::*;
use ecommerce_contracts::inventory::v1::inventory_service_server::InventoryService;
use ecommerce_contracts::inventory::v1::{
    GetStockRequest, ReleaseStockRequest, ReserveStockRequest, ReserveStockResponse,
    SeedStockRequest, StockResponse,
};
use tonic::{Request, Response, Status};
use tracing::info;

use crate::domain::{InventoryAggregate, InventoryCommand};

/// `tonic` gRPC service exposing `InventoryService` backed by a Chronos [`CommandHandler`].
#[derive(Debug)]
pub struct InventoryGrpcService<S, C> {
    handler: Arc<CommandHandler<InventoryAggregate, S, C>>,
}

impl<S, C> InventoryGrpcService<S, C>
where
    S: EventStore + 'static,
    C: CheckpointStore + 'static,
{
    /// Creates a new [`InventoryGrpcService`].
    #[must_use]
    pub fn new(handler: Arc<CommandHandler<InventoryAggregate, S, C>>) -> Self {
        Self { handler }
    }
}

#[tonic::async_trait]
impl<S, C> InventoryService for InventoryGrpcService<S, C>
where
    S: EventStore + 'static,
    C: CheckpointStore + 'static,
{
    async fn seed_stock(
        &self,
        request: Request<SeedStockRequest>,
    ) -> Result<Response<StockResponse>, Status> {
        let start = Instant::now();
        let meta = request.chronos_metadata();
        let req = request.into_inner();
        let res = self
            .handler
            .execute(
                &req.sku,
                InventoryCommand::Seed {
                    quantity: req.quantity,
                },
                meta.clone(),
            )
            .await
            .map_grpc_err()?;

        let elapsed = u64::try_from(start.elapsed().as_millis()).unwrap_or(u64::MAX);
        info!(
            target: "chronos.flow",
            correlation_id = %meta.correlation_id,
            traceparent = %meta.traceparent,
            from = "client",
            to = "inventory-svc",
            protocol = "gRPC",
            kind = "event",
            summary = %format!("SeedStock ({} +{} -> {} avail)", req.sku, req.quantity, res.aggregate.available),
            duration_ms = elapsed,
            rpc = "InventoryService/SeedStock",
            sku = %req.sku,
            added = req.quantity,
            available = res.aggregate.available,
            reserved = res.aggregate.reserved,
            "seeded stock"
        );

        Ok(Response::new(StockResponse {
            sku: req.sku,
            available: res.aggregate.available,
            reserved: res.aggregate.reserved,
        }))
    }

    async fn reserve_stock(
        &self,
        request: Request<ReserveStockRequest>,
    ) -> Result<Response<ReserveStockResponse>, Status> {
        let start = Instant::now();
        let meta = request.chronos_metadata();
        let req = request.into_inner();
        let idem_key = meta.idempotency_key.as_deref().unwrap_or("");

        info!(
            target: "chronos.flow",
            correlation_id = %meta.correlation_id,
            traceparent = %meta.traceparent,
            from = "order-svc",
            to = "inventory-svc",
            protocol = "gRPC",
            kind = "request",
            summary = %format!("ReserveStock ({} x{})", req.sku, req.quantity),
            rpc = "InventoryService/ReserveStock",
            order_id = %req.order_id,
            sku = %req.sku,
            quantity = req.quantity,
            idempotency_key = idem_key,
            "received ReserveStock"
        );

        let res = self
            .handler
            .execute(
                &req.sku,
                InventoryCommand::Reserve {
                    order_id: req.order_id.clone(),
                    quantity: req.quantity,
                },
                meta.clone(),
            )
            .await;

        let elapsed = u64::try_from(start.elapsed().as_millis()).unwrap_or(u64::MAX);
        match res {
            Ok(exec) => {
                let reservation_id = format!("res-{}-{}", req.sku, req.order_id);
                let summary = if exec.append.deduplicated {
                    format!(
                        "DEDUP Reserved {reservation_id} ({} avail)",
                        exec.aggregate.available
                    )
                } else {
                    format!(
                        "Reserved {reservation_id} ({} avail)",
                        exec.aggregate.available
                    )
                };
                info!(
                    target: "chronos.flow",
                    correlation_id = %meta.correlation_id,
                    traceparent = %meta.traceparent,
                    from = "inventory-svc",
                    to = "order-svc",
                    protocol = "gRPC",
                    kind = "response",
                    summary = %summary,
                    duration_ms = elapsed,
                    reservation_id = %reservation_id,
                    remaining_available = exec.aggregate.available,
                    reserved = exec.aggregate.reserved,
                    deduplicated = exec.append.deduplicated,
                    idempotency_key = idem_key,
                    "reserved stock"
                );

                Ok(Response::new(ReserveStockResponse {
                    reservation_id,
                    remaining_available: exec.aggregate.available,
                }))
            }
            Err(err) => {
                info!(
                    target: "chronos.flow",
                    correlation_id = %meta.correlation_id,
                    traceparent = %meta.traceparent,
                    from = "inventory-svc",
                    to = "order-svc",
                    protocol = "gRPC",
                    kind = "error",
                    summary = %format!("ReserveStock failed: {err}"),
                    duration_ms = elapsed,
                    sku = %req.sku,
                    order_id = %req.order_id,
                    error = %err,
                    "ReserveStock failed"
                );
                Err(err.into_status())
            }
        }
    }

    async fn release_stock(
        &self,
        request: Request<ReleaseStockRequest>,
    ) -> Result<Response<StockResponse>, Status> {
        let start = Instant::now();
        let meta = request.chronos_metadata();
        let req = request.into_inner();
        let idem_key = meta.idempotency_key.as_deref().unwrap_or("");

        info!(
            target: "chronos.flow",
            correlation_id = %meta.correlation_id,
            traceparent = %meta.traceparent,
            from = "order-svc",
            to = "inventory-svc",
            protocol = "Saga",
            kind = "compensate",
            summary = %format!("Compensate: ReleaseStock ({} x{})", req.sku, req.quantity),
            rpc = "InventoryService/ReleaseStock",
            order_id = %req.order_id,
            sku = %req.sku,
            quantity = req.quantity,
            idempotency_key = idem_key,
            action = "saga_compensation",
            "received ReleaseStock compensation"
        );

        let res = self
            .handler
            .execute(
                &req.sku,
                InventoryCommand::Release {
                    order_id: req.order_id.clone(),
                    quantity: req.quantity,
                },
                meta.clone(),
            )
            .await
            .map_grpc_err()?;

        let elapsed = u64::try_from(start.elapsed().as_millis()).unwrap_or(u64::MAX);
        info!(
            target: "chronos.flow",
            correlation_id = %meta.correlation_id,
            traceparent = %meta.traceparent,
            from = "inventory-svc",
            to = "order-svc",
            protocol = "gRPC",
            kind = "response",
            summary = %format!("Stock restored ({} avail)", res.aggregate.available),
            duration_ms = elapsed,
            sku = %req.sku,
            available = res.aggregate.available,
            reserved = res.aggregate.reserved,
            deduplicated = res.append.deduplicated,
            "compensated: released reserved stock"
        );

        Ok(Response::new(StockResponse {
            sku: req.sku,
            available: res.aggregate.available,
            reserved: res.aggregate.reserved,
        }))
    }

    async fn get_stock(
        &self,
        request: Request<GetStockRequest>,
    ) -> Result<Response<StockResponse>, Status> {
        let req = request.into_inner();
        let (agg, _ver) = self.handler.load(&req.sku).await.map_grpc_err()?;
        Ok(Response::new(StockResponse {
            sku: req.sku,
            available: agg.available,
            reserved: agg.reserved,
        }))
    }
}
