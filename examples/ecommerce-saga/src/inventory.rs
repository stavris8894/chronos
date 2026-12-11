//! `inventory-svc`: Event-sourced inventory microservice running in **Zero-Extra-DB**
//! on-demand replay mode over `tonic` gRPC.

use std::sync::Arc;

use chronos_core::prelude::*;
use chronos_grpc::prelude::*;
use thiserror::Error;
use tonic::{Request, Response, Status};
use tracing::info;

use crate::pb::inventory_domain_event::Kind;
use crate::pb::inventory_service_server::InventoryService;
use crate::pb::{
    GetStockRequest, InventoryDomainEvent, InventorySnapshot, ReleaseStockRequest,
    ReserveStockRequest, ReserveStockResponse, SeedStockRequest, StockReleased, StockReserved,
    StockResponse, StockSeeded,
};

impl DomainEvent for InventoryDomainEvent {
    fn event_type(&self) -> &'static str {
        match &self.kind {
            Some(Kind::Seeded(_)) => "ecommerce.inventory.v1.StockSeeded",
            Some(Kind::Reserved(_)) => "ecommerce.inventory.v1.StockReserved",
            Some(Kind::Released(_)) => "ecommerce.inventory.v1.StockReleased",
            None => "ecommerce.inventory.v1.Unknown",
        }
    }
}

/// Write-side event-sourced inventory aggregate (keyed by SKU).
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct InventoryAggregate {
    /// Available units ready to reserve.
    pub available: u32,
    /// Currently reserved units awaiting order completion.
    pub reserved: u32,
}

/// Commands accepted by [`InventoryAggregate`].
pub enum InventoryCommand {
    /// Adds initial or replenished stock units.
    Seed {
        /// Number of units to add.
        quantity: u32,
    },
    /// Reserves stock for an in-flight order.
    Reserve {
        /// Order identifier requesting reservation.
        order_id: String,
        /// Units to reserve.
        quantity: u32,
    },
    /// Releases previously reserved stock during Saga compensation.
    Release {
        /// Order identifier whose reservation is released.
        order_id: String,
        /// Units to release back to available stock.
        quantity: u32,
    },
}

/// Domain invariant errors for [`InventoryAggregate`].
#[derive(Debug, Error)]
pub enum InventoryError {
    /// Requested reservation exceeds currently available stock.
    #[error("insufficient stock: requested {requested}, available {available}")]
    InsufficientStock {
        /// Requested quantity.
        requested: u32,
        /// Available quantity.
        available: u32,
    },
    /// Quantity must be strictly positive.
    #[error("quantity must be greater than zero")]
    ZeroQuantity,
}

impl Aggregate for InventoryAggregate {
    type Command = InventoryCommand;
    type Event = InventoryDomainEvent;
    type ExternalEvent = NoExternalEvent;
    type Snapshot = InventorySnapshot;
    type Error = InventoryError;

    const AGGREGATE_TYPE: &'static str = "inventory";
    const SNAPSHOT_TYPE: &'static str = "ecommerce.inventory.v1.InventorySnapshot";

    fn handle(&self, command: Self::Command) -> Result<CommandOutcome<Self>, Self::Error> {
        match command {
            InventoryCommand::Seed { quantity } => {
                if quantity == 0 {
                    return Err(InventoryError::ZeroQuantity);
                }
                Ok(CommandOutcome::internal(vec![InventoryDomainEvent {
                    kind: Some(Kind::Seeded(StockSeeded { quantity })),
                }]))
            }
            InventoryCommand::Reserve { order_id, quantity } => {
                if quantity == 0 {
                    return Err(InventoryError::ZeroQuantity);
                }
                if self.available < quantity {
                    return Err(InventoryError::InsufficientStock {
                        requested: quantity,
                        available: self.available,
                    });
                }
                Ok(CommandOutcome::internal(vec![InventoryDomainEvent {
                    kind: Some(Kind::Reserved(StockReserved { order_id, quantity })),
                }]))
            }
            InventoryCommand::Release { order_id, quantity } => {
                if quantity == 0 {
                    return Err(InventoryError::ZeroQuantity);
                }
                Ok(CommandOutcome::internal(vec![InventoryDomainEvent {
                    kind: Some(Kind::Released(StockReleased { order_id, quantity })),
                }]))
            }
        }
    }

    fn apply(&mut self, event: &Self::Event) {
        match &event.kind {
            Some(Kind::Seeded(e)) => {
                self.available = self.available.saturating_add(e.quantity);
            }
            Some(Kind::Reserved(e)) => {
                self.available = self.available.saturating_sub(e.quantity);
                self.reserved = self.reserved.saturating_add(e.quantity);
            }
            Some(Kind::Released(e)) => {
                let released = e.quantity.min(self.reserved);
                self.reserved = self.reserved.saturating_sub(released);
                self.available = self.available.saturating_add(released);
            }
            None => {}
        }
    }

    fn to_snapshot(&self) -> Self::Snapshot {
        InventorySnapshot {
            available: self.available,
            reserved: self.reserved,
        }
    }

    fn from_snapshot(s: Self::Snapshot) -> Self {
        Self {
            available: s.available,
            reserved: s.reserved,
        }
    }
}

/// `tonic` gRPC server for `inventory-svc`.
pub struct InventoryGrpcService<S, C> {
    handler: Arc<CommandHandler<InventoryAggregate, S, C>>,
}

impl<S, C> InventoryGrpcService<S, C>
where
    S: EventStore + 'static,
    C: CheckpointStore + 'static,
{
    /// Creates a new `InventoryGrpcService` backed by `handler`.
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

        info!(
            service = "inventory-svc",
            correlation_id = meta.correlation_id,
            sku = req.sku,
            available = res.aggregate.available,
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
        let meta = request.chronos_metadata();
        let req = request.into_inner();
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
            .await
            .map_grpc_err()?;

        let reservation_id = format!("res-{}-{}", req.sku, req.order_id);
        info!(
            service = "inventory-svc",
            correlation_id = meta.correlation_id,
            sku = req.sku,
            order_id = req.order_id,
            reservation_id,
            remaining = res.aggregate.available,
            "reserved stock"
        );

        Ok(Response::new(ReserveStockResponse {
            reservation_id,
            remaining_available: res.aggregate.available,
        }))
    }

    async fn release_stock(
        &self,
        request: Request<ReleaseStockRequest>,
    ) -> Result<Response<StockResponse>, Status> {
        let meta = request.chronos_metadata();
        let req = request.into_inner();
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

        info!(
            service = "inventory-svc",
            correlation_id = meta.correlation_id,
            sku = req.sku,
            order_id = req.order_id,
            available = res.aggregate.available,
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
