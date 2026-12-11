//! Pure write-side domain model for `inventory-svc` (zero gRPC or DB coupling).

use chronos_core::prelude::*;
use thiserror::Error;

use crate::internal_pb::inventory_domain_event::Kind;
use crate::internal_pb::{
    InventoryDomainEvent, InventorySnapshot, StockReleased, StockReserved, StockSeeded,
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
#[derive(Debug, Clone, PartialEq, Eq)]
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
    const SNAPSHOT_TYPE: &'static str = "inventory.internal.v1.InventorySnapshot";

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
