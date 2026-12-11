//! Pure write-side domain model for `order-svc` (zero gRPC or DB coupling).

use chronos_core::prelude::*;
use ecommerce_contracts::events::v1::OrderLifecycleIntegrationEvent;
use thiserror::Error;

use crate::internal_pb::order_domain_event::Kind;
use crate::internal_pb::{
    OrderCancelled, OrderConfirmed, OrderCreated, OrderDomainEvent, OrderSnapshot,
};

impl DomainEvent for OrderDomainEvent {
    fn event_type(&self) -> &'static str {
        match &self.kind {
            Some(Kind::Created(_)) => "ecommerce.order.v1.OrderCreated",
            Some(Kind::Confirmed(_)) => "ecommerce.order.v1.OrderConfirmed",
            Some(Kind::Cancelled(_)) => "ecommerce.order.v1.OrderCancelled",
            None => "ecommerce.order.v1.Unknown",
        }
    }
}

/// Write-side event-sourced Order aggregate.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct OrderAggregate {
    /// Customer ID placing the order.
    pub customer_id: String,
    /// Product SKU.
    pub sku: String,
    /// Requested quantity.
    pub quantity: u32,
    /// Total order amount in cents.
    pub total_cents: u64,
    /// Current lifecycle status (`PENDING`, `CONFIRMED`, or `CANCELLED`).
    pub status: String,
    /// Inventory reservation ID once reserved.
    pub reservation_id: String,
    /// Payment ID once charged.
    pub payment_id: String,
    /// Cancellation reason when rolled back.
    pub cancel_reason: String,
}

/// Commands accepted by [`OrderAggregate`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum OrderCommand {
    /// Creates a new pending order.
    Create {
        /// Customer identifier.
        customer_id: String,
        /// Product SKU.
        sku: String,
        /// Units ordered.
        quantity: u32,
        /// Total price in cents.
        total_cents: u64,
    },
    /// Confirms the order (terminal) and emits an external `OrderConfirmed` `CloudEvent`.
    Confirm {
        /// Order identifier (copied into external `CloudEvent`).
        order_id: String,
        /// Inventory reservation ID.
        reservation_id: String,
        /// Payment transaction ID.
        payment_id: String,
    },
    /// Cancels the order (terminal) and emits an external `OrderCancelled` `CloudEvent`.
    Cancel {
        /// Order identifier (copied into external `CloudEvent`).
        order_id: String,
        /// Human-readable cancellation reason.
        reason: String,
    },
}

/// Domain errors for [`OrderAggregate`].
#[derive(Debug, Error)]
pub enum OrderError {
    /// Order was already created.
    #[error("order already exists")]
    AlreadyExists,
    /// Order does not exist yet.
    #[error("order not found")]
    NotFound,
    /// Order has already reached a terminal state.
    #[error("order is already in terminal state `{0}`")]
    AlreadyTerminal(String),
}

impl Aggregate for OrderAggregate {
    type Command = OrderCommand;
    type Event = OrderDomainEvent;
    type ExternalEvent = OrderLifecycleIntegrationEvent;
    type Snapshot = OrderSnapshot;
    type Error = OrderError;

    const AGGREGATE_TYPE: &'static str = "order";
    const SNAPSHOT_TYPE: &'static str = "order.internal.v1.OrderSnapshot";

    fn handle(&self, command: Self::Command) -> Result<CommandOutcome<Self>, Self::Error> {
        match command {
            OrderCommand::Create {
                customer_id,
                sku,
                quantity,
                total_cents,
            } => {
                if !self.status.is_empty() {
                    return Err(OrderError::AlreadyExists);
                }
                Ok(CommandOutcome::internal(vec![OrderDomainEvent {
                    kind: Some(Kind::Created(OrderCreated {
                        customer_id,
                        sku,
                        quantity,
                        total_cents,
                    })),
                }]))
            }
            OrderCommand::Confirm {
                order_id,
                reservation_id,
                payment_id,
            } => {
                if self.status.is_empty() {
                    return Err(OrderError::NotFound);
                }
                if self.is_terminal() {
                    return Err(OrderError::AlreadyTerminal(self.status.clone()));
                }
                let internal = vec![OrderDomainEvent {
                    kind: Some(Kind::Confirmed(OrderConfirmed {
                        reservation_id: reservation_id.clone(),
                        payment_id: payment_id.clone(),
                    })),
                }];
                let external = vec![OrderLifecycleIntegrationEvent {
                    order_id,
                    customer_id: self.customer_id.clone(),
                    status: "CONFIRMED".to_owned(),
                    total_cents: self.total_cents,
                    detail: format!("reservation={reservation_id}, payment={payment_id}"),
                }];
                Ok(CommandOutcome::internal(internal).with_external(external))
            }
            OrderCommand::Cancel { order_id, reason } => {
                if self.status.is_empty() {
                    return Err(OrderError::NotFound);
                }
                if self.is_terminal() {
                    return Err(OrderError::AlreadyTerminal(self.status.clone()));
                }
                let internal = vec![OrderDomainEvent {
                    kind: Some(Kind::Cancelled(OrderCancelled {
                        reason: reason.clone(),
                    })),
                }];
                let external = vec![OrderLifecycleIntegrationEvent {
                    order_id,
                    customer_id: self.customer_id.clone(),
                    status: "CANCELLED".to_owned(),
                    total_cents: self.total_cents,
                    detail: reason,
                }];
                Ok(CommandOutcome::internal(internal).with_external(external))
            }
        }
    }

    fn apply(&mut self, event: &Self::Event) {
        match &event.kind {
            Some(Kind::Created(e)) => {
                self.customer_id.clone_from(&e.customer_id);
                self.sku.clone_from(&e.sku);
                self.quantity = e.quantity;
                self.total_cents = e.total_cents;
                "PENDING".clone_into(&mut self.status);
            }
            Some(Kind::Confirmed(e)) => {
                "CONFIRMED".clone_into(&mut self.status);
                self.reservation_id.clone_from(&e.reservation_id);
                self.payment_id.clone_from(&e.payment_id);
            }
            Some(Kind::Cancelled(e)) => {
                "CANCELLED".clone_into(&mut self.status);
                self.cancel_reason.clone_from(&e.reason);
            }
            None => {}
        }
    }

    fn to_snapshot(&self) -> Self::Snapshot {
        OrderSnapshot {
            customer_id: self.customer_id.clone(),
            sku: self.sku.clone(),
            quantity: self.quantity,
            total_cents: self.total_cents,
            status: self.status.clone(),
            reservation_id: self.reservation_id.clone(),
            payment_id: self.payment_id.clone(),
            cancel_reason: self.cancel_reason.clone(),
        }
    }

    fn from_snapshot(s: Self::Snapshot) -> Self {
        Self {
            customer_id: s.customer_id,
            sku: s.sku,
            quantity: s.quantity,
            total_cents: s.total_cents,
            status: s.status,
            reservation_id: s.reservation_id,
            payment_id: s.payment_id,
            cancel_reason: s.cancel_reason,
        }
    }

    fn is_terminal(&self) -> bool {
        self.status == "CONFIRMED" || self.status == "CANCELLED"
    }
}
