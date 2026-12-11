//! `order-svc`: Event-sourced Order aggregate with:
//! - Safe terminal stream compaction (`CompactionPolicy::CompactOnTerminal`)
//! - CNCF `CloudEvents` v1.0 external integration events in the Transactional Outbox
//! - Dual-mode CQRS Read Model (`OrderViewStore`: Dedicated Read DB #2 OR In-Memory)

use std::sync::Arc;

use async_trait::async_trait;
use chronos_core::prelude::*;
use chronos_proto::decode_proto;
use chronos_proto::v1::EventEnvelope;
use chronos_store_pg::PgProtoReadStore;
use thiserror::Error;

use crate::pb::order_domain_event::Kind;
use crate::pb::{
    OrderCancelled, OrderConfirmed, OrderCreated, OrderDomainEvent, OrderLifecycleIntegrationEvent,
    OrderSnapshot, OrderSummaryView,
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

impl IntegrationEvent for OrderLifecycleIntegrationEvent {
    fn topic(&self) -> &'static str {
        "ecommerce.orders.v1"
    }

    fn event_type(&self) -> &'static str {
        match self.status.as_str() {
            "CONFIRMED" => "ecommerce.integration.v1.OrderConfirmed",
            "CANCELLED" => "ecommerce.integration.v1.OrderCancelled",
            _ => "ecommerce.integration.v1.OrderUpdated",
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
    const SNAPSHOT_TYPE: &'static str = "ecommerce.order.v1.OrderSnapshot";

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

/// Dual-mode Read Model backing store for `OrderSummaryProjection`:
/// works identically in **Dedicated PostgreSQL Read DB #2** or **In-Memory** mode.
#[derive(Clone)]
pub enum OrderViewStore {
    /// Zero-Extra-DB in-memory read store.
    InMemory(Arc<InMemoryReadStore<String, OrderSummaryView>>),
    /// Dedicated Read DB #2 PostgreSQL Protobuf view store.
    Postgres(PgProtoReadStore<OrderSummaryView>),
}

impl OrderViewStore {
    /// Reads an `OrderSummaryView` by `order_id`.
    pub async fn get(&self, order_id: &str) -> Result<Option<OrderSummaryView>, ChronosError> {
        match self {
            Self::InMemory(store) => Ok(store.get(&order_id.to_owned()).await),
            Self::Postgres(store) => store.get(order_id).await,
        }
    }

    async fn upsert(&self, order_id: &str, view: OrderSummaryView) -> Result<(), ChronosError> {
        match self {
            Self::InMemory(store) => {
                store.upsert(order_id.to_owned(), view).await;
                Ok(())
            }
            Self::Postgres(store) => store.upsert(order_id, &view).await,
        }
    }

    async fn update_or_insert<F>(&self, order_id: &str, f: F) -> Result<(), ChronosError>
    where
        F: FnOnce(&mut OrderSummaryView),
    {
        let owned_id = order_id.to_owned();
        let default_view = move || OrderSummaryView {
            order_id: owned_id,
            ..OrderSummaryView::default()
        };
        match self {
            Self::InMemory(store) => {
                store
                    .update_or_insert_with(order_id.to_owned(), default_view, f)
                    .await;
                Ok(())
            }
            Self::Postgres(store) => {
                store
                    .update_or_insert_with(order_id, default_view, f)
                    .await?;
                Ok(())
            }
        }
    }

    async fn clear(&self) -> Result<(), ChronosError> {
        match self {
            Self::InMemory(store) => {
                store.clear().await;
                Ok(())
            }
            Self::Postgres(store) => store.clear().await,
        }
    }
}

/// CQRS [`Projection`] materializing [`OrderSummaryView`] from internal `order` events
/// (both normal events and 1-message compacted checkpoints).
pub struct OrderSummaryProjection {
    views: OrderViewStore,
}

impl OrderSummaryProjection {
    /// Creates a new projection writing into `views`.
    #[must_use]
    pub const fn new(views: OrderViewStore) -> Self {
        Self { views }
    }
}

#[async_trait]
impl Projection for OrderSummaryProjection {
    fn name(&self) -> &'static str {
        "ecommerce_order_summary"
    }

    async fn handle_event(&self, envelope: &EventEnvelope) -> Result<(), ChronosError> {
        if envelope.aggregate_type != OrderAggregate::AGGREGATE_TYPE {
            return Ok(());
        }
        let event: OrderDomainEvent = decode_proto(&envelope.payload)?;
        self.views
            .update_or_insert(&envelope.aggregate_id, |view| match &event.kind {
                Some(Kind::Created(e)) => {
                    view.customer_id.clone_from(&e.customer_id);
                    view.sku.clone_from(&e.sku);
                    view.quantity = e.quantity;
                    view.total_cents = e.total_cents;
                    "PENDING".clone_into(&mut view.status);
                }
                Some(Kind::Confirmed(e)) => {
                    "CONFIRMED".clone_into(&mut view.status);
                    view.reservation_id.clone_from(&e.reservation_id);
                    view.payment_id.clone_from(&e.payment_id);
                }
                Some(Kind::Cancelled(e)) => {
                    "CANCELLED".clone_into(&mut view.status);
                    view.cancel_reason.clone_from(&e.reason);
                }
                None => {}
            })
            .await
    }

    async fn handle_compacted_state(&self, envelope: &EventEnvelope) -> Result<(), ChronosError> {
        if envelope.aggregate_type != OrderAggregate::AGGREGATE_TYPE {
            return Ok(());
        }
        let snap: OrderSnapshot = decode_proto(&envelope.payload)?;
        self.views
            .upsert(
                &envelope.aggregate_id,
                OrderSummaryView {
                    order_id: envelope.aggregate_id.clone(),
                    customer_id: snap.customer_id,
                    sku: snap.sku,
                    quantity: snap.quantity,
                    total_cents: snap.total_cents,
                    status: snap.status,
                    reservation_id: snap.reservation_id,
                    payment_id: snap.payment_id,
                    cancel_reason: snap.cancel_reason,
                },
            )
            .await
    }

    async fn reset(&self) -> Result<(), ChronosError> {
        self.views.clear().await
    }
}
