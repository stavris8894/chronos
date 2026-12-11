//! CQRS Read Model projection & dual-mode store for `order-svc`.

use std::sync::Arc;

use async_trait::async_trait;
use chronos_core::prelude::*;
use chronos_proto::decode_proto;
use chronos_proto::v1::EventEnvelope;
use chronos_store_pg::PgProtoReadStore;
use ecommerce_contracts::order::v1::OrderSummaryView;

use crate::domain::OrderAggregate;
use crate::internal_pb::order_domain_event::Kind;
use crate::internal_pb::{OrderDomainEvent, OrderSnapshot};

/// Canonical projection name registered with [`CheckpointStore`].
pub const ORDER_SUMMARY_PROJECTION_NAME: &str = "ecommerce_order_summary";

/// Dual-mode Read Model backing store for [`OrderSummaryProjection`]:
/// works identically in **Dedicated PostgreSQL Read DB #2** or **Zero-Extra-DB In-Memory** mode.
#[derive(Debug, Clone)]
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

    /// Lists all materialized `OrderSummaryView` entries currently in the Read Model.
    pub async fn list(&self) -> Result<Vec<OrderSummaryView>, ChronosError> {
        match self {
            Self::InMemory(store) => {
                let mut views = store.list().await;
                views.sort_by(|a, b| a.order_id.cmp(&b.order_id));
                Ok(views)
            }
            Self::Postgres(store) => {
                let entries = store.list().await?;
                Ok(entries.into_iter().map(|(_, v)| v).collect())
            }
        }
    }

    async fn upsert_at(
        &self,
        order_id: &str,
        global_sequence: u64,
        view: OrderSummaryView,
    ) -> Result<bool, ChronosError> {
        match self {
            Self::InMemory(store) => Ok(store
                .upsert_at(order_id.to_owned(), global_sequence, view)
                .await),
            Self::Postgres(store) => store.upsert_at(order_id, global_sequence, &view).await,
        }
    }

    async fn apply_at<F>(
        &self,
        order_id: &str,
        global_sequence: u64,
        f: F,
    ) -> Result<ReadApplyOutcome<OrderSummaryView>, ChronosError>
    where
        F: FnOnce(&mut OrderSummaryView),
    {
        let owned_id = order_id.to_owned();
        let default_view = move || OrderSummaryView {
            order_id: owned_id,
            ..OrderSummaryView::default()
        };
        match self {
            Self::InMemory(store) => Ok(store
                .apply_at(order_id.to_owned(), global_sequence, default_view, f)
                .await),
            Self::Postgres(store) => {
                store
                    .apply_at(order_id, global_sequence, default_view, f)
                    .await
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
/// (both normal events and 1-message compacted checkpoints), guarded per row by
/// `last_global_sequence`.
#[derive(Debug)]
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
        ORDER_SUMMARY_PROJECTION_NAME
    }

    async fn handle_event(&self, envelope: &EventEnvelope) -> Result<(), ChronosError> {
        if envelope.aggregate_type != OrderAggregate::AGGREGATE_TYPE {
            return Ok(());
        }
        let event: OrderDomainEvent = decode_proto(&envelope.payload)?;
        self.views
            .apply_at(
                &envelope.aggregate_id,
                envelope.global_sequence,
                |view| match &event.kind {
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
                },
            )
            .await?;
        Ok(())
    }

    async fn handle_compacted_state(&self, envelope: &EventEnvelope) -> Result<(), ChronosError> {
        if envelope.aggregate_type != OrderAggregate::AGGREGATE_TYPE {
            return Ok(());
        }
        let snap: OrderSnapshot = decode_proto(&envelope.payload)?;
        self.views
            .upsert_at(
                &envelope.aggregate_id,
                envelope.global_sequence,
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
            .await?;
        Ok(())
    }

    async fn reset(&self) -> Result<(), ChronosError> {
        self.views.clear().await
    }
}
