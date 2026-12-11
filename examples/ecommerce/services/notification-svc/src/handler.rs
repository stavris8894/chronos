//! Kafka `CloudEvents` v1.0 [`MessageHandler`] for `notification-svc`.

use std::sync::Arc;

use async_trait::async_trait;
use chrono::Utc;
use chronos_core::prelude::*;
use chronos_proto::cloudevents::{ATTR_CORRELATION_ID, ATTR_TRACEPARENT, attr_str, decode_data};
use ecommerce_contracts::events::v1::OrderLifecycleIntegrationEvent;
use ecommerce_contracts::notification::v1::NotificationRecord;
use tracing::info;
use uuid::Uuid;

use crate::store::{InMemoryNotificationStore, NotificationStore};

/// Consumes `OrderLifecycleIntegrationEvent` `CloudEvents` from Kafka / Redpanda,
/// persists dispatched customer notifications in [`NotificationStore`], and emits
/// structured observability events (protected by Chronos's [`InboxStore`]).
#[derive(Clone)]
pub struct NotificationHandler {
    store: Arc<dyn NotificationStore>,
}

impl std::fmt::Debug for NotificationHandler {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("NotificationHandler")
            .finish_non_exhaustive()
    }
}

impl Default for NotificationHandler {
    fn default() -> Self {
        Self::new()
    }
}

impl NotificationHandler {
    /// Creates a [`NotificationHandler`] backed by an in-memory [`NotificationStore`].
    #[must_use]
    pub fn new() -> Self {
        Self::with_store(Arc::new(InMemoryNotificationStore::new()))
    }

    /// Creates a [`NotificationHandler`] backed by a custom [`NotificationStore`]
    /// (e.g., [`crate::store::PgNotificationStore`] in `notification_db`).
    #[must_use]
    pub fn with_store(store: Arc<dyn NotificationStore>) -> Self {
        Self { store }
    }
}

#[async_trait]
impl MessageHandler for NotificationHandler {
    async fn handle(&self, message: &IncomingMessage) -> Result<(), HandlerError> {
        let ce = &message.event;
        let payload: OrderLifecycleIntegrationEvent =
            decode_data(ce).map_err(HandlerError::permanent)?;
        let corr = attr_str(ce, ATTR_CORRELATION_ID).unwrap_or_default();
        let traceparent = attr_str(ce, ATTR_TRACEPARENT).unwrap_or_default();
        let short_type = ce.r#type.rsplit('.').next().unwrap_or(&ce.r#type);

        let amount_dollars = payload.total_cents / 100;
        let amount_cents = payload.total_cents % 100;
        let text = if payload.status == "CONFIRMED" {
            format!(
                "Hi {}, your order {} (${}.{:02}) is CONFIRMED ({})!",
                payload.customer_id, payload.order_id, amount_dollars, amount_cents, payload.detail
            )
        } else {
            format!(
                "Hi {}, your order {} was {} ({}).",
                payload.customer_id, payload.order_id, payload.status, payload.detail
            )
        };

        let record = NotificationRecord {
            notification_id: format!("notif-{}", &Uuid::new_v4().simple().to_string()[..8]),
            order_id: payload.order_id.clone(),
            customer_id: payload.customer_id.clone(),
            status: payload.status.clone(),
            message: text,
            ce_id: ce.id.clone(),
            topic: message.topic.clone(),
            partition: message.partition,
            offset: message.offset,
            sent_at: Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Secs, true),
        };

        self.store
            .save(record)
            .await
            .map_err(HandlerError::retryable)?;

        info!(
            target: "chronos.flow",
            correlation_id = corr,
            traceparent = traceparent,
            from = "kafka",
            to = "notification-svc",
            protocol = "CloudEvent",
            kind = "response",
            summary = %format!(
                "Consumed {short_type} (p{}@{}) -> notified {} (Inbox + DB saved)",
                message.partition, message.offset, payload.customer_id
            ),
            consumer_group = "notification-svc",
            topic = %message.topic,
            partition = message.partition,
            offset = message.offset,
            ce_id = %ce.id,
            ce_type = %ce.r#type,
            order_id = %payload.order_id,
            customer_id = %payload.customer_id,
            status = %payload.status,
            inbox_action = "MARKED_PROCESSED",
            "consumed CloudEvent and notified customer"
        );

        Ok(())
    }
}
