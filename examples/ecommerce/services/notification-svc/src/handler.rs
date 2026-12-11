//! Kafka `CloudEvents` v1.0 [`MessageHandler`] for `notification-svc`.

use async_trait::async_trait;
use chronos_core::prelude::*;
use chronos_proto::cloudevents::{ATTR_CORRELATION_ID, ATTR_TRACEPARENT, attr_str, decode_data};
use ecommerce_contracts::events::v1::OrderLifecycleIntegrationEvent;
use tracing::info;

/// Consumes `OrderLifecycleIntegrationEvent` `CloudEvents` from Kafka / Redpanda
/// and emits customer notifications (protected by Chronos's [`InboxStore`]).
#[derive(Debug, Default, Clone, Copy)]
pub struct NotificationHandler;

impl NotificationHandler {
    /// Creates a new [`NotificationHandler`].
    #[must_use]
    pub const fn new() -> Self {
        Self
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

        info!(
            target: "chronos.flow",
            correlation_id = corr,
            traceparent = traceparent,
            from = "kafka",
            to = "notification-svc",
            protocol = "CloudEvent",
            kind = "response",
            summary = %format!(
                "Consumed {short_type} (p{}@{}) -> notified {} (Inbox saved)",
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
