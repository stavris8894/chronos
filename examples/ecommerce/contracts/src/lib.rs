//! Shared **public** wire contracts for the Chronos E-Commerce microservices:
//! - gRPC service definitions (`inventory::v1`, `payment::v1`, `order::v1`)
//! - Kafka `CloudEvents` v1.0 integration event payloads (`events::v1`)
//!
//! Private internal `DomainEvent`s, aggregate `Snapshot`s, and Saga state are
//! intentionally excluded — each microservice owns and evolves its private
//! schemas independently inside its own crate.

use chronos_core::event::{IntegrationEvent, OrderingKey};

/// Public gRPC API for `inventory-svc`.
pub mod inventory {
    /// Version 1 of the Inventory gRPC contract.
    #[allow(missing_docs, clippy::all, clippy::pedantic)]
    pub mod v1 {
        tonic::include_proto!("ecommerce.inventory.v1");
    }
}

/// Public gRPC API for `payment-svc`.
pub mod payment {
    /// Version 1 of the Payment gRPC contract.
    #[allow(missing_docs, clippy::all, clippy::pedantic)]
    pub mod v1 {
        tonic::include_proto!("ecommerce.payment.v1");
    }
}

/// Public gRPC API for `order-svc`.
pub mod order {
    /// Version 1 of the Order gRPC contract.
    #[allow(missing_docs, clippy::all, clippy::pedantic)]
    pub mod v1 {
        tonic::include_proto!("ecommerce.order.v1");
    }
}

/// Public external integration events published to Kafka / Redpanda.
pub mod events {
    /// Version 1 of the E-Commerce Kafka integration events.
    #[allow(missing_docs, clippy::all, clippy::pedantic)]
    pub mod v1 {
        tonic::include_proto!("ecommerce.events.v1");
    }
}

/// Public gRPC contract for `notification-svc` queries.
pub mod notification {
    /// Version 1 of the Notification gRPC API.
    #[allow(missing_docs, clippy::all, clippy::pedantic)]
    pub mod v1 {
        tonic::include_proto!("ecommerce.notification.v1");
    }
}

#[cfg(feature = "telemetry")]
pub mod telemetry;

/// Canonical Kafka topic for order lifecycle `CloudEvents`.
pub const ORDERS_EVENTS_TOPIC: &str = "ecommerce.orders.v1";

impl IntegrationEvent for events::v1::OrderLifecycleIntegrationEvent {
    fn topic(&self) -> &'static str {
        ORDERS_EVENTS_TOPIC
    }

    fn event_type(&self) -> &'static str {
        match self.status.as_str() {
            "CONFIRMED" => "ecommerce.integration.v1.OrderConfirmed",
            "CANCELLED" => "ecommerce.integration.v1.OrderCancelled",
            _ => "ecommerce.integration.v1.OrderUpdated",
        }
    }

    /// Guarantee strict FIFO ordering per customer (`customer_id`) across Kafka partitions.
    fn ordering_key(&self) -> Option<OrderingKey> {
        Some(OrderingKey::custom(&self.customer_id))
    }
}
