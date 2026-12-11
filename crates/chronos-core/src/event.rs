//! Core event traits and cross-cutting tracing metadata.

use std::collections::HashMap;

use chronos_proto::v1::EventMetadata;
use prost::Message;

/// Marker and contract for **internal domain events** persisted in the Write DB.
///
/// Every domain event is a Protobuf message (`prost::Message`), ensuring compact
/// binary storage and forward/backward-compatible schema evolution.
pub trait DomainEvent: Message + Default + Clone + Send + Sync + 'static {
    /// Fully qualified event type identifier, e.g. `"ecommerce.order.v1.OrderCreated"`.
    fn event_type(&self) -> &'static str;

    /// Schema version stored alongside the event payload for upcasting/evolution.
    fn schema_version(&self) -> u32 {
        1
    }
}

/// Marker and contract for **external integration events** published to a message
/// broker (such as Kafka) via the Transactional Outbox, wrapped in a CNCF
/// **`CloudEvents` v1.0** Protobuf envelope.
///
/// Keeping [`IntegrationEvent`] separate from [`DomainEvent`] ensures internal
/// refactoring never breaks downstream microservices.
pub trait IntegrationEvent: Message + Default + Clone + Send + Sync + 'static {
    /// Target message broker topic, e.g. `"orders.events.v1"`.
    fn topic(&self) -> &'static str;

    /// Fully qualified integration event type (`CloudEvents` `type`),
    /// e.g. `"ecommerce.integration.v1.OrderPlaced"`.
    fn event_type(&self) -> &'static str;

    /// Optional `CloudEvents` `dataschema` URI identifying this payload's schema.
    fn data_schema(&self) -> Option<&'static str> {
        None
    }
}

/// Placeholder [`IntegrationEvent`] for aggregates that only emit internal events
/// and do not publish to an external broker.
#[derive(Clone, PartialEq, prost::Message)]
pub struct NoExternalEvent {}

impl IntegrationEvent for NoExternalEvent {
    fn topic(&self) -> &'static str {
        ""
    }

    fn event_type(&self) -> &'static str {
        "chronos.v1.NoExternalEvent"
    }
}

/// Cross-cutting metadata propagated through gRPC, the Write DB, Projections, and Kafka.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Metadata {
    /// Identifier grouping an entire business flow or Saga across microservices.
    pub correlation_id: String,
    /// Identifier of the command or upstream event that caused this event.
    pub causation_id: String,
    /// W3C `traceparent` header for OpenTelemetry distributed tracing.
    pub traceparent: String,
    /// Arbitrary application headers (e.g., `tenant_id`, `user_id`).
    pub headers: HashMap<String, String>,
}

impl Metadata {
    /// Creates metadata initialized with a new correlation ID.
    #[must_use]
    pub fn with_correlation_id(correlation_id: impl Into<String>) -> Self {
        Self {
            correlation_id: correlation_id.into(),
            ..Self::default()
        }
    }

    /// Attaches a causation ID (builder pattern).
    #[must_use]
    pub fn causation_id(mut self, causation_id: impl Into<String>) -> Self {
        self.causation_id = causation_id.into();
        self
    }

    /// Attaches a W3C `traceparent` header (builder pattern).
    #[must_use]
    pub fn traceparent(mut self, traceparent: impl Into<String>) -> Self {
        self.traceparent = traceparent.into();
        self
    }

    /// Inserts a custom key-value header (builder pattern).
    #[must_use]
    pub fn header(mut self, key: impl Into<String>, value: impl Into<String>) -> Self {
        self.headers.insert(key.into(), value.into());
        self
    }
}

impl From<Metadata> for EventMetadata {
    fn from(meta: Metadata) -> Self {
        Self {
            correlation_id: meta.correlation_id,
            causation_id: meta.causation_id,
            traceparent: meta.traceparent,
            headers: meta.headers,
        }
    }
}

impl From<EventMetadata> for Metadata {
    fn from(proto: EventMetadata) -> Self {
        Self {
            correlation_id: proto.correlation_id,
            causation_id: proto.causation_id,
            traceparent: proto.traceparent,
            headers: proto.headers,
        }
    }
}
