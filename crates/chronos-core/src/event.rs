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

/// Controls message ordering guarantees when publishing external [`IntegrationEvent`]s
/// to a partitioned broker such as Kafka / Redpanda.
///
/// Each microservice decides whether it needs strict ordering and *which ID* defines
/// the ordering boundary:
/// - [`OrderingKey::Unordered`] — Publishes with no partition key (`NULL` key in Kafka)
///   so messages load-balance across all partitions for maximum throughput.
/// - [`OrderingKey::AggregateId`] — Keyed by the emitting aggregate's ID (default):
///   strict FIFO ordering per aggregate instance (e.g., all events for `ord-123`).
/// - [`OrderingKey::Custom`] — Keyed by a service-chosen domain ID (e.g., `customer_id`,
///   `tenant_id`, `account_id`): strict FIFO ordering across aggregates sharing that key.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub enum OrderingKey {
    /// No ordering guarantee; broker distributes messages freely across all partitions.
    Unordered,
    /// Guarantee strict FIFO ordering per emitting aggregate instance (`aggregate_id`).
    #[default]
    AggregateId,
    /// Guarantee strict FIFO ordering by a custom service-supplied ID (e.g., `customer_id`).
    Custom(String),
}

impl OrderingKey {
    /// Creates an [`OrderingKey::Custom`] from `key`, normalizing empty strings to
    /// [`OrderingKey::Unordered`].
    #[must_use]
    pub fn custom(key: impl Into<String>) -> Self {
        let key = key.into();
        if key.is_empty() {
            Self::Unordered
        } else {
            Self::Custom(key)
        }
    }

    /// Resolves this ordering strategy into a broker partition key string.
    ///
    /// Returns `None` for [`OrderingKey::Unordered`] (causing Kafka to send a `NULL` key).
    #[must_use]
    pub fn resolve(&self, aggregate_id: &str) -> Option<String> {
        match self {
            Self::Unordered => None,
            Self::AggregateId => (!aggregate_id.is_empty()).then(|| aggregate_id.to_owned()),
            Self::Custom(key) => (!key.is_empty()).then(|| key.clone()),
        }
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

    /// Optional message ordering guarantee for this integration event.
    ///
    /// - Return `None` (default) to inherit the [`crate::handler::CommandHandler`]'s
    ///   default ordering strategy (which defaults to [`OrderingKey::AggregateId`]).
    /// - Return `Some(OrderingKey::Custom(id))` to guarantee strict FIFO ordering by a
    ///   service-chosen domain ID (e.g., `customer_id` or `tenant_id`).
    /// - Return `Some(OrderingKey::Unordered)` when ordering is not needed and you want
    ///   messages distributed across all partitions without a partition key.
    fn ordering_key(&self) -> Option<OrderingKey> {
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
    /// Optional client- or saga-supplied idempotency key for write-side deduplication.
    ///
    /// When set, [`crate::store::EventStore::append`] and [`crate::handler::CommandHandler::execute`]
    /// deduplicate retries atomically inside the Write DB transaction and return the
    /// originally committed [`crate::store::AppendResult`] (`deduplicated = true`).
    pub idempotency_key: Option<String>,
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

    /// Attaches a write-side idempotency key (builder pattern).
    ///
    /// Empty keys are normalized to `None`.
    #[must_use]
    pub fn idempotency_key(mut self, key: impl Into<String>) -> Self {
        let key = key.into();
        self.idempotency_key = (!key.is_empty()).then_some(key);
        self
    }

    /// Clears any write-side idempotency key (builder pattern).
    #[must_use]
    pub fn without_idempotency_key(mut self) -> Self {
        self.idempotency_key = None;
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
            idempotency_key: meta.idempotency_key.unwrap_or_default(),
        }
    }
}

impl From<EventMetadata> for Metadata {
    fn from(proto: EventMetadata) -> Self {
        Self {
            correlation_id: proto.correlation_id,
            causation_id: proto.causation_id,
            traceparent: proto.traceparent,
            idempotency_key: (!proto.idempotency_key.is_empty()).then_some(proto.idempotency_key),
            headers: proto.headers,
        }
    }
}
