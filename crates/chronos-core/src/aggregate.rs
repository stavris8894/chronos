//! Aggregate (write-side domain entity) traits and command outcomes.

use prost::Message;

use crate::event::{DomainEvent, IntegrationEvent, OrderingKey};

/// The output of executing a command against an [`Aggregate`].
///
/// Separates **internal domain events** (stored in the Write DB and projected to
/// Read Models) from **external integration events** (written atomically to the
/// Transactional Outbox for Kafka/MQ consumers).
#[derive(Debug, Clone)]
pub struct CommandOutcome<A: Aggregate> {
    /// Internal domain events to append to this aggregate's event stream.
    pub internal_events: Vec<A::Event>,
    /// External integration events to enqueue in the transactional outbox.
    pub external_events: Vec<A::ExternalEvent>,
    /// Optional per-command ordering override applied to [`Self::external_events`].
    ///
    /// When `None`, each event's [`IntegrationEvent::ordering_key`] is consulted,
    /// falling back to the [`crate::handler::CommandHandler`]'s default ordering.
    pub ordering_override: Option<OrderingKey>,
}

impl<A: Aggregate> CommandOutcome<A> {
    /// Creates an outcome containing only internal domain events.
    #[must_use]
    pub fn internal(events: Vec<A::Event>) -> Self {
        Self {
            internal_events: events,
            external_events: Vec::new(),
            ordering_override: None,
        }
    }

    /// Attaches external integration events to publish via the Transactional Outbox.
    #[must_use]
    pub fn with_external(mut self, events: Vec<A::ExternalEvent>) -> Self {
        self.external_events = events;
        self
    }

    /// Explicitly sets the broker [`OrderingKey`] for external events emitted by this
    /// command (highest precedence over [`IntegrationEvent::ordering_key`] and handler defaults).
    #[must_use]
    pub fn with_ordering(mut self, ordering: OrderingKey) -> Self {
        self.ordering_override = Some(ordering);
        self
    }

    /// Marks external events emitted by this command as [`OrderingKey::Unordered`]
    /// (published with a `NULL` partition key in Kafka for maximum parallelism).
    #[must_use]
    pub fn unordered(mut self) -> Self {
        self.ordering_override = Some(OrderingKey::Unordered);
        self
    }
}

/// Core Event-Sourced Aggregate trait (the **Write Model** in CQRS).
///
/// An aggregate validates commands against its current state, emits immutable
/// Protobuf [`DomainEvent`]s, and reconstructs its state by replaying those events
/// (or starting from a Protobuf [`Snapshot`](Self::Snapshot) / compacted checkpoint).
pub trait Aggregate: Default + Send + Sync + 'static {
    /// Incoming command intent (often mapped from a gRPC request).
    type Command: Send + Sync;
    /// Internal domain event persisted in the Write DB.
    type Event: DomainEvent;
    /// External integration event published to Kafka via the Outbox.
    type ExternalEvent: IntegrationEvent;
    /// Protobuf snapshot representation used for snapshots and stream compaction.
    type Snapshot: Message + Default + Send + Sync;
    /// Domain-specific error type returned when a command violates invariants.
    type Error: std::error::Error + Send + Sync + 'static;

    /// Logical aggregate type name (e.g., `"order"`).
    const AGGREGATE_TYPE: &'static str;

    /// Protobuf type name of the snapshot payload (e.g., `"ecommerce.order.v1.OrderState"`).
    const SNAPSHOT_TYPE: &'static str;

    /// Validates `command` against the current state and returns the resulting events.
    ///
    /// Notice `&self` is **immutable**: `handle` must be pure and never mutate state
    /// directly—state changes only happen inside [`apply`](Self::apply).
    fn handle(&self, command: Self::Command) -> Result<CommandOutcome<Self>, Self::Error>;

    /// Applies a single internal domain event to mutate aggregate state in memory.
    ///
    /// Must be deterministic and infallible so replaying events always produces
    /// the exact same state.
    fn apply(&mut self, event: &Self::Event);

    /// Serializes the current in-memory aggregate into its Protobuf snapshot message.
    fn to_snapshot(&self) -> Self::Snapshot;

    /// Restores an aggregate instance from its Protobuf snapshot message.
    fn from_snapshot(snapshot: Self::Snapshot) -> Self;

    /// Returns `true` when this aggregate has reached a final lifecycle state
    /// (for example `Completed` or `Cancelled`) and can be compacted down to a
    /// single checkpoint message.
    fn is_terminal(&self) -> bool {
        false
    }
}
