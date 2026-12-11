//! Core traits and building blocks for **Chronos** — an Event-Driven Architecture,
//! CQRS, Event Sourcing, and Saga framework for Rust microservices.

pub mod aggregate;
pub mod broker;
pub mod error;
pub mod event;
pub mod handler;
pub mod health;
pub mod memory;
pub mod projection;
pub mod store;
pub mod upcast;

/// Convenient re-exports of the most commonly used Chronos types and traits.
pub mod prelude {
    pub use crate::aggregate::{Aggregate, CommandOutcome};
    pub use crate::broker::{
        BrokerPublisher, ConsumerProcessor, DeadLetterRecord, HandlerError, InboxStore,
        IncomingMessage, MessageHandler, OutboxRelay, OutboxRelayConfig, ProcessingOutcome,
        RetryPolicy,
    };
    pub use crate::error::ChronosError;
    pub use crate::event::{DomainEvent, IntegrationEvent, Metadata, NoExternalEvent, OrderingKey};
    pub use crate::handler::{CommandHandler, CompactionPolicy, ExecutionResult};
    pub use crate::health::{
        ComponentHealth, HealthCheck, HealthRegistry, HealthReport, HealthStatus,
        ProjectionLagHealthCheck,
    };
    pub use crate::memory::{
        InMemoryBroker, InMemoryCheckpointStore, InMemoryEventStore, InMemoryInboxStore,
        InMemoryReadStore,
    };
    pub use crate::projection::{
        CheckpointStore, Projection, ProjectionLag, ProjectionManager, ProjectionManagerConfig,
        ProjectionRunner, ReadApplyOutcome,
    };
    pub use crate::store::{
        AppendResult, CompactionResult, EventStore, ExpectedVersion, LoadedStream, NewEvent,
        NewOutboxMessage,
    };
    pub use crate::upcast::{EventUpcaster, UpcasterChain, UpcastingEventStore, upgrade_envelope};
}
