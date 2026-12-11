//! Event-sourced stateful **Saga Orchestrator** for **Chronos** microservices.
//!
//! Sagas coordinate multi-step distributed workflows (across gRPC and Kafka) by
//! persisting every step transition and Protobuf context snapshot into any Chronos
//! [`chronos_core::store::EventStore`]. When any forward step fails or times out,
//! [`SagaRunner`] automatically runs compensating rollback actions in reverse order
//! and supports crash recovery via [`SagaRunner::resume`].

pub mod definition;
mod journal;
pub mod recovery;
pub mod runner;

pub use definition::{SagaDefinition, SagaStep};
pub use recovery::{SagaRecoveryConfig, SagaRecoverySweep, SagaRecoveryWorker};
pub use runner::{SagaOutcome, SagaRunner, SagaState, SagaStatus};

/// Convenient re-exports for defining and running Chronos Sagas.
pub mod prelude {
    pub use crate::definition::{SagaDefinition, SagaStep};
    pub use crate::recovery::{SagaRecoveryConfig, SagaRecoverySweep, SagaRecoveryWorker};
    pub use crate::runner::{SagaOutcome, SagaRunner, SagaState, SagaStatus};
}
