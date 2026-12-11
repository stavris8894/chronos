//! Error types shared across all Chronos crates.

use chronos_proto::ProtoError;
use thiserror::Error;

/// Unified error type for Chronos framework operations.
#[derive(Debug, Error)]
pub enum ChronosError {
    /// Two writers tried to update the same aggregate concurrently.
    #[error(
        "optimistic concurrency conflict on {aggregate_type}/{aggregate_id}: \
         expected version {expected}, found {actual}"
    )]
    ConcurrencyConflict {
        /// Logical aggregate type name.
        aggregate_type: String,
        /// Aggregate instance identifier.
        aggregate_id: String,
        /// Version the writer expected.
        expected: u64,
        /// Actual current version in the store.
        actual: u64,
    },

    /// Requested aggregate stream does not exist.
    #[error("aggregate {aggregate_type}/{aggregate_id} not found")]
    NotFound {
        /// Logical aggregate type name.
        aggregate_type: String,
        /// Aggregate instance identifier.
        aggregate_id: String,
    },

    /// Safe stream compaction could not prune events because at least one
    /// projection has not checkpointed past the stream's latest event yet.
    #[error(
        "compaction blocked for {aggregate_id}: stream reaches global sequence \
         {stream_max_sequence}, but minimum projection checkpoint is {min_projection_checkpoint}"
    )]
    CompactionBlocked {
        /// Aggregate instance identifier.
        aggregate_id: String,
        /// Highest global sequence present in this aggregate's stream.
        stream_max_sequence: u64,
        /// Lowest checkpoint among registered projections.
        min_projection_checkpoint: u64,
    },

    /// Protobuf decoding error.
    #[error(transparent)]
    Proto(#[from] ProtoError),

    /// Domain-level validation or business rule rejection.
    #[error("domain error: {0}")]
    Domain(String),

    /// Storage backend error (PostgreSQL, Redis, in-memory, etc.).
    #[error("storage error: {0}")]
    Store(String),

    /// Message broker error (Kafka/Redpanda publish, consume, or commit failure).
    #[error("broker error: {0}")]
    Broker(String),

    /// Invalid framework or worker configuration detected at startup.
    #[error("configuration error: {0}")]
    Configuration(String),
}
