//! Write-side Event Store, Transactional Outbox, and Stream Compaction traits.

use async_trait::async_trait;
use bytes::Bytes;
use chronos_proto::Timestamp;
use chronos_proto::cloudevents::CloudEventBuilder;
use chronos_proto::cloudevents::v1::CloudEvent;
use chronos_proto::v1::{EventEnvelope, EventMetadata, OutboxEnvelope, SnapshotRecord};

use crate::error::ChronosError;
use crate::event::Metadata;

/// Optimistic concurrency precondition when appending events to a stream.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ExpectedVersion {
    /// Disable concurrency checks (use sparingly).
    Any,
    /// The aggregate stream must not exist yet (version 0).
    NoStream,
    /// The aggregate stream must currently be at this exact version.
    Exact(u64),
}

/// Unpersisted internal domain event waiting to be written to the [`EventStore`].
#[derive(Debug, Clone)]
pub struct NewEvent {
    /// Fully qualified Protobuf event type name.
    pub event_type: String,
    /// Schema version for event evolution.
    pub schema_version: u32,
    /// Serialized Protobuf payload bytes.
    pub payload: Bytes,
    /// Cross-cutting correlation/causation/trace metadata.
    pub metadata: Metadata,
}

/// Unpersisted external integration event to be wrapped in a CNCF `CloudEvents` v1.0
/// envelope and stored atomically in the Transactional Outbox.
#[derive(Debug, Clone)]
pub struct NewOutboxMessage {
    /// Target Kafka/MQ topic name.
    pub topic: String,
    /// Partition key controlling broker message ordering.
    ///
    /// - Non-empty (e.g. `aggregate_id` or a custom `customer_id`): guarantees strict
    ///   FIFO ordering per key on the same broker partition (and sets the CNCF
    ///   `CloudEvents` `partitionkey` extension attribute).
    /// - Empty (`""`): unordered delivery (sent with a `NULL` key in Kafka so messages
    ///   load-balance across all partitions).
    pub partition_key: String,
    /// `CloudEvents` `source` URI-reference identifying the producing service
    /// (e.g., `"/services/order-svc"`).
    pub source: String,
    /// Fully qualified Protobuf integration event type name (`CloudEvents` `type`).
    pub event_type: String,
    /// Optional `CloudEvents` `subject` (typically `aggregate_id`).
    pub subject: Option<String>,
    /// Optional `CloudEvents` `dataschema` URI.
    pub data_schema: Option<String>,
    /// Serialized Protobuf payload bytes.
    pub payload: Bytes,
    /// Cross-cutting metadata mapped into `CloudEvents` extension attributes.
    pub metadata: Metadata,
}

impl NewOutboxMessage {
    /// Wraps this outbox message in a canonical CNCF `CloudEvents` v1.0 [`CloudEvent`].
    #[must_use]
    pub fn to_cloud_event(
        &self,
        message_id: impl Into<String>,
        occurred_at: Timestamp,
    ) -> CloudEvent {
        let proto_meta: EventMetadata = self.metadata.clone().into();
        let mut builder = CloudEventBuilder::new(message_id, &self.source, &self.event_type)
            .time(occurred_at)
            .metadata(&proto_meta)
            .proto_payload(self.payload.to_vec());

        if let Some(subject) = &self.subject {
            builder = builder.subject(subject);
        }
        if !self.partition_key.is_empty() {
            builder = builder.partition_key(&self.partition_key);
        }
        if let Some(schema) = &self.data_schema {
            builder = builder.data_schema(schema);
        }

        builder.build()
    }
}

/// Result of loading an aggregate stream for replay.
#[derive(Debug, Clone, Default)]
pub struct LoadedStream {
    /// Latest point-in-time snapshot (if one exists).
    pub snapshot: Option<SnapshotRecord>,
    /// Events occurring after `snapshot.version` (or from version 1 if no snapshot exists).
    /// If the stream was compacted into a single checkpoint message, that message has
    /// `is_compacted = true`.
    pub events: Vec<EventEnvelope>,
    /// Current head version of the aggregate stream (`0` if the stream does not exist).
    pub current_version: u64,
}

/// Result returned after atomically appending events and outbox messages.
#[derive(Debug, Clone)]
pub struct AppendResult {
    /// The aggregate's new head version after appending.
    pub new_version: u64,
    /// The newly recorded internal event envelopes (with assigned IDs and global sequences).
    pub recorded_events: Vec<EventEnvelope>,
    /// The newly queued outbox messages.
    pub queued_outbox: Vec<OutboxEnvelope>,
    /// `true` if this call matched an existing write-side `idempotency_key` and
    /// returned the originally committed result without appending new events or outbox rows.
    pub deduplicated: bool,
}

/// Extracts the non-empty write-side `idempotency_key` carried by a batch of
/// [`NewEvent`]s or [`NewOutboxMessage`]s, if present.
#[must_use]
pub fn extract_idempotency_key<'a>(
    events: &'a [NewEvent],
    outbox: &'a [NewOutboxMessage],
) -> Option<&'a str> {
    events
        .iter()
        .find_map(|e| e.metadata.idempotency_key.as_deref())
        .or_else(|| {
            outbox
                .iter()
                .find_map(|m| m.metadata.idempotency_key.as_deref())
        })
        .filter(|k| !k.is_empty())
}

/// Summary of a stream compaction operation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CompactionResult {
    /// Aggregate type that was compacted.
    pub aggregate_type: String,
    /// Aggregate instance that was compacted.
    pub aggregate_id: String,
    /// Aggregate version represented by the compacted checkpoint message.
    pub compacted_version: u64,
    /// Number of historical events replaced by the single compacted checkpoint.
    pub events_compacted: usize,
}

/// Persistent Write-DB abstraction supporting Event Sourcing, Transactional Outbox,
/// Snapshots, and Safe Stream Compaction.
#[async_trait]
pub trait EventStore: Send + Sync {
    /// Loads the latest snapshot (if any) and all subsequent events for an aggregate.
    async fn load_stream(
        &self,
        aggregate_type: &str,
        aggregate_id: &str,
    ) -> Result<LoadedStream, ChronosError>;

    /// Atomically appends internal domain events AND external outbox messages in a
    /// single transaction, enforcing [`ExpectedVersion`] optimistic concurrency.
    ///
    /// If the events carry a non-empty [`Metadata::idempotency_key`], the store checks
    /// for a previously committed record with the same `(aggregate_type, aggregate_id,
    /// idempotency_key)` inside the same transaction before checking `expected_version`.
    /// When found, no new events or outbox rows are written and the original
    /// [`AppendResult`] is returned with `deduplicated = true`.
    async fn append(
        &self,
        aggregate_type: &str,
        aggregate_id: &str,
        expected_version: ExpectedVersion,
        events: Vec<NewEvent>,
        outbox: Vec<NewOutboxMessage>,
    ) -> Result<AppendResult, ChronosError>;

    /// Looks up a previously committed write-side idempotency record for
    /// `(aggregate_type, aggregate_id, idempotency_key)`.
    ///
    /// Returns `Ok(Some(result))` (with `result.deduplicated == true`) if a write with
    /// this key already committed, or `Ok(None)` otherwise.
    async fn find_idempotency_record(
        &self,
        aggregate_type: &str,
        aggregate_id: &str,
        idempotency_key: &str,
    ) -> Result<Option<AppendResult>, ChronosError>;

    /// Reads internal events across all aggregates strictly after `after_global_sequence`.
    ///
    /// Used by automatic projections (both Read-DB and In-Memory modes) to stay in sync.
    async fn read_all_from(
        &self,
        after_global_sequence: u64,
        limit: usize,
    ) -> Result<Vec<EventEnvelope>, ChronosError>;

    /// Returns the highest `global_sequence` currently recorded in the store (`0` if empty).
    ///
    /// Used by [`crate::projection::ProjectionRunner::lag_report`] and
    /// [`crate::projection::ProjectionManager::lag_report`] to compute per-projection lag.
    async fn head_global_sequence(&self) -> Result<u64, ChronosError> {
        Ok(0)
    }

    /// Persists a non-destructive Protobuf snapshot without deleting historical events.
    async fn save_snapshot(&self, snapshot: SnapshotRecord) -> Result<(), ChronosError>;

    /// Compacts all events `<= snapshot.version` for an aggregate into **one single
    /// compacted checkpoint message** (`is_compacted = true`) and updates its snapshot.
    ///
    /// If `safe_up_to_global_sequence` is `Some(min_cp)`, compaction refuses to run and
    /// returns [`ChronosError::CompactionBlocked`] if any event being compacted has a
    /// `global_sequence > min_cp` (preventing unread events from disappearing before
    /// Read-DB projections process them).
    async fn compact_stream(
        &self,
        snapshot: SnapshotRecord,
        safe_up_to_global_sequence: Option<u64>,
    ) -> Result<CompactionResult, ChronosError>;

    /// Fetches unpublished messages from the Transactional Outbox for the Kafka relay.
    async fn pending_outbox(&self, limit: usize) -> Result<Vec<OutboxEnvelope>, ChronosError>;

    /// Marks outbox messages as published after the broker acknowledges them.
    async fn mark_outbox_published(&self, message_ids: &[String]) -> Result<(), ChronosError>;
}
