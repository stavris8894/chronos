//! Thread-safe in-memory implementations of [`EventStore`], [`CheckpointStore`],
//! and a generic [`InMemoryReadStore`] for Zero-Extra-DB Read Mode and fast tests.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::hash::Hash;

use async_trait::async_trait;
use chronos_proto::now_timestamp;
use chronos_proto::v1::{EventEnvelope, OutboxEnvelope, SnapshotRecord};
use tokio::sync::RwLock;
use uuid::Uuid;

use crate::broker::{BrokerPublisher, DeadLetterRecord, InboxStore};
use crate::error::ChronosError;
use crate::projection::{CheckpointStore, ReadApplyOutcome};
use crate::store::{
    AppendResult, CompactionResult, EventStore, ExpectedVersion, LoadedStream, NewEvent,
    NewOutboxMessage, extract_idempotency_key,
};

type StreamKey = (String, String);
type IdempotencyKey = (String, String, String);

#[derive(Debug, Default)]
struct StoreInner {
    /// Monotonically increasing global sequence number (1-based).
    global_sequence: u64,
    /// All events keyed by their `global_sequence` for ordered projection tailing.
    global_log: BTreeMap<u64, EventEnvelope>,
    /// Per-aggregate list of `global_sequence` keys currently in `global_log`.
    streams: HashMap<StreamKey, Vec<u64>>,
    /// Current head version per aggregate (preserved even across compaction).
    versions: HashMap<StreamKey, u64>,
    /// Latest point-in-time snapshot per aggregate.
    snapshots: HashMap<StreamKey, SnapshotRecord>,
    /// Transactional outbox entries awaiting broker publication.
    outbox: Vec<(OutboxEnvelope, bool)>,
    /// Write-side idempotency records keyed by `(aggregate_type, aggregate_id, idempotency_key)`.
    idempotency: HashMap<IdempotencyKey, AppendResult>,
}

/// Thread-safe, in-memory [`EventStore`] supporting optimistic concurrency,
/// Transactional Outbox, snapshots, and safe stream compaction.
#[derive(Debug, Default)]
pub struct InMemoryEventStore {
    inner: RwLock<StoreInner>,
}

impl InMemoryEventStore {
    /// Creates an empty in-memory event store.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Returns the number of events currently stored for a given aggregate stream.
    /// Useful in tests and diagnostics to verify compaction reduced event count to 1.
    pub async fn stream_event_count(&self, aggregate_type: &str, aggregate_id: &str) -> usize {
        let guard = self.inner.read().await;
        guard
            .streams
            .get(&(aggregate_type.to_owned(), aggregate_id.to_owned()))
            .map_or(0, Vec::len)
    }
}

#[async_trait]
impl EventStore for InMemoryEventStore {
    async fn load_stream(
        &self,
        aggregate_type: &str,
        aggregate_id: &str,
    ) -> Result<LoadedStream, ChronosError> {
        let key = (aggregate_type.to_owned(), aggregate_id.to_owned());
        let guard = self.inner.read().await;

        let current_version = guard.versions.get(&key).copied().unwrap_or(0);
        let snapshot = guard.snapshots.get(&key).cloned();
        let snapshot_version = snapshot.as_ref().map_or(0, |s| s.version);

        let events = guard.streams.get(&key).map_or_default(|seqs| {
            seqs.iter()
                .filter_map(|seq| guard.global_log.get(seq))
                .filter(|env| env.aggregate_version > snapshot_version)
                .cloned()
                .collect()
        });

        Ok(LoadedStream {
            snapshot,
            events,
            current_version,
        })
    }

    async fn append(
        &self,
        aggregate_type: &str,
        aggregate_id: &str,
        expected_version: ExpectedVersion,
        events: Vec<NewEvent>,
        outbox: Vec<NewOutboxMessage>,
    ) -> Result<AppendResult, ChronosError> {
        let key = (aggregate_type.to_owned(), aggregate_id.to_owned());
        let idempotency_key = extract_idempotency_key(&events, &outbox).map(str::to_owned);
        let mut guard = self.inner.write().await;

        if let Some(ref idem_key) = idempotency_key
            && let Some(existing) = guard.idempotency.get(&(
                aggregate_type.to_owned(),
                aggregate_id.to_owned(),
                idem_key.clone(),
            ))
        {
            let mut dedup = existing.clone();
            dedup.deduplicated = true;
            return Ok(dedup);
        }

        let actual_version = guard.versions.get(&key).copied().unwrap_or(0);
        match expected_version {
            ExpectedVersion::NoStream if actual_version != 0 => {
                return Err(ChronosError::ConcurrencyConflict {
                    aggregate_type: aggregate_type.to_owned(),
                    aggregate_id: aggregate_id.to_owned(),
                    expected: 0,
                    actual: actual_version,
                });
            }
            ExpectedVersion::Exact(expected) if actual_version != expected => {
                return Err(ChronosError::ConcurrencyConflict {
                    aggregate_type: aggregate_type.to_owned(),
                    aggregate_id: aggregate_id.to_owned(),
                    expected,
                    actual: actual_version,
                });
            }
            ExpectedVersion::Any | ExpectedVersion::NoStream | ExpectedVersion::Exact(_) => {}
        }

        let mut next_version = actual_version;
        let mut recorded_events = Vec::with_capacity(events.len());
        let mut appended_seqs = Vec::with_capacity(events.len());

        for new_event in events {
            next_version += 1;
            guard.global_sequence += 1;
            let global_seq = guard.global_sequence;

            let envelope = EventEnvelope {
                event_id: Uuid::now_v7().to_string(),
                aggregate_type: aggregate_type.to_owned(),
                aggregate_id: aggregate_id.to_owned(),
                aggregate_version: next_version,
                global_sequence: global_seq,
                event_type: new_event.event_type,
                schema_version: new_event.schema_version,
                payload: new_event.payload.to_vec(),
                is_compacted: false,
                occurred_at: Some(now_timestamp()),
                metadata: Some(new_event.metadata.into()),
            };

            guard.global_log.insert(global_seq, envelope.clone());
            appended_seqs.push(global_seq);
            recorded_events.push(envelope);
        }

        guard
            .streams
            .entry(key.clone())
            .or_default()
            .extend(appended_seqs);
        guard.versions.insert(key, next_version);

        let mut queued_outbox = Vec::with_capacity(outbox.len());
        for msg in outbox {
            let message_id = Uuid::now_v7().to_string();
            let cloud_event = msg.to_cloud_event(&message_id, now_timestamp());
            let envelope = OutboxEnvelope {
                message_id,
                topic: msg.topic,
                partition_key: msg.partition_key,
                event: Some(cloud_event),
            };
            guard.outbox.push((envelope.clone(), false));
            queued_outbox.push(envelope);
        }

        let result = AppendResult {
            new_version: next_version,
            recorded_events,
            queued_outbox,
            deduplicated: false,
        };

        if let Some(idem_key) = idempotency_key {
            guard.idempotency.insert(
                (aggregate_type.to_owned(), aggregate_id.to_owned(), idem_key),
                result.clone(),
            );
        }

        Ok(result)
    }

    async fn find_idempotency_record(
        &self,
        aggregate_type: &str,
        aggregate_id: &str,
        idempotency_key: &str,
    ) -> Result<Option<AppendResult>, ChronosError> {
        let guard = self.inner.read().await;
        Ok(guard
            .idempotency
            .get(&(
                aggregate_type.to_owned(),
                aggregate_id.to_owned(),
                idempotency_key.to_owned(),
            ))
            .map(|existing| {
                let mut dedup = existing.clone();
                dedup.deduplicated = true;
                dedup
            }))
    }

    async fn read_all_from(
        &self,
        after_global_sequence: u64,
        limit: usize,
    ) -> Result<Vec<EventEnvelope>, ChronosError> {
        let guard = self.inner.read().await;
        let events = guard
            .global_log
            .range((after_global_sequence.saturating_add(1))..)
            .take(limit)
            .map(|(_, env)| env.clone())
            .collect();
        Ok(events)
    }

    async fn head_global_sequence(&self) -> Result<u64, ChronosError> {
        let guard = self.inner.read().await;
        Ok(guard.global_sequence)
    }

    async fn save_snapshot(&self, snapshot: SnapshotRecord) -> Result<(), ChronosError> {
        let key = (
            snapshot.aggregate_type.clone(),
            snapshot.aggregate_id.clone(),
        );
        let mut guard = self.inner.write().await;
        guard.snapshots.insert(key, snapshot);
        Ok(())
    }

    async fn compact_stream(
        &self,
        snapshot: SnapshotRecord,
        safe_up_to_global_sequence: Option<u64>,
    ) -> Result<CompactionResult, ChronosError> {
        let key = (
            snapshot.aggregate_type.clone(),
            snapshot.aggregate_id.clone(),
        );
        let mut guard = self.inner.write().await;

        let seqs = guard
            .streams
            .get(&key)
            .cloned()
            .ok_or_else(|| ChronosError::NotFound {
                aggregate_type: snapshot.aggregate_type.clone(),
                aggregate_id: snapshot.aggregate_id.clone(),
            })?;

        let mut to_compact: Vec<u64> = Vec::new();
        let mut remaining: Vec<u64> = Vec::new();
        let mut max_compacted_seq: u64 = 0;

        for seq in seqs {
            if let Some(env) = guard.global_log.get(&seq) {
                if env.aggregate_version <= snapshot.version {
                    max_compacted_seq = max_compacted_seq.max(seq);
                    to_compact.push(seq);
                } else {
                    remaining.push(seq);
                }
            }
        }

        if let Some(min_cp) = safe_up_to_global_sequence
            && max_compacted_seq > min_cp
        {
            return Err(ChronosError::CompactionBlocked {
                aggregate_id: snapshot.aggregate_id,
                stream_max_sequence: max_compacted_seq,
                min_projection_checkpoint: min_cp,
            });
        }

        let events_compacted = to_compact.len();
        for seq in to_compact {
            guard.global_log.remove(&seq);
        }

        // Insert 1 compacted checkpoint record at `max_compacted_seq` so:
        // - Already-caught-up projections (`checkpoint >= max_compacted_seq`) skip it.
        // - Newly built/rebuilt projections (`checkpoint == 0`) see the final compacted state!
        let checkpoint_seq = if max_compacted_seq > 0 {
            max_compacted_seq
        } else {
            guard.global_sequence += 1;
            guard.global_sequence
        };

        let compacted_envelope = EventEnvelope {
            event_id: Uuid::now_v7().to_string(),
            aggregate_type: snapshot.aggregate_type.clone(),
            aggregate_id: snapshot.aggregate_id.clone(),
            aggregate_version: snapshot.version,
            global_sequence: checkpoint_seq,
            event_type: snapshot.state_type.clone(),
            schema_version: 1,
            payload: snapshot.payload.clone(),
            is_compacted: true,
            occurred_at: snapshot.created_at,
            metadata: None,
        };

        guard.global_log.insert(checkpoint_seq, compacted_envelope);

        let mut new_stream_seqs = Vec::with_capacity(1 + remaining.len());
        new_stream_seqs.push(checkpoint_seq);
        new_stream_seqs.extend(remaining);
        guard.streams.insert(key.clone(), new_stream_seqs);

        let compacted_version = snapshot.version;
        let aggregate_type = snapshot.aggregate_type.clone();
        let aggregate_id = snapshot.aggregate_id.clone();
        guard.snapshots.insert(key, snapshot);

        Ok(CompactionResult {
            aggregate_type,
            aggregate_id,
            compacted_version,
            events_compacted,
        })
    }

    async fn pending_outbox(&self, limit: usize) -> Result<Vec<OutboxEnvelope>, ChronosError> {
        let guard = self.inner.read().await;
        let pending = guard
            .outbox
            .iter()
            .filter(|(_, published)| !published)
            .take(limit)
            .map(|(env, _)| env.clone())
            .collect();
        Ok(pending)
    }

    async fn mark_outbox_published(&self, message_ids: &[String]) -> Result<(), ChronosError> {
        let mut guard = self.inner.write().await;
        for (env, published) in &mut guard.outbox {
            if message_ids.iter().any(|id| id == &env.message_id) {
                *published = true;
            }
        }
        Ok(())
    }
}

/// Thread-safe in-memory [`CheckpointStore`].
#[derive(Debug, Default)]
pub struct InMemoryCheckpointStore {
    checkpoints: RwLock<HashMap<String, u64>>,
}

impl InMemoryCheckpointStore {
    /// Creates an empty checkpoint store.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }
}

#[async_trait]
impl CheckpointStore for InMemoryCheckpointStore {
    async fn get_checkpoint(&self, projection_name: &str) -> Result<u64, ChronosError> {
        let guard = self.checkpoints.read().await;
        Ok(guard.get(projection_name).copied().unwrap_or(0))
    }

    async fn set_checkpoint(
        &self,
        projection_name: &str,
        global_sequence: u64,
    ) -> Result<(), ChronosError> {
        let mut guard = self.checkpoints.write().await;
        guard.insert(projection_name.to_owned(), global_sequence);
        Ok(())
    }

    async fn register_projection(&self, projection_name: &str) -> Result<(), ChronosError> {
        let mut guard = self.checkpoints.write().await;
        guard.entry(projection_name.to_owned()).or_insert(0);
        Ok(())
    }

    async fn min_checkpoint(&self) -> Result<Option<u64>, ChronosError> {
        let guard = self.checkpoints.read().await;
        Ok(guard.values().copied().min())
    }

    fn is_shared(&self) -> bool {
        false
    }
}

/// Generic thread-safe in-memory Read Model store for **Zero-Extra-DB mode**.
///
/// Projections can materialize read views directly into this store—no second
/// database required—and warm up automatically on startup via [`crate::projection::ProjectionRunner`].
///
/// Tracks an optional per-key `last_global_sequence` watermark so [`Self::apply_at`]
/// and [`Self::upsert_at`] skip duplicate event replays idempotently.
#[derive(Debug)]
pub struct InMemoryReadStore<K, V> {
    data: RwLock<HashMap<K, (V, u64)>>,
}

impl<K, V> Default for InMemoryReadStore<K, V> {
    fn default() -> Self {
        Self {
            data: RwLock::new(HashMap::new()),
        }
    }
}

impl<K, V> InMemoryReadStore<K, V>
where
    K: Eq + Hash + Clone + Send + Sync,
    V: Clone + Send + Sync,
{
    /// Creates an empty in-memory read store.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Inserts or replaces a projected view by key (unguarded overwrite).
    pub async fn upsert(&self, key: K, value: V) {
        let mut guard = self.data.write().await;
        let seq = guard.get(&key).map_or(0, |(_, s)| *s);
        guard.insert(key, (value, seq));
    }

    /// Idempotently inserts or replaces a projected view only if `global_sequence`
    /// is strictly greater than the row's stored `last_global_sequence`.
    ///
    /// Returns `true` if applied, or `false` if skipped as an already-applied replay.
    pub async fn upsert_at(&self, key: K, global_sequence: u64, value: V) -> bool {
        let mut guard = self.data.write().await;
        if let Some((_, existing_seq)) = guard.get(&key)
            && *existing_seq >= global_sequence
        {
            return false;
        }
        guard.insert(key, (value, global_sequence));
        true
    }

    /// Fetches a cloned view by key.
    pub async fn get(&self, key: &K) -> Option<V> {
        self.data.read().await.get(key).map(|(v, _)| v.clone())
    }

    /// Mutates an existing view in-place if present, or inserts a default first.
    pub async fn update_or_insert_with<F>(&self, key: K, default_fn: impl FnOnce() -> V, f: F)
    where
        F: FnOnce(&mut V),
    {
        let mut guard = self.data.write().await;
        let (entry, _) = guard.entry(key).or_insert_with(|| (default_fn(), 0));
        f(entry);
    }

    /// Idempotently loads (or initializes via `default_fn`), mutates via `f`, and
    /// advances the key's `last_global_sequence` **only if** `global_sequence` is
    /// strictly greater than the key's previously applied watermark.
    ///
    /// Prevents double-counting (e.g. `total_orders += 1`) if a projection worker
    /// crashes between updating the Read Model and advancing its checkpoint.
    pub async fn apply_at<F>(
        &self,
        key: K,
        global_sequence: u64,
        default_fn: impl FnOnce() -> V,
        f: F,
    ) -> ReadApplyOutcome<V>
    where
        F: FnOnce(&mut V),
    {
        let mut guard = self.data.write().await;
        if let Some((_, existing_seq)) = guard.get(&key)
            && *existing_seq >= global_sequence
        {
            return ReadApplyOutcome::SkippedDuplicate;
        }
        let (entry, seq) = guard.entry(key).or_insert_with(|| (default_fn(), 0));
        f(entry);
        *seq = global_sequence;
        ReadApplyOutcome::Applied(entry.clone())
    }

    /// Removes a view by key.
    pub async fn remove(&self, key: &K) -> Option<V> {
        self.data.write().await.remove(key).map(|(v, _)| v)
    }

    /// Returns all currently materialized views.
    pub async fn list(&self) -> Vec<V> {
        self.data
            .read()
            .await
            .values()
            .map(|(v, _)| v.clone())
            .collect()
    }

    /// Clears all materialized views (used during projection rebuilds).
    pub async fn clear(&self) {
        self.data.write().await.clear();
    }
}

/// Thread-safe in-memory [`InboxStore`] for fast idempotency tests and Zero-Extra-DB mode.
#[derive(Debug, Default)]
pub struct InMemoryInboxStore {
    processed: RwLock<HashSet<(String, String)>>,
}

impl InMemoryInboxStore {
    /// Creates an empty in-memory inbox deduplication store.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Returns the total number of `(consumer_group, message_id)` records stored.
    pub async fn len(&self) -> usize {
        self.processed.read().await.len()
    }

    /// Returns `true` if no messages have been recorded yet.
    pub async fn is_empty(&self) -> bool {
        self.processed.read().await.is_empty()
    }
}

#[async_trait]
impl InboxStore for InMemoryInboxStore {
    async fn has_processed(
        &self,
        consumer_group: &str,
        message_id: &str,
    ) -> Result<bool, ChronosError> {
        let guard = self.processed.read().await;
        Ok(guard.contains(&(consumer_group.to_owned(), message_id.to_owned())))
    }

    async fn mark_processed(
        &self,
        consumer_group: &str,
        message_id: &str,
    ) -> Result<bool, ChronosError> {
        let mut guard = self.processed.write().await;
        Ok(guard.insert((consumer_group.to_owned(), message_id.to_owned())))
    }
}

#[derive(Debug, Default)]
struct BrokerInner {
    published: Vec<OutboxEnvelope>,
    dead_letters: Vec<DeadLetterRecord>,
    fail_next_publishes: usize,
}

/// Thread-safe in-memory [`BrokerPublisher`] capturing published `OutboxEnvelope`s
/// and `DeadLetterRecord`s for fast, deterministic Outbox Relay & DLQ tests.
#[derive(Debug, Default)]
pub struct InMemoryBroker {
    inner: RwLock<BrokerInner>,
}

impl InMemoryBroker {
    /// Creates an empty in-memory broker.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Configures the next `n` calls to `publish()` to return a transient
    /// [`ChronosError::Broker`] error (useful for testing partial-batch recovery).
    pub async fn fail_next_publishes(&self, count: usize) {
        self.inner.write().await.fail_next_publishes = count;
    }

    /// Returns a snapshot of all published external outbox envelopes.
    pub async fn published(&self) -> Vec<OutboxEnvelope> {
        self.inner.read().await.published.clone()
    }

    /// Returns a snapshot of all messages routed to Dead Letter Queues.
    pub async fn dead_letters(&self) -> Vec<DeadLetterRecord> {
        self.inner.read().await.dead_letters.clone()
    }
}

#[async_trait]
impl BrokerPublisher for InMemoryBroker {
    async fn publish(&self, envelope: &OutboxEnvelope) -> Result<(), ChronosError> {
        let mut guard = self.inner.write().await;
        if guard.fail_next_publishes > 0 {
            guard.fail_next_publishes -= 1;
            return Err(ChronosError::Broker(
                "simulated transient broker failure".to_owned(),
            ));
        }
        guard.published.push(envelope.clone());
        Ok(())
    }

    async fn publish_dlq(&self, record: &DeadLetterRecord) -> Result<(), ChronosError> {
        self.inner.write().await.dead_letters.push(record.clone());
        Ok(())
    }
}
