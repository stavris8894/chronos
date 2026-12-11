//! Command Handler orchestrating load -> validate -> append -> snapshot/compaction.

use std::marker::PhantomData;
use std::sync::Arc;

use chronos_proto::v1::SnapshotRecord;
use chronos_proto::{decode_proto, encode_proto, now_timestamp};
use tracing::{debug, info};

use crate::aggregate::Aggregate;
use crate::error::ChronosError;
use crate::event::{DomainEvent, IntegrationEvent, Metadata, OrderingKey};
use crate::projection::CheckpointStore;
use crate::store::{
    AppendResult, CompactionResult, EventStore, ExpectedVersion, NewEvent, NewOutboxMessage,
};
use crate::upcast::UpcasterChain;

/// Configures automatic snapshotting and terminal-state compaction behavior.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum CompactionPolicy {
    /// Never automatically snapshot or compact (you can still call `compact()` manually).
    #[default]
    Never,
    /// Save a non-destructive Protobuf snapshot every `N` versions.
    SnapshotEvery(u64),
    /// When `aggregate.is_terminal()` becomes `true`, compact the stream into 1 message
    /// (falls back to a non-destructive snapshot if projections haven't caught up yet).
    CompactOnTerminal,
    /// Combine periodic non-destructive snapshots with terminal compaction.
    SnapshotEveryAndCompactOnTerminal(u64),
}

/// Output of executing a command through [`CommandHandler`].
#[derive(Debug)]
pub struct ExecutionResult<A: Aggregate> {
    /// Updated aggregate state after applying the newly persisted events.
    pub aggregate: A,
    /// Details of what was appended to the Write DB and Transactional Outbox.
    pub append: AppendResult,
    /// Populated if terminal compaction ran during this command.
    pub compacted: Option<CompactionResult>,
}

/// Coordinates the full Write-side lifecycle for an [`Aggregate`].
///
/// Also supports **On-Demand Read Mode** (no Read DB required) via [`load`](Self::load),
/// which reconstructs the aggregate directly from its latest snapshot/compacted message
/// plus any trailing events.
pub struct CommandHandler<A, S, C> {
    store: Arc<S>,
    checkpoints: Arc<C>,
    policy: CompactionPolicy,
    event_source: String,
    default_ordering: OrderingKey,
    upcasters: Option<Arc<UpcasterChain>>,
    _marker: PhantomData<fn() -> A>,
}

impl<A: Aggregate, S, C> std::fmt::Debug for CommandHandler<A, S, C> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CommandHandler")
            .field("aggregate_type", &A::AGGREGATE_TYPE)
            .field("policy", &self.policy)
            .field("event_source", &self.event_source)
            .field("default_ordering", &self.default_ordering)
            .finish_non_exhaustive()
    }
}

impl<A, S, C> CommandHandler<A, S, C>
where
    A: Aggregate,
    S: EventStore,
    C: CheckpointStore,
{
    /// Creates a new command handler for aggregate `A` with default `CloudEvents`
    /// `source` set to `"/chronos/<AGGREGATE_TYPE>"` and default external message
    /// ordering set to [`OrderingKey::AggregateId`].
    #[must_use]
    pub fn new(store: Arc<S>, checkpoints: Arc<C>, policy: CompactionPolicy) -> Self {
        Self {
            store,
            checkpoints,
            policy,
            event_source: format!("/chronos/{}", A::AGGREGATE_TYPE),
            default_ordering: OrderingKey::AggregateId,
            upcasters: None,
            _marker: PhantomData,
        }
    }

    /// Sets a custom `CloudEvents` `source` URI-reference for external integration events
    /// emitted by this handler (e.g., `"/services/order-svc"`).
    #[must_use]
    pub fn with_event_source(mut self, source: impl Into<String>) -> Self {
        self.event_source = source.into();
        self
    }

    /// Configures the default broker [`OrderingKey`] for external integration events
    /// emitted by this service whenever neither `CommandOutcome::with_ordering` nor
    /// [`IntegrationEvent::ordering_key`] specifies one.
    ///
    /// Pass [`OrderingKey::Unordered`] if this service does not require strict Kafka
    /// partition ordering and prefers even load distribution across all partitions.
    #[must_use]
    pub fn with_default_ordering(mut self, ordering: OrderingKey) -> Self {
        self.default_ordering = ordering;
        self
    }

    /// Attaches an [`UpcasterChain`] to transparently upgrade historical domain
    /// events when replaying aggregate streams in [`load`](Self::load).
    #[must_use]
    pub fn with_upcasters(mut self, upcasters: Arc<UpcasterChain>) -> Self {
        self.upcasters = Some(upcasters);
        self
    }

    /// Reconstructs aggregate `aggregate_id` by loading its latest snapshot or compacted
    /// checkpoint message and replaying any trailing internal Protobuf events.
    ///
    /// Returns `(aggregate, current_version)` where `current_version == 0` means the
    /// aggregate does not exist yet.
    pub async fn load(&self, aggregate_id: &str) -> Result<(A, u64), ChronosError> {
        let loaded = self
            .store
            .load_stream(A::AGGREGATE_TYPE, aggregate_id)
            .await?;

        let mut aggregate = match loaded.snapshot {
            Some(snap) => {
                let proto_state: A::Snapshot = decode_proto(&snap.payload)?;
                A::from_snapshot(proto_state)
            }
            None => A::default(),
        };

        let events = match &self.upcasters {
            Some(chain) => chain.upcast_all(loaded.events)?,
            None => loaded.events,
        };

        for envelope in &events {
            if envelope.is_compacted {
                let proto_state: A::Snapshot = decode_proto(&envelope.payload)?;
                aggregate = A::from_snapshot(proto_state);
            } else {
                let event: A::Event = decode_proto(&envelope.payload)?;
                aggregate.apply(&event);
            }
        }

        Ok((aggregate, loaded.current_version))
    }

    async fn try_deduplicate(
        &self,
        aggregate_id: &str,
        metadata: &Metadata,
    ) -> Result<Option<ExecutionResult<A>>, ChronosError> {
        let Some(key) = metadata
            .idempotency_key
            .as_deref()
            .filter(|k| !k.is_empty())
        else {
            return Ok(None);
        };

        let Some(previous) = self
            .store
            .find_idempotency_record(A::AGGREGATE_TYPE, aggregate_id, key)
            .await?
        else {
            return Ok(None);
        };

        debug!(
            aggregate_type = A::AGGREGATE_TYPE,
            aggregate_id,
            idempotency_key = key,
            "command deduplicated via write-side idempotency key"
        );
        let (aggregate, _) = self.load(aggregate_id).await?;
        Ok(Some(ExecutionResult {
            aggregate,
            append: previous,
            compacted: None,
        }))
    }

    /// Executes `command` against `aggregate_id`:
    ///
    /// 1. If `metadata.idempotency_key` is set and already committed for this aggregate,
    ///    short-circuits safely and returns the original [`AppendResult`] (`deduplicated = true`)
    ///    with the current aggregate state (preventing false domain errors on retry).
    /// 2. Loads current state (snapshot/compacted message + replay).
    /// 3. Runs domain validation (`aggregate.handle(command)`).
    /// 4. Encodes internal events and external outbox events as Protobuf.
    /// 5. Atomically persists both with optimistic concurrency control & idempotency guard.
    /// 6. Applies the configured [`CompactionPolicy`] (skipped on deduplicated retries).
    pub async fn execute(
        &self,
        aggregate_id: &str,
        command: A::Command,
        metadata: Metadata,
    ) -> Result<ExecutionResult<A>, ChronosError> {
        if let Some(dedup) = self.try_deduplicate(aggregate_id, &metadata).await? {
            return Ok(dedup);
        }

        let (mut aggregate, current_version) = self.load(aggregate_id).await?;

        let outcome = match aggregate.handle(command) {
            Ok(outcome) => outcome,
            Err(err) => {
                // Re-check idempotency in case a concurrent twin request with the exact
                // same key committed between our initial check and `self.load()`.
                if let Some(dedup) = self.try_deduplicate(aggregate_id, &metadata).await? {
                    return Ok(dedup);
                }
                return Err(ChronosError::Domain(err.to_string()));
            }
        };

        let expected = if current_version == 0 {
            ExpectedVersion::NoStream
        } else {
            ExpectedVersion::Exact(current_version)
        };

        let new_events: Vec<NewEvent> = outcome
            .internal_events
            .iter()
            .map(|event| NewEvent {
                event_type: event.event_type().to_owned(),
                schema_version: event.schema_version(),
                payload: encode_proto(event),
                metadata: metadata.clone(),
            })
            .collect();

        let new_outbox: Vec<NewOutboxMessage> = outcome
            .external_events
            .iter()
            .map(|event| {
                let ordering = outcome
                    .ordering_override
                    .clone()
                    .or_else(|| event.ordering_key())
                    .unwrap_or_else(|| self.default_ordering.clone());
                let partition_key = ordering.resolve(aggregate_id).unwrap_or_default();

                NewOutboxMessage {
                    topic: event.topic().to_owned(),
                    partition_key,
                    source: self.event_source.clone(),
                    event_type: event.event_type().to_owned(),
                    subject: Some(aggregate_id.to_owned()),
                    data_schema: event.data_schema().map(str::to_owned),
                    payload: encode_proto(event),
                    metadata: metadata.clone(),
                }
            })
            .collect();

        let append = self
            .store
            .append(
                A::AGGREGATE_TYPE,
                aggregate_id,
                expected,
                new_events,
                new_outbox,
            )
            .await?;

        if append.deduplicated {
            // Concurrent duplicate request raced past the upfront check and was
            // deduplicated inside the atomic store transaction. Reload authoritative
            // state without re-applying local events or re-running compaction.
            let (committed, _) = self.load(aggregate_id).await?;
            return Ok(ExecutionResult {
                aggregate: committed,
                append,
                compacted: None,
            });
        }

        for event in &outcome.internal_events {
            aggregate.apply(event);
        }

        let compacted = self
            .apply_compaction_policy(aggregate_id, &aggregate, append.new_version)
            .await?;

        Ok(ExecutionResult {
            aggregate,
            append,
            compacted,
        })
    }

    /// Explicitly compacts `aggregate_id`'s stream into **1 single Protobuf checkpoint
    /// message** at its current version.
    ///
    /// - When `force == false` (recommended), compaction checks the minimum checkpoint
    ///   across all registered projections so no Read DB projection loses unread events.
    /// - When `force == true`, compaction runs immediately (useful when running without
    ///   persistent projections or during maintenance).
    pub async fn compact(
        &self,
        aggregate_id: &str,
        force: bool,
    ) -> Result<CompactionResult, ChronosError> {
        let (aggregate, version) = self.load(aggregate_id).await?;
        if version == 0 {
            return Err(ChronosError::NotFound {
                aggregate_type: A::AGGREGATE_TYPE.to_owned(),
                aggregate_id: aggregate_id.to_owned(),
            });
        }

        let snapshot = build_snapshot(&aggregate, aggregate_id, version);
        let safe_watermark = if force {
            None
        } else {
            self.checkpoints.min_checkpoint().await?
        };

        self.store.compact_stream(snapshot, safe_watermark).await
    }

    async fn apply_compaction_policy(
        &self,
        aggregate_id: &str,
        aggregate: &A,
        new_version: u64,
    ) -> Result<Option<CompactionResult>, ChronosError> {
        let should_compact_terminal = matches!(
            self.policy,
            CompactionPolicy::CompactOnTerminal
                | CompactionPolicy::SnapshotEveryAndCompactOnTerminal(_)
        ) && aggregate.is_terminal();

        if should_compact_terminal {
            let snapshot = build_snapshot(aggregate, aggregate_id, new_version);
            let min_cp = self.checkpoints.min_checkpoint().await?;

            match self.store.compact_stream(snapshot.clone(), min_cp).await {
                Ok(result) => {
                    info!(
                        aggregate_type = A::AGGREGATE_TYPE,
                        aggregate_id,
                        compacted_version = result.compacted_version,
                        events_compacted = result.events_compacted,
                        "terminal aggregate compacted to 1 message"
                    );
                    return Ok(Some(result));
                }
                Err(ChronosError::CompactionBlocked { .. }) => {
                    // Projections haven't read the terminal event yet: save a non-destructive
                    // snapshot for fast reads now, and allow compaction once projections catch up.
                    debug!(
                        aggregate_type = A::AGGREGATE_TYPE,
                        aggregate_id,
                        "deferred terminal compaction until projections catch up; saved snapshot"
                    );
                    self.store.save_snapshot(snapshot).await?;
                    return Ok(None);
                }
                Err(err) => return Err(err),
            }
        }

        let snapshot_interval = match self.policy {
            CompactionPolicy::SnapshotEvery(n)
            | CompactionPolicy::SnapshotEveryAndCompactOnTerminal(n)
                if n > 0 =>
            {
                Some(n)
            }
            _ => None,
        };

        if let Some(interval) = snapshot_interval
            && new_version > 0
            && new_version.is_multiple_of(interval)
        {
            let snapshot = build_snapshot(aggregate, aggregate_id, new_version);
            self.store.save_snapshot(snapshot).await?;
        }

        Ok(None)
    }
}

fn build_snapshot<A: Aggregate>(aggregate: &A, aggregate_id: &str, version: u64) -> SnapshotRecord {
    let proto_state = aggregate.to_snapshot();
    SnapshotRecord {
        aggregate_type: A::AGGREGATE_TYPE.to_owned(),
        aggregate_id: aggregate_id.to_owned(),
        version,
        state_type: A::SNAPSHOT_TYPE.to_owned(),
        payload: encode_proto(&proto_state).to_vec(),
        is_terminal: aggregate.is_terminal(),
        created_at: Some(now_timestamp()),
    }
}
