//! Automatic Read-Model Projections and Checkpoint tracking.
//!
//! Projections work identically in **both** Read Model modes:
//! - **Dedicated Read DB mode**: Your [`Projection`] writes materialized views into
//!   a second database (e.g., PostgreSQL / MongoDB / Redis) and stores checkpoints there.
//! - **Zero-Extra-DB mode**: Your [`Projection`] writes into [`crate::memory::InMemoryReadStore`]
//!   and warms up automatically on startup by replaying from the Write DB.

use std::sync::Arc;

use async_trait::async_trait;
use chronos_proto::v1::EventEnvelope;
use tracing::{debug, info};

use crate::error::ChronosError;
use crate::store::EventStore;

/// Outcome of applying a projection update guarded by a per-row `last_global_sequence`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ReadApplyOutcome<V> {
    /// The event's `global_sequence` was strictly newer than the row's watermark and
    /// the view was updated.
    Applied(V),
    /// The row had already processed `>= global_sequence`; the duplicate replay was
    /// skipped safely without re-mutating the view.
    SkippedDuplicate,
}

/// Persists each projection's last processed `global_sequence` watermark.
///
/// Tracking checkpoints enables:
/// 1. Resuming cleanly after restarts without reprocessing the whole history.
/// 2. Computing [`min_checkpoint`](Self::min_checkpoint) so stream compaction never
///    prunes events that a Read-DB projection has not consumed yet.
#[async_trait]
pub trait CheckpointStore: Send + Sync {
    /// Returns the last processed `global_sequence` for `projection_name` (`0` if new).
    async fn get_checkpoint(&self, projection_name: &str) -> Result<u64, ChronosError>;

    /// Advances the checkpoint for `projection_name` to `global_sequence`.
    async fn set_checkpoint(
        &self,
        projection_name: &str,
        global_sequence: u64,
    ) -> Result<(), ChronosError>;

    /// Registers a projection name so it is included in [`min_checkpoint`](Self::min_checkpoint)
    /// even before it processes its first event (starts at `0`).
    async fn register_projection(&self, projection_name: &str) -> Result<(), ChronosError>;

    /// Returns the minimum checkpoint across all registered projections, or `None` if no
    /// projections are registered (e.g. a write-only service with no projections).
    async fn min_checkpoint(&self) -> Result<Option<u64>, ChronosError>;

    /// Returns `true` if this checkpoint store is shared/durable across multiple
    /// pods (e.g., PostgreSQL Read DB #2), or `false` if it is local to a single
    /// process (e.g., [`crate::memory::InMemoryCheckpointStore`]).
    ///
    /// Used by workers such as `PgProjectionWorker` to reject invalid
    /// configurations like enabling single-leader election in Zero-Extra-DB mode.
    fn is_shared(&self) -> bool {
        true
    }
}

/// Automatically transforms internal Write-DB events into a query-optimized Read Model.
#[async_trait]
pub trait Projection: Send + Sync {
    /// Unique stable name for this projection (used as its checkpoint key).
    fn name(&self) -> &'static str;

    /// Handles a normal internal domain event (`envelope.is_compacted == false`).
    async fn handle_event(&self, envelope: &EventEnvelope) -> Result<(), ChronosError>;

    /// Handles a compacted aggregate state checkpoint (`envelope.is_compacted == true`).
    ///
    /// Called when a brand-new or rebuilt projection replays a stream whose historical
    /// events were already compacted into a single checkpoint message.
    async fn handle_compacted_state(&self, envelope: &EventEnvelope) -> Result<(), ChronosError>;

    /// Clears all materialized data owned by this projection so it can be rebuilt from
    /// scratch via [`ProjectionRunner::rebuild`].
    async fn reset(&self) -> Result<(), ChronosError>;
}

/// Drives one or more [`Projection`]s against an [`EventStore`] and [`CheckpointStore`].
pub struct ProjectionRunner<S, C> {
    store: Arc<S>,
    checkpoints: Arc<C>,
    projections: Vec<Arc<dyn Projection>>,
}

impl<S, C> std::fmt::Debug for ProjectionRunner<S, C> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let names: Vec<&str> = self.projections.iter().map(|p| p.name()).collect();
        f.debug_struct("ProjectionRunner")
            .field("projections", &names)
            .finish_non_exhaustive()
    }
}

impl<S, C> ProjectionRunner<S, C>
where
    S: EventStore,
    C: CheckpointStore,
{
    /// Creates a new projection runner.
    #[must_use]
    pub fn new(store: Arc<S>, checkpoints: Arc<C>) -> Self {
        Self {
            store,
            checkpoints,
            projections: Vec::new(),
        }
    }

    /// Returns `true` if the underlying [`CheckpointStore`] is shared across pods
    /// (Dedicated Read DB #2) or `false` if it is process-local (Zero-Extra-DB mode).
    #[must_use]
    pub fn checkpoints_are_shared(&self) -> bool {
        self.checkpoints.is_shared()
    }

    /// Registers a projection to be managed by this runner.
    pub async fn register(&mut self, projection: Arc<dyn Projection>) -> Result<(), ChronosError> {
        self.checkpoints
            .register_projection(projection.name())
            .await?;
        self.projections.push(projection);
        Ok(())
    }

    /// Pulls and applies up to `batch_size` new internal events for every registered
    /// projection, returning the total number of events applied across all projections.
    pub async fn sync_once(&self, batch_size: usize) -> Result<usize, ChronosError> {
        let mut total_applied = 0;

        for projection in &self.projections {
            let name = projection.name();
            let checkpoint = self.checkpoints.get_checkpoint(name).await?;
            let events = self.store.read_all_from(checkpoint, batch_size).await?;

            if events.is_empty() {
                continue;
            }

            let mut last_seq = checkpoint;
            for envelope in &events {
                if envelope.is_compacted {
                    projection.handle_compacted_state(envelope).await?;
                } else {
                    projection.handle_event(envelope).await?;
                }
                last_seq = envelope.global_sequence;
                total_applied += 1;
            }

            self.checkpoints.set_checkpoint(name, last_seq).await?;
            debug!(
                projection = name,
                events_applied = events.len(),
                new_checkpoint = last_seq,
                "projection synchronized"
            );
        }

        Ok(total_applied)
    }

    /// Synchronizes all projections until no more pending events remain in the Write DB.
    pub async fn catch_up(&self, batch_size: usize) -> Result<usize, ChronosError> {
        let mut total = 0;
        loop {
            let applied = self.sync_once(batch_size).await?;
            total += applied;
            if applied == 0 {
                return Ok(total);
            }
        }
    }

    /// Resets a specific projection (wiping its Read Model & checkpoint) and replays
    /// the entire Write DB stream from sequence `0`.
    pub async fn rebuild(
        &self,
        projection_name: &str,
        batch_size: usize,
    ) -> Result<usize, ChronosError> {
        let projection = self
            .projections
            .iter()
            .find(|p| p.name() == projection_name)
            .ok_or_else(|| {
                ChronosError::Store(format!("projection `{projection_name}` is not registered"))
            })?;

        info!(
            projection = projection_name,
            "rebuilding projection from sequence 0"
        );
        projection.reset().await?;
        self.checkpoints.set_checkpoint(projection_name, 0).await?;

        let mut total = 0;
        let mut cursor = 0;
        loop {
            let events = self.store.read_all_from(cursor, batch_size).await?;
            if events.is_empty() {
                break;
            }

            for envelope in &events {
                if envelope.is_compacted {
                    projection.handle_compacted_state(envelope).await?;
                } else {
                    projection.handle_event(envelope).await?;
                }
                cursor = envelope.global_sequence;
                total += 1;
            }
            self.checkpoints
                .set_checkpoint(projection_name, cursor)
                .await?;
        }

        Ok(total)
    }
}
