//! Automatic Read-Model Projections, Checkpoint tracking, Lag reporting, and
//! multi-projection coordination via [`ProjectionManager`].
//!
//! Projections work identically in **both** Read Model modes:
//! - **Dedicated Read DB mode**: Your [`Projection`] writes materialized views into
//!   a second database (e.g., PostgreSQL / MongoDB / Redis) and stores checkpoints there.
//! - **Zero-Extra-DB mode**: Your [`Projection`] writes into [`crate::memory::InMemoryReadStore`]
//!   and warms up automatically on startup by replaying from the Write DB.

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use chronos_proto::v1::EventEnvelope;
use tokio::sync::watch;
use tokio::time::{MissedTickBehavior, interval, sleep};
use tracing::{debug, info, warn};

use crate::error::ChronosError;
use crate::store::EventStore;
use crate::upcast::UpcasterChain;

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

/// Snapshot of a single projection's progress relative to the Write DB head.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProjectionLag {
    /// Registered projection name.
    pub projection_name: String,
    /// Last `global_sequence` committed by this projection.
    pub checkpoint: u64,
    /// Highest `global_sequence` currently present in the [`EventStore`].
    pub head_sequence: u64,
    /// Number of sequence positions behind head (`head_sequence.saturating_sub(checkpoint)`).
    pub lag: u64,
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
    upcasters: Option<Arc<UpcasterChain>>,
}

impl<S, C> std::fmt::Debug for ProjectionRunner<S, C> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let names: Vec<&str> = self.projections.iter().map(|p| p.name()).collect();
        f.debug_struct("ProjectionRunner")
            .field("projections", &names)
            .field("has_upcasters", &self.upcasters.is_some())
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
            upcasters: None,
        }
    }

    /// Attaches an [`UpcasterChain`] so historical events are upgraded in memory
    /// before being dispatched to any registered [`Projection`].
    #[must_use]
    pub fn with_upcasters(mut self, upcasters: Arc<UpcasterChain>) -> Self {
        self.upcasters = Some(upcasters);
        self
    }

    /// Returns `true` if the underlying [`CheckpointStore`] is shared across pods
    /// (Dedicated Read DB #2) or `false` if it is process-local (Zero-Extra-DB mode).
    #[must_use]
    pub fn checkpoints_are_shared(&self) -> bool {
        self.checkpoints.is_shared()
    }

    /// Returns the names of all registered projections in registration order.
    #[must_use]
    pub fn projection_names(&self) -> Vec<&'static str> {
        self.projections.iter().map(|p| p.name()).collect()
    }

    /// Registers a projection to be managed by this runner.
    ///
    /// Returns [`ChronosError::Configuration`] if another projection with the same
    /// [`Projection::name`] is already registered.
    pub async fn register(&mut self, projection: Arc<dyn Projection>) -> Result<(), ChronosError> {
        let name = projection.name();
        if self.projections.iter().any(|p| p.name() == name) {
            return Err(ChronosError::Configuration(format!(
                "projection `{name}` is already registered"
            )));
        }
        self.checkpoints.register_projection(name).await?;
        self.projections.push(projection);
        Ok(())
    }

    /// Pulls and applies up to `batch_size` new internal events for every registered
    /// projection, returning the total number of events applied across all projections.
    pub async fn sync_once(&self, batch_size: usize) -> Result<usize, ChronosError> {
        let mut total_applied = 0;

        for projection in &self.projections {
            total_applied += self
                .sync_single_projection(projection.as_ref(), batch_size)
                .await?;
        }

        Ok(total_applied)
    }

    /// Pulls and applies up to `batch_size` new internal events for a single named
    /// projection without advancing other registered projections.
    pub async fn sync_projection(
        &self,
        projection_name: &str,
        batch_size: usize,
    ) -> Result<usize, ChronosError> {
        let projection = self.find_projection(projection_name)?;
        self.sync_single_projection(projection.as_ref(), batch_size)
            .await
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
        let projection = self.find_projection(projection_name)?;
        self.rebuild_single_projection(projection.as_ref(), batch_size)
            .await
    }

    /// Resets and replays **all** registered projections from sequence `0`, returning
    /// the total number of events replayed across all projections.
    pub async fn rebuild_all(&self, batch_size: usize) -> Result<usize, ChronosError> {
        let mut total = 0;
        for projection in &self.projections {
            total += self
                .rebuild_single_projection(projection.as_ref(), batch_size)
                .await?;
        }
        Ok(total)
    }

    /// Computes the current [`ProjectionLag`] for every registered projection relative
    /// to [`EventStore::head_global_sequence`].
    pub async fn lag_report(&self) -> Result<Vec<ProjectionLag>, ChronosError> {
        let head_sequence = self.store.head_global_sequence().await?;
        let mut report = Vec::with_capacity(self.projections.len());
        for projection in &self.projections {
            let name = projection.name();
            let checkpoint = self.checkpoints.get_checkpoint(name).await?;
            report.push(ProjectionLag {
                projection_name: name.to_owned(),
                checkpoint,
                head_sequence,
                lag: head_sequence.saturating_sub(checkpoint),
            });
        }
        Ok(report)
    }

    fn find_projection(&self, projection_name: &str) -> Result<&Arc<dyn Projection>, ChronosError> {
        self.projections
            .iter()
            .find(|p| p.name() == projection_name)
            .ok_or_else(|| {
                ChronosError::Store(format!("projection `{projection_name}` is not registered"))
            })
    }

    fn upcast_events(
        &self,
        events: Vec<EventEnvelope>,
    ) -> Result<Vec<EventEnvelope>, ChronosError> {
        match &self.upcasters {
            Some(chain) => chain.upcast_all(events),
            None => Ok(events),
        }
    }

    async fn sync_single_projection(
        &self,
        projection: &dyn Projection,
        batch_size: usize,
    ) -> Result<usize, ChronosError> {
        let name = projection.name();
        let checkpoint = self.checkpoints.get_checkpoint(name).await?;
        let raw_events = self.store.read_all_from(checkpoint, batch_size).await?;

        if raw_events.is_empty() {
            return Ok(0);
        }

        let events = self.upcast_events(raw_events)?;
        let mut last_seq = checkpoint;
        for envelope in &events {
            if envelope.is_compacted {
                projection.handle_compacted_state(envelope).await?;
            } else {
                projection.handle_event(envelope).await?;
            }
            last_seq = envelope.global_sequence;
        }

        self.checkpoints.set_checkpoint(name, last_seq).await?;
        debug!(
            projection = name,
            events_applied = events.len(),
            new_checkpoint = last_seq,
            "projection synchronized"
        );
        Ok(events.len())
    }

    async fn rebuild_single_projection(
        &self,
        projection: &dyn Projection,
        batch_size: usize,
    ) -> Result<usize, ChronosError> {
        let name = projection.name();
        info!(projection = name, "rebuilding projection from sequence 0");
        projection.reset().await?;
        self.checkpoints.set_checkpoint(name, 0).await?;

        let mut total = 0;
        let mut cursor = 0;
        loop {
            let raw_events = self.store.read_all_from(cursor, batch_size).await?;
            if raw_events.is_empty() {
                break;
            }

            let events = self.upcast_events(raw_events)?;
            for envelope in &events {
                if envelope.is_compacted {
                    projection.handle_compacted_state(envelope).await?;
                } else {
                    projection.handle_event(envelope).await?;
                }
                cursor = envelope.global_sequence;
                total += 1;
            }
            self.checkpoints.set_checkpoint(name, cursor).await?;
        }

        info!(
            projection = name,
            events_replayed = total,
            final_checkpoint = cursor,
            "projection rebuild completed"
        );
        Ok(total)
    }
}

/// Configuration for [`ProjectionManager`].
#[derive(Debug, Clone)]
pub struct ProjectionManagerConfig {
    /// Maximum number of events fetched per batch during `sync_once`, `catch_up`, and `rebuild`.
    /// Default: `100`.
    pub batch_size: usize,
    /// Polling interval used by [`ProjectionManager::run`] / [`ProjectionManager::spawn`].
    /// Default: `200ms`.
    pub poll_interval: Duration,
    /// Backoff delay after a transient sync error before retrying.
    /// Default: `500ms`.
    pub error_backoff: Duration,
}

impl Default for ProjectionManagerConfig {
    fn default() -> Self {
        Self {
            batch_size: 100,
            poll_interval: Duration::from_millis(200),
            error_backoff: Duration::from_millis(500),
        }
    }
}

impl ProjectionManagerConfig {
    /// Sets the maximum number of events fetched per batch.
    #[must_use]
    pub const fn with_batch_size(mut self, batch_size: usize) -> Self {
        self.batch_size = batch_size;
        self
    }

    /// Sets the polling interval for background synchronization.
    #[must_use]
    pub const fn with_poll_interval(mut self, poll_interval: Duration) -> Self {
        self.poll_interval = poll_interval;
        self
    }

    /// Sets the backoff delay after transient sync errors.
    #[must_use]
    pub const fn with_error_backoff(mut self, error_backoff: Duration) -> Self {
        self.error_backoff = error_backoff;
        self
    }
}

/// High-level coordinator for running multiple independent [`Projection`]s against
/// a shared [`EventStore`] and [`CheckpointStore`], with built-in background polling,
/// graceful shutdown, one-call [`rebuild`](Self::rebuild), and [`lag_report`](Self::lag_report).
///
/// Works with **any** [`EventStore`] and [`CheckpointStore`] (in-memory, PostgreSQL, or
/// custom). For PostgreSQL `LISTEN/NOTIFY` push wakeups and advisory-lock leader election,
/// you can also pass `manager.runner()` into `PgProjectionWorker`.
#[derive(Debug)]
pub struct ProjectionManager<S, C> {
    runner: ProjectionRunner<S, C>,
    config: ProjectionManagerConfig,
}

impl<S, C> ProjectionManager<S, C>
where
    S: EventStore + 'static,
    C: CheckpointStore + 'static,
{
    /// Creates a new [`ProjectionManager`] with [`ProjectionManagerConfig::default`].
    #[must_use]
    pub fn new(store: Arc<S>, checkpoints: Arc<C>) -> Self {
        Self::with_config(store, checkpoints, ProjectionManagerConfig::default())
    }

    /// Creates a new [`ProjectionManager`] with custom [`ProjectionManagerConfig`].
    #[must_use]
    pub fn with_config(
        store: Arc<S>,
        checkpoints: Arc<C>,
        config: ProjectionManagerConfig,
    ) -> Self {
        Self {
            runner: ProjectionRunner::new(store, checkpoints),
            config,
        }
    }

    /// Attaches an [`UpcasterChain`] to upgrade historical events before dispatch.
    #[must_use]
    pub fn with_upcasters(mut self, upcasters: Arc<UpcasterChain>) -> Self {
        self.runner = self.runner.with_upcasters(upcasters);
        self
    }

    /// Returns the configured [`ProjectionManagerConfig`].
    #[must_use]
    pub const fn config(&self) -> &ProjectionManagerConfig {
        &self.config
    }

    /// Returns a reference to the underlying [`ProjectionRunner`].
    #[must_use]
    pub const fn runner(&self) -> &ProjectionRunner<S, C> {
        &self.runner
    }

    /// Registers a [`Projection`] with this manager.
    pub async fn register(&mut self, projection: Arc<dyn Projection>) -> Result<(), ChronosError> {
        self.runner.register(projection).await
    }

    /// Returns all registered projection names.
    #[must_use]
    pub fn projection_names(&self) -> Vec<&'static str> {
        self.runner.projection_names()
    }

    /// Applies one batch of new events to every registered projection.
    pub async fn sync_once(&self) -> Result<usize, ChronosError> {
        self.runner.sync_once(self.config.batch_size).await
    }

    /// Applies one batch of new events to a single named projection.
    pub async fn sync_projection(&self, projection_name: &str) -> Result<usize, ChronosError> {
        self.runner
            .sync_projection(projection_name, self.config.batch_size)
            .await
    }

    /// Catches up all registered projections to the current head of the [`EventStore`].
    pub async fn catch_up(&self) -> Result<usize, ChronosError> {
        self.runner.catch_up(self.config.batch_size).await
    }

    /// Resets a specific projection (dropping its read model + checkpoint) and replays
    /// the entire event log from sequence `0`.
    pub async fn rebuild(&self, projection_name: &str) -> Result<usize, ChronosError> {
        self.runner
            .rebuild(projection_name, self.config.batch_size)
            .await
    }

    /// Resets and replays all registered projections from sequence `0`.
    pub async fn rebuild_all(&self) -> Result<usize, ChronosError> {
        self.runner.rebuild_all(self.config.batch_size).await
    }

    /// Computes per-projection lag against the current head of the [`EventStore`].
    pub async fn lag_report(&self) -> Result<Vec<ProjectionLag>, ChronosError> {
        self.runner.lag_report().await
    }

    /// Runs the background polling loop until `shutdown` sends `true` (or its sender drops).
    pub async fn run(&self, mut shutdown: watch::Receiver<bool>) {
        info!(
            projections = ?self.runner.projection_names(),
            poll_interval_ms = self.config.poll_interval.as_millis(),
            batch_size = self.config.batch_size,
            "projection manager started"
        );

        let mut ticker = interval(self.config.poll_interval);
        ticker.set_missed_tick_behavior(MissedTickBehavior::Delay);

        loop {
            if *shutdown.borrow() {
                break;
            }

            tokio::select! {
                changed = shutdown.changed() => {
                    if changed.is_err() || *shutdown.borrow() {
                        break;
                    }
                }
                _ = ticker.tick() => {
                    match self.catch_up().await {
                        Ok(0) => {}
                        Ok(applied) => {
                            debug!(applied, "projection manager synchronized events");
                        }
                        Err(err) => {
                            warn!(error = %err, "projection manager catch_up failed; backing off");
                            tokio::select! {
                                _ = shutdown.changed() => {
                                    if *shutdown.borrow() {
                                        break;
                                    }
                                }
                                () = sleep(self.config.error_backoff) => {}
                            }
                        }
                    }
                }
            }
        }

        info!(
            projections = ?self.runner.projection_names(),
            "projection manager stopped cleanly"
        );
    }

    /// Spawns [`run`](Self::run) onto the Tokio runtime and returns its [`tokio::task::JoinHandle`].
    #[must_use]
    pub fn spawn(self: Arc<Self>, shutdown: watch::Receiver<bool>) -> tokio::task::JoinHandle<()> {
        tokio::spawn(async move {
            self.run(shutdown).await;
        })
    }
}
