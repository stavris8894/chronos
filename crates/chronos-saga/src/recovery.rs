//! Background crash-recovery watchdog ([`SagaRecoveryWorker`]) for event-sourced
//! Chronos Sagas.
//!
//! If a pod crashes or restarts mid-Saga (leaving a Saga stuck in
//! [`crate::SagaStatus::Running`] or [`crate::SagaStatus::Compensating`]),
//! [`SagaRecoveryWorker`] scans the [`EventStore`] for non-terminal Saga streams
//! whose last journal event is older than [`SagaRecoveryConfig::stale_after`] and
//! resumes them automatically via [`SagaRunner::resume`].
//!
//! Because [`SagaRunner`] guards every journal transition with optimistic concurrency
//! (`ExpectedVersion::Exact`), concurrent recovery attempts across pods are safe; for
//! optimal efficiency in multi-pod deployments, wrap [`SagaRecoveryWorker::run`] inside
//! `PgLeaderElection::run_as_leader`.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use chronos_core::error::ChronosError;
use chronos_core::event::Metadata;
use chronos_core::store::EventStore;
use chronos_proto::v1::EventEnvelope;
use prost::Message;
use tokio::sync::{Mutex, watch};
use tokio::time::{MissedTickBehavior, interval};
use tracing::{debug, info, warn};

use crate::definition::SagaDefinition;
use crate::runner::{SagaOutcome, SagaRunner};

const TERMINAL_SAGA_EVENT_TYPES: [&str; 3] = [
    "chronos.saga.v1.SagaCompleted",
    "chronos.saga.v1.SagaCompensated",
    "chronos.saga.v1.SagaAborted",
];

/// Configuration for [`SagaRecoveryWorker`].
#[derive(Debug, Clone)]
pub struct SagaRecoveryConfig {
    /// How long a non-terminal Saga must sit idle since its last journal event
    /// before the worker considers it stale/orphaned and resumes it.
    /// Default: `30s`.
    pub stale_after: Duration,
    /// Interval between background recovery sweeps.
    /// Default: `10s`.
    pub scan_interval: Duration,
    /// Maximum number of events fetched per `EventStore::read_all_from` batch while
    /// advancing the worker's scan cursor.
    /// Default: `200`.
    pub batch_size: usize,
    /// Maximum number of stale Sagas resumed during a single sweep (prevents
    /// thundering-herd recovery bursts after a mass outage).
    /// Default: `25`.
    pub max_recoveries_per_sweep: usize,
}

impl Default for SagaRecoveryConfig {
    fn default() -> Self {
        Self {
            stale_after: Duration::from_secs(30),
            scan_interval: Duration::from_secs(10),
            batch_size: 200,
            max_recoveries_per_sweep: 25,
        }
    }
}

impl SagaRecoveryConfig {
    /// Sets how long an in-flight Saga must remain idle before recovery resumes it.
    #[must_use]
    pub const fn with_stale_after(mut self, stale_after: Duration) -> Self {
        self.stale_after = stale_after;
        self
    }

    /// Sets the interval between background recovery sweeps.
    #[must_use]
    pub const fn with_scan_interval(mut self, scan_interval: Duration) -> Self {
        self.scan_interval = scan_interval;
        self
    }

    /// Sets the event-store scan batch size.
    #[must_use]
    pub const fn with_batch_size(mut self, batch_size: usize) -> Self {
        self.batch_size = batch_size;
        self
    }

    /// Sets the maximum number of stale Sagas resumed in a single sweep.
    #[must_use]
    pub const fn with_max_recoveries_per_sweep(mut self, max: usize) -> Self {
        self.max_recoveries_per_sweep = max;
        self
    }
}

/// Summary of a single [`SagaRecoveryWorker::sweep_once`] pass.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct SagaRecoverySweep {
    /// Number of new events scanned from the [`EventStore`] during this sweep.
    pub events_scanned: usize,
    /// Number of stale Sagas successfully driven to a terminal outcome.
    pub recovered: usize,
    /// Number of stale Sagas skipped because another pod updated them concurrently.
    pub concurrency_conflicts: usize,
    /// Number of stale Sagas whose recovery attempt returned a transient error.
    pub errors: usize,
    /// Number of non-terminal Sagas still tracked in memory after the sweep.
    pub remaining_in_flight: usize,
}

#[derive(Debug, Clone)]
struct TrackedSaga {
    correlation_id: String,
    last_occurred_unix_ms: Option<i64>,
    last_seen: Instant,
}

#[derive(Debug, Default)]
struct TrackerState {
    cursor: u64,
    in_flight: HashMap<String, TrackedSaga>,
}

/// Background watchdog that discovers orphaned non-terminal Sagas in an [`EventStore`]
/// and resumes them cleanly via [`SagaRunner::resume`].
pub struct SagaRecoveryWorker<S, Ctx> {
    store: Arc<S>,
    runner: SagaRunner<S>,
    definition: Arc<SagaDefinition<Ctx>>,
    config: SagaRecoveryConfig,
    tracker: Mutex<TrackerState>,
}

impl<S, Ctx: Send + Sync> std::fmt::Debug for SagaRecoveryWorker<S, Ctx> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SagaRecoveryWorker")
            .field("definition", &self.definition)
            .field("config", &self.config)
            .finish_non_exhaustive()
    }
}

impl<S, Ctx> SagaRecoveryWorker<S, Ctx>
where
    S: EventStore + 'static,
    Ctx: Message + Default + Clone + Send + Sync + 'static,
{
    /// Creates a new [`SagaRecoveryWorker`] with [`SagaRecoveryConfig::default`].
    #[must_use]
    pub fn new(store: Arc<S>, definition: Arc<SagaDefinition<Ctx>>) -> Self {
        Self::with_config(store, definition, SagaRecoveryConfig::default())
    }

    /// Creates a new [`SagaRecoveryWorker`] with custom [`SagaRecoveryConfig`].
    #[must_use]
    pub fn with_config(
        store: Arc<S>,
        definition: Arc<SagaDefinition<Ctx>>,
        config: SagaRecoveryConfig,
    ) -> Self {
        let runner = SagaRunner::new(Arc::clone(&store));
        Self {
            store,
            runner,
            definition,
            config,
            tracker: Mutex::new(TrackerState::default()),
        }
    }

    /// Returns the active [`SagaRecoveryConfig`].
    #[must_use]
    pub const fn config(&self) -> &SagaRecoveryConfig {
        &self.config
    }

    /// Scans any new events in the [`EventStore`] and resumes up to
    /// [`SagaRecoveryConfig::max_recoveries_per_sweep`] stale non-terminal Sagas.
    pub async fn sweep_once(&self) -> Result<SagaRecoverySweep, ChronosError> {
        let target_aggregate = self.definition.aggregate_type();
        let mut sweep = SagaRecoverySweep::default();

        // 1. Catch up the scan cursor and update our in-flight tracker.
        let candidates: Vec<(String, String)> = {
            let mut state = self.tracker.lock().await;
            let batch_size = self.config.batch_size.max(1);
            loop {
                let events = self.store.read_all_from(state.cursor, batch_size).await?;
                if events.is_empty() {
                    break;
                }
                sweep.events_scanned += events.len();
                for env in &events {
                    state.cursor = env.global_sequence;
                    if env.aggregate_type == target_aggregate {
                        update_tracked_saga(&mut state.in_flight, env);
                    }
                }
                if events.len() < batch_size {
                    break;
                }
            }

            let now_unix_ms = current_unix_ms();
            let now_instant = Instant::now();
            let stale_ms = i64::try_from(self.config.stale_after.as_millis()).unwrap_or(i64::MAX);

            state
                .in_flight
                .iter()
                .filter(|(_, tracked)| {
                    is_stale(
                        tracked,
                        now_unix_ms,
                        now_instant,
                        stale_ms,
                        self.config.stale_after,
                    )
                })
                .take(self.config.max_recoveries_per_sweep)
                .map(|(saga_id, tracked)| (saga_id.clone(), tracked.correlation_id.clone()))
                .collect()
        };

        // 2. Resume each stale candidate without holding the tracker lock.
        for (saga_id, correlation_id) in candidates {
            let meta = if correlation_id.is_empty() {
                Metadata::with_correlation_id(format!("recovery-{saga_id}"))
            } else {
                Metadata::with_correlation_id(correlation_id)
            };

            info!(
                saga_type = self.definition.saga_type(),
                saga_id, "resuming stale saga from recovery worker"
            );

            match self.runner.resume(&self.definition, &saga_id, meta).await {
                Ok(outcome) => {
                    let outcome_label = match &outcome {
                        SagaOutcome::Completed { .. } => "completed",
                        SagaOutcome::Compensated { .. } => "compensated",
                        SagaOutcome::CompensationFailed { .. } => "compensation_failed",
                    };
                    info!(
                        saga_type = self.definition.saga_type(),
                        saga_id,
                        outcome = outcome_label,
                        "stale saga recovered"
                    );
                    self.tracker.lock().await.in_flight.remove(&saga_id);
                    sweep.recovered += 1;
                }
                Err(ChronosError::ConcurrencyConflict { .. }) => {
                    debug!(
                        saga_type = self.definition.saga_type(),
                        saga_id, "stale saga was updated concurrently by another pod; deferring"
                    );
                    if let Some(tracked) = self.tracker.lock().await.in_flight.get_mut(&saga_id) {
                        tracked.last_seen = Instant::now();
                        tracked.last_occurred_unix_ms = Some(current_unix_ms());
                    }
                    sweep.concurrency_conflicts += 1;
                }
                Err(err) => {
                    warn!(
                        saga_type = self.definition.saga_type(),
                        saga_id,
                        error = %err,
                        "failed to recover stale saga; will retry on next sweep"
                    );
                    sweep.errors += 1;
                }
            }
        }

        sweep.remaining_in_flight = self.tracker.lock().await.in_flight.len();
        Ok(sweep)
    }

    /// Runs periodic recovery sweeps until `shutdown` sends `true` (or its sender drops).
    pub async fn run(&self, mut shutdown: watch::Receiver<bool>) -> Result<(), ChronosError> {
        info!(
            saga_type = self.definition.saga_type(),
            stale_after_ms = self.config.stale_after.as_millis(),
            scan_interval_ms = self.config.scan_interval.as_millis(),
            "saga recovery worker started"
        );

        let mut ticker = interval(self.config.scan_interval);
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
                    match self.sweep_once().await {
                        Ok(sweep) if sweep.recovered > 0 || sweep.errors > 0 => {
                            info!(
                                saga_type = self.definition.saga_type(),
                                recovered = sweep.recovered,
                                conflicts = sweep.concurrency_conflicts,
                                errors = sweep.errors,
                                remaining = sweep.remaining_in_flight,
                                "saga recovery sweep completed"
                            );
                        }
                        Ok(_) => {}
                        Err(err) => {
                            warn!(
                                saga_type = self.definition.saga_type(),
                                error = %err,
                                "saga recovery sweep failed; will retry on next tick"
                            );
                        }
                    }
                }
            }
        }

        info!(
            saga_type = self.definition.saga_type(),
            "saga recovery worker stopped cleanly"
        );
        Ok(())
    }

    /// Spawns [`run`](Self::run) onto the Tokio runtime.
    #[must_use]
    pub fn spawn(
        self: Arc<Self>,
        shutdown: watch::Receiver<bool>,
    ) -> tokio::task::JoinHandle<Result<(), ChronosError>> {
        tokio::spawn(async move { self.run(shutdown).await })
    }
}

fn update_tracked_saga(in_flight: &mut HashMap<String, TrackedSaga>, env: &EventEnvelope) {
    if TERMINAL_SAGA_EVENT_TYPES.contains(&env.event_type.as_str()) {
        in_flight.remove(&env.aggregate_id);
        return;
    }

    let corr = env
        .metadata
        .as_ref()
        .map_or_default(|m| m.correlation_id.clone());
    let occurred_ms = env.occurred_at.as_ref().map(|ts| {
        ts.seconds
            .saturating_mul(1_000)
            .saturating_add(i64::from(ts.nanos / 1_000_000))
    });

    in_flight.insert(
        env.aggregate_id.clone(),
        TrackedSaga {
            correlation_id: corr,
            last_occurred_unix_ms: occurred_ms,
            last_seen: Instant::now(),
        },
    );
}

fn is_stale(
    tracked: &TrackedSaga,
    now_unix_ms: i64,
    now_instant: Instant,
    stale_ms: i64,
    stale_after: Duration,
) -> bool {
    if let Some(occurred_ms) = tracked.last_occurred_unix_ms {
        now_unix_ms.saturating_sub(occurred_ms) >= stale_ms
    } else {
        now_instant.saturating_duration_since(tracked.last_seen) >= stale_after
    }
}

fn current_unix_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| i64::try_from(d.as_millis()).unwrap_or(i64::MAX))
}
