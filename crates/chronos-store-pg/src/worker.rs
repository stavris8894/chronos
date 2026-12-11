//! Background projection worker combining PostgreSQL `LISTEN/NOTIFY` with a
//! polling fallback for near-real-time, resilient CQRS read-model synchronization.

use std::sync::Arc;
use std::time::Duration;

use chronos_core::error::ChronosError;
use chronos_core::projection::{CheckpointStore, ProjectionRunner};
use sqlx::PgPool;
use sqlx::postgres::PgListener;
use tokio::sync::watch;
use tokio::time::{MissedTickBehavior, interval, sleep};
use tracing::{debug, info, warn};

use crate::convert::map_sqlx_err;
use crate::event_store::{DEFAULT_NOTIFY_CHANNEL, PgEventStore};
use crate::leader::PgLeaderElection;

/// Configuration for [`PgProjectionWorker`].
#[derive(Debug, Clone)]
pub struct PgProjectionWorkerConfig {
    /// PostgreSQL `NOTIFY` channel to `LISTEN` on (should match
    /// [`crate::PgEventStoreConfig::notify_channel`]).
    pub notify_channel: String,
    /// Maximum number of events fetched per `ProjectionRunner::catch_up` batch.
    pub batch_size: usize,
    /// Fallback polling interval in case a `NOTIFY` is missed during a reconnect.
    pub poll_interval: Duration,
    /// Backoff delay after transient listener or projection errors.
    pub error_backoff: Duration,
    /// Optional PostgreSQL advisory lock name enabling single-leader execution
    /// across multiple identical pods via [`PgLeaderElection`].
    ///
    /// Recommended when projecting into a shared **Dedicated Read DB #2**; leave
    /// `None` for per-pod **Zero-Extra-DB** (`InMemoryReadStore`) caches so every
    /// pod keeps its own in-memory read model warm.
    pub leader_lock_name: Option<String>,
}

impl Default for PgProjectionWorkerConfig {
    fn default() -> Self {
        Self {
            notify_channel: DEFAULT_NOTIFY_CHANNEL.to_owned(),
            batch_size: 100,
            poll_interval: Duration::from_secs(2),
            error_backoff: Duration::from_millis(500),
            leader_lock_name: None,
        }
    }
}

impl PgProjectionWorkerConfig {
    /// Enables PostgreSQL advisory-lock leader election so only one pod projects
    /// into a shared Read DB at a time, with automatic failover if the leader stops.
    #[must_use]
    pub fn with_leader_election(mut self, lock_name: impl Into<String>) -> Self {
        self.leader_lock_name = Some(lock_name.into());
        self
    }
}

/// Continuously synchronizes registered projections whenever the Write DB commits
/// new events (`LISTEN/NOTIFY`), with an automatic fallback poll timer for durability.
///
/// Works seamlessly in both Read Model modes:
/// - **Dedicated Read DB #2**: `C = PgCheckpointStore` pointing at Read DB #2.
/// - **Zero-Extra-DB (In-Memory)**: `C = InMemoryCheckpointStore`.
pub struct PgProjectionWorker<C> {
    write_pool: PgPool,
    runner: Arc<ProjectionRunner<PgEventStore, C>>,
    config: PgProjectionWorkerConfig,
}

impl<C> std::fmt::Debug for PgProjectionWorker<C> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PgProjectionWorker")
            .field("config", &self.config)
            .field("runner", &self.runner)
            .finish_non_exhaustive()
    }
}

impl<C> PgProjectionWorker<C>
where
    C: CheckpointStore + 'static,
{
    /// Creates a new [`PgProjectionWorker`] with default configuration.
    #[must_use]
    pub fn new(write_pool: PgPool, runner: Arc<ProjectionRunner<PgEventStore, C>>) -> Self {
        Self::with_config(write_pool, runner, PgProjectionWorkerConfig::default())
    }

    /// Creates a new [`PgProjectionWorker`] with custom configuration.
    #[must_use]
    pub fn with_config(
        write_pool: PgPool,
        runner: Arc<ProjectionRunner<PgEventStore, C>>,
        config: PgProjectionWorkerConfig,
    ) -> Self {
        Self {
            write_pool,
            runner,
            config,
        }
    }

    /// Runs the `LISTEN/NOTIFY` + polling fallback loop until `shutdown` sends `true`
    /// (or the sender is dropped).
    ///
    /// If [`PgProjectionWorkerConfig::leader_lock_name`] is set, only the pod
    /// holding the PostgreSQL advisory lock runs the projection loop while other
    /// replicas remain in standby with automatic failover.
    ///
    /// Returns [`ChronosError::Configuration`] immediately if leader election
    /// is enabled with a process-local [`CheckpointStore`] (such as
    /// `InMemoryCheckpointStore` in Zero-Extra-DB mode), because standby pods
    /// would never populate their local `InMemoryReadStore`.
    pub async fn run(&self, shutdown: watch::Receiver<bool>) -> Result<(), ChronosError> {
        if self.config.leader_lock_name.is_some() && !self.runner.checkpoints_are_shared() {
            return Err(ChronosError::Configuration(
                "PgLeaderElection cannot be enabled on PgProjectionWorker with a local/in-memory \
                 CheckpointStore (Zero-Extra-DB mode): standby pods would never populate their \
                 local InMemoryReadStore. Remove `with_leader_election(...)` for Zero-Extra-DB \
                 mode, or use a shared `PgCheckpointStore` (Dedicated Read DB #2)."
                    .to_owned(),
            ));
        }

        if let Some(lock_name) = &self.config.leader_lock_name {
            let election = PgLeaderElection::new(self.write_pool.clone(), lock_name);
            return election
                .run_as_leader(shutdown, |rx| self.run_loop(rx))
                .await;
        }
        self.run_loop(shutdown).await
    }

    async fn run_loop(&self, mut shutdown: watch::Receiver<bool>) -> Result<(), ChronosError> {
        let mut listener = PgListener::connect_with(&self.write_pool)
            .await
            .map_err(map_sqlx_err("connect PgListener"))?;

        listener
            .listen(&self.config.notify_channel)
            .await
            .map_err(map_sqlx_err("LISTEN on notify channel"))?;

        info!(
            channel = self.config.notify_channel,
            poll_interval_ms = self.config.poll_interval.as_millis(),
            "PostgreSQL projection worker started"
        );

        // Catch up any backlog written before LISTEN became active.
        self.catch_up_and_log().await;

        let mut poll_ticker = interval(self.config.poll_interval);
        poll_ticker.set_missed_tick_behavior(MissedTickBehavior::Delay);
        // Consume the immediate first tick since we just caught up above.
        poll_ticker.tick().await;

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
                notify_res = listener.recv() => {
                    match notify_res {
                        Ok(notification) => {
                            debug!(
                                channel = notification.channel(),
                                payload = notification.payload(),
                                "received pg_notify; catching up projections"
                            );
                            self.catch_up_and_log().await;
                        }
                        Err(err) => {
                            warn!(
                                error = %err,
                                "PgListener recv error; backing off before re-syncing"
                            );
                            tokio::select! {
                                _ = shutdown.changed() => {
                                    if *shutdown.borrow() {
                                        break;
                                    }
                                }
                                () = sleep(self.config.error_backoff) => {}
                            }
                            self.catch_up_and_log().await;
                        }
                    }
                }
                _ = poll_ticker.tick() => {
                    self.catch_up_and_log().await;
                }
            }
        }

        info!(
            channel = self.config.notify_channel,
            "PostgreSQL projection worker stopped cleanly"
        );
        Ok(())
    }

    async fn catch_up_and_log(&self) {
        match self.runner.catch_up(self.config.batch_size).await {
            Ok(0) => {}
            Ok(applied) => {
                debug!(applied, "projection worker applied new events");
            }
            Err(err) => {
                warn!(error = %err, "projection catch_up failed; will retry on next tick/notify");
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use chronos_core::memory::InMemoryCheckpointStore;
    use sqlx::postgres::PgPoolOptions;

    use super::*;

    #[tokio::test]
    async fn rejects_leader_election_with_in_memory_checkpoint_store() {
        let pool = PgPoolOptions::new()
            .connect_lazy("postgres://chronos:chronos@localhost:5432/chronos_write")
            .expect("lazy pool");
        let store = Arc::new(PgEventStore::new(pool.clone()));
        let checkpoints = Arc::new(InMemoryCheckpointStore::new());
        let runner = Arc::new(ProjectionRunner::new(store, checkpoints));

        let worker = PgProjectionWorker::with_config(
            pool,
            runner,
            PgProjectionWorkerConfig::default().with_leader_election("invalid-zero-extra-db"),
        );

        let (_tx, rx) = watch::channel(false);
        let err = worker
            .run(rx)
            .await
            .expect_err("leader election must fail fast in Zero-Extra-DB mode");
        assert!(matches!(err, ChronosError::Configuration(_)));
    }
}
