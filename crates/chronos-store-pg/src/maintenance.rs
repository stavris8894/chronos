//! Background retention & table-pruning worker ([`PgMaintenanceWorker`]) for
//! PostgreSQL-backed Chronos services.
//!
//! Periodically prunes old rows from:
//! - `chronos_outbox` (published rows only — unpublished rows are never deleted)
//! - `chronos_idempotency` (write-side deduplication records)
//! - `chronos_inbox` (consumer-side deduplication records, when a [`PgInboxStore`] is attached)
//!
//! By default, [`PgMaintenanceWorker`] uses [`PgLeaderElection`] so `N` identical
//! pods can all start the worker while only the single active leader executes
//! pruning passes, with automatic failover.

use std::sync::Arc;
use std::time::Duration;

use chronos_core::error::ChronosError;
use tokio::sync::watch;
use tokio::time::{MissedTickBehavior, interval};
use tracing::{info, warn};

use crate::event_store::PgEventStore;
use crate::inbox_store::PgInboxStore;
use crate::leader::PgLeaderElection;

/// Default retention window (7 days) for published outbox, idempotency, and inbox rows.
pub const DEFAULT_RETENTION: Duration = Duration::from_hours(168);

/// Default PostgreSQL advisory-lock name for [`PgMaintenanceWorker`].
pub const DEFAULT_MAINTENANCE_LOCK: &str = "chronos-pg-maintenance";

/// Configuration for [`PgMaintenanceWorker`].
#[derive(Debug, Clone)]
pub struct PgMaintenanceConfig {
    /// How often the worker runs a pruning pass.
    /// Default: `1 hour`.
    pub interval: Duration,
    /// Retention window for published rows in `chronos_outbox`.
    /// Set to `None` to disable outbox pruning.
    /// Default: `Some(7 days)`.
    pub outbox_retention: Option<Duration>,
    /// Retention window for rows in `chronos_idempotency`.
    /// Set to `None` to disable idempotency pruning.
    /// Default: `Some(7 days)`.
    pub idempotency_retention: Option<Duration>,
    /// Retention window for processed rows in `chronos_inbox` (only runs when a
    /// [`PgInboxStore`] is attached via [`PgMaintenanceWorker::with_inbox_store`]).
    /// Set to `None` to disable inbox pruning.
    /// Default: `Some(7 days)`.
    pub inbox_retention: Option<Duration>,
    /// Optional PostgreSQL advisory-lock name enabling single-leader execution
    /// across multiple pods via [`PgLeaderElection`].
    /// Default: `Some("chronos-pg-maintenance")`.
    pub leader_lock_name: Option<String>,
}

impl Default for PgMaintenanceConfig {
    fn default() -> Self {
        Self {
            interval: Duration::from_hours(1),
            outbox_retention: Some(DEFAULT_RETENTION),
            idempotency_retention: Some(DEFAULT_RETENTION),
            inbox_retention: Some(DEFAULT_RETENTION),
            leader_lock_name: Some(DEFAULT_MAINTENANCE_LOCK.to_owned()),
        }
    }
}

impl PgMaintenanceConfig {
    /// Sets how frequently pruning passes execute.
    #[must_use]
    pub const fn with_interval(mut self, interval: Duration) -> Self {
        self.interval = interval;
        self
    }

    /// Sets (or disables with `None`) the retention window for published outbox rows.
    #[must_use]
    pub const fn with_outbox_retention(mut self, retention: Option<Duration>) -> Self {
        self.outbox_retention = retention;
        self
    }

    /// Sets (or disables with `None`) the retention window for write-side idempotency records.
    #[must_use]
    pub const fn with_idempotency_retention(mut self, retention: Option<Duration>) -> Self {
        self.idempotency_retention = retention;
        self
    }

    /// Sets (or disables with `None`) the retention window for consumer inbox records.
    #[must_use]
    pub const fn with_inbox_retention(mut self, retention: Option<Duration>) -> Self {
        self.inbox_retention = retention;
        self
    }

    /// Sets a custom PostgreSQL advisory-lock name for single-leader maintenance.
    #[must_use]
    pub fn with_leader_election(mut self, lock_name: impl Into<String>) -> Self {
        self.leader_lock_name = Some(lock_name.into());
        self
    }

    /// Disables leader election (useful in single-instance dev/test setups).
    #[must_use]
    pub fn without_leader_election(mut self) -> Self {
        self.leader_lock_name = None;
        self
    }
}

/// Counts of rows deleted during a single [`PgMaintenanceWorker::run_once`] pass.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct PgMaintenanceReport {
    /// Number of published rows deleted from `chronos_outbox`.
    pub outbox_pruned: u64,
    /// Number of rows deleted from `chronos_idempotency`.
    pub idempotency_pruned: u64,
    /// Number of rows deleted from `chronos_inbox`.
    pub inbox_pruned: u64,
}

impl PgMaintenanceReport {
    /// Returns the sum of all rows pruned across all tables.
    #[must_use]
    pub const fn total_pruned(&self) -> u64 {
        self.outbox_pruned + self.idempotency_pruned + self.inbox_pruned
    }
}

/// Background worker that periodically prunes old rows from Chronos PostgreSQL
/// operational tables (`chronos_outbox`, `chronos_idempotency`, `chronos_inbox`).
#[derive(Debug, Clone)]
pub struct PgMaintenanceWorker {
    event_store: Arc<PgEventStore>,
    inbox_store: Option<Arc<PgInboxStore>>,
    config: PgMaintenanceConfig,
}

impl PgMaintenanceWorker {
    /// Creates a new [`PgMaintenanceWorker`] with [`PgMaintenanceConfig::default`].
    #[must_use]
    pub fn new(event_store: Arc<PgEventStore>) -> Self {
        Self::with_config(event_store, PgMaintenanceConfig::default())
    }

    /// Creates a new [`PgMaintenanceWorker`] with custom [`PgMaintenanceConfig`].
    #[must_use]
    pub fn with_config(event_store: Arc<PgEventStore>, config: PgMaintenanceConfig) -> Self {
        Self {
            event_store,
            inbox_store: None,
            config,
        }
    }

    /// Attaches a [`PgInboxStore`] so `chronos_inbox` is pruned alongside the Write DB tables.
    #[must_use]
    pub fn with_inbox_store(mut self, inbox_store: Arc<PgInboxStore>) -> Self {
        self.inbox_store = Some(inbox_store);
        self
    }

    /// Returns the configured [`PgMaintenanceConfig`].
    #[must_use]
    pub const fn config(&self) -> &PgMaintenanceConfig {
        &self.config
    }

    /// Executes a single pruning pass across all enabled tables and returns the
    /// deleted row counts.
    pub async fn run_once(&self) -> Result<PgMaintenanceReport, ChronosError> {
        let mut report = PgMaintenanceReport::default();

        if let Some(retention) = self.config.outbox_retention {
            report.outbox_pruned = self.event_store.prune_published_outbox(retention).await?;
        }
        if let Some(retention) = self.config.idempotency_retention {
            report.idempotency_pruned = self
                .event_store
                .prune_idempotency_records(retention)
                .await?;
        }
        if let (Some(inbox), Some(retention)) = (&self.inbox_store, self.config.inbox_retention) {
            report.inbox_pruned = inbox.prune_processed(retention).await?;
        }

        Ok(report)
    }

    /// Runs periodic maintenance passes until `shutdown` sends `true` (or its sender drops).
    ///
    /// When [`PgMaintenanceConfig::leader_lock_name`] is set, only the active leader pod
    /// runs pruning passes while standby replicas wait with automatic failover.
    pub async fn run(&self, shutdown: watch::Receiver<bool>) -> Result<(), ChronosError> {
        if let Some(lock_name) = &self.config.leader_lock_name {
            let election = PgLeaderElection::new(self.event_store.pool().clone(), lock_name);
            return election
                .run_as_leader(shutdown, |rx| self.run_loop(rx))
                .await;
        }
        self.run_loop(shutdown).await
    }

    /// Spawns [`run`](Self::run) onto the Tokio runtime.
    #[must_use]
    pub fn spawn(
        self: Arc<Self>,
        shutdown: watch::Receiver<bool>,
    ) -> tokio::task::JoinHandle<Result<(), ChronosError>> {
        tokio::spawn(async move { self.run(shutdown).await })
    }

    async fn run_loop(&self, mut shutdown: watch::Receiver<bool>) -> Result<(), ChronosError> {
        info!(
            interval_secs = self.config.interval.as_secs(),
            leader_lock = ?self.config.leader_lock_name,
            "PostgreSQL maintenance worker started"
        );

        let mut ticker = interval(self.config.interval);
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
                    match self.run_once().await {
                        Ok(report) if report.total_pruned() > 0 => {
                            info!(
                                outbox_pruned = report.outbox_pruned,
                                idempotency_pruned = report.idempotency_pruned,
                                inbox_pruned = report.inbox_pruned,
                                "PostgreSQL maintenance pass pruned expired rows"
                            );
                        }
                        Ok(_) => {}
                        Err(err) => {
                            warn!(
                                error = %err,
                                "PostgreSQL maintenance pass failed; will retry on next tick"
                            );
                        }
                    }
                }
            }
        }

        info!("PostgreSQL maintenance worker stopped cleanly");
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn default_maintenance_config_uses_7_day_retention_and_leader_lock() {
        let cfg = PgMaintenanceConfig::default();
        assert_eq!(cfg.interval, Duration::from_hours(1));
        assert_eq!(cfg.outbox_retention, Some(DEFAULT_RETENTION));
        assert_eq!(cfg.idempotency_retention, Some(DEFAULT_RETENTION));
        assert_eq!(cfg.inbox_retention, Some(DEFAULT_RETENTION));
        assert_eq!(
            cfg.leader_lock_name.as_deref(),
            Some(DEFAULT_MAINTENANCE_LOCK)
        );

        let custom = cfg
            .with_interval(Duration::from_secs(60))
            .with_outbox_retention(None)
            .without_leader_election();
        assert_eq!(custom.interval, Duration::from_secs(60));
        assert_eq!(custom.outbox_retention, None);
        assert_eq!(custom.leader_lock_name, None);
    }

    #[test]
    fn maintenance_report_totals_all_tables() {
        let report = PgMaintenanceReport {
            outbox_pruned: 10,
            idempotency_pruned: 5,
            inbox_pruned: 3,
        };
        assert_eq!(report.total_pruned(), 18);
    }
}
