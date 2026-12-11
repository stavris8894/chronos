//! Multi-pod leader election backed by PostgreSQL session advisory locks
//! (`pg_try_advisory_lock`).
//!
//! Enables running **identical pods** (e.g., `replicas: N` in Kubernetes) where
//! singleton background workers such as [`chronos_core::broker::OutboxRelay`] or
//! [`crate::PgProjectionWorker`] execute on exactly **one** leader pod at a time:
//! - Standby pods hold no lock and poll periodically without doing redundant work.
//! - If the leader pod crashes or its database connection drops, PostgreSQL
//!   automatically releases the session advisory lock and a standby pod takes over.

use std::future::Future;
use std::time::Duration;

use chronos_core::error::ChronosError;
use sqlx::pool::PoolConnection;
use sqlx::{PgPool, Postgres};
use tokio::sync::watch;
use tokio::time::sleep;
use tracing::{debug, info, warn};

use crate::convert::map_sqlx_err;

/// Configuration for [`PgLeaderElection`].
#[derive(Debug, Clone)]
pub struct PgLeaderElectionConfig {
    /// How often standby pods attempt to acquire the advisory lock.
    pub retry_interval: Duration,
    /// How often the active leader verifies that its advisory-lock session
    /// connection is still healthy (`SELECT 1`).
    pub heartbeat_interval: Duration,
}

impl Default for PgLeaderElectionConfig {
    fn default() -> Self {
        Self {
            retry_interval: Duration::from_secs(2),
            heartbeat_interval: Duration::from_secs(5),
        }
    }
}

/// Active PostgreSQL session advisory lock lease held by the current leader pod.
///
/// The lock remains held for as long as the underlying PostgreSQL session
/// connection stays open. Dropping the lease closes/returns the connection, or
/// call [`Self::release`] for explicit immediate unlock before returning the
/// connection to the pool.
pub struct PgLeaderLease {
    conn: PoolConnection<Postgres>,
    lock_key: i64,
    lock_name: String,
}

impl std::fmt::Debug for PgLeaderLease {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PgLeaderLease")
            .field("lock_name", &self.lock_name)
            .field("lock_key", &self.lock_key)
            .finish_non_exhaustive()
    }
}

impl PgLeaderLease {
    /// Returns the human-readable lock name.
    #[must_use]
    pub fn lock_name(&self) -> &str {
        &self.lock_name
    }

    /// Returns the deterministic 64-bit PostgreSQL advisory lock key.
    #[must_use]
    pub const fn lock_key(&self) -> i64 {
        self.lock_key
    }

    /// Checks whether the underlying PostgreSQL session holding the advisory
    /// lock is still alive.
    pub async fn is_alive(&mut self) -> bool {
        sqlx::query_scalar::<_, i32>("SELECT 1")
            .fetch_one(&mut *self.conn)
            .await
            .is_ok()
    }

    /// Explicitly unlocks the PostgreSQL advisory lock (`pg_advisory_unlock`) so
    /// another pod can take over immediately, and returns the connection cleanly
    /// to the pool.
    pub async fn release(mut self) -> Result<(), ChronosError> {
        let unlocked: bool = sqlx::query_scalar("SELECT pg_advisory_unlock($1)")
            .bind(self.lock_key)
            .fetch_one(&mut *self.conn)
            .await
            .map_err(map_sqlx_err("release advisory lock"))?;

        debug!(
            lock_name = self.lock_name,
            lock_key = self.lock_key,
            unlocked,
            "released PostgreSQL advisory lock"
        );
        Ok(())
    }
}

/// Coordinates single-leader execution across multiple identical service pods
/// using PostgreSQL session advisory locks (`pg_try_advisory_lock`).
#[derive(Debug, Clone)]
pub struct PgLeaderElection {
    pool: PgPool,
    lock_name: String,
    lock_key: i64,
    config: PgLeaderElectionConfig,
}

impl PgLeaderElection {
    /// Creates a new [`PgLeaderElection`] for `lock_name` using default intervals.
    ///
    /// `lock_name` is deterministically hashed (FNV-1a 64-bit) into a PostgreSQL
    /// `BIGINT` advisory lock key, so all pods using the same `lock_name` contend
    /// for the exact same lock.
    #[must_use]
    pub fn new(pool: PgPool, lock_name: impl Into<String>) -> Self {
        Self::with_config(pool, lock_name, PgLeaderElectionConfig::default())
    }

    /// Creates a new [`PgLeaderElection`] with custom retry/heartbeat intervals.
    #[must_use]
    pub fn with_config(
        pool: PgPool,
        lock_name: impl Into<String>,
        config: PgLeaderElectionConfig,
    ) -> Self {
        let lock_name = lock_name.into();
        let lock_key = advisory_lock_key(&lock_name);
        Self {
            pool,
            lock_name,
            lock_key,
            config,
        }
    }

    /// Returns the deterministic 64-bit advisory lock key for this election.
    #[must_use]
    pub const fn lock_key(&self) -> i64 {
        self.lock_key
    }

    /// Attempts once (non-blocking) to acquire the PostgreSQL advisory lock.
    ///
    /// Returns `Ok(Some(lease))` if this pod is now the leader, or `Ok(None)` if
    /// another pod currently holds the lock.
    pub async fn try_acquire(&self) -> Result<Option<PgLeaderLease>, ChronosError> {
        let mut conn = self
            .pool
            .acquire()
            .await
            .map_err(map_sqlx_err("acquire connection for advisory lock"))?;

        let acquired: bool = sqlx::query_scalar("SELECT pg_try_advisory_lock($1)")
            .bind(self.lock_key)
            .fetch_one(&mut *conn)
            .await
            .map_err(map_sqlx_err("pg_try_advisory_lock"))?;

        if acquired {
            Ok(Some(PgLeaderLease {
                conn,
                lock_key: self.lock_key,
                lock_name: self.lock_name.clone(),
            }))
        } else {
            Ok(None)
        }
    }

    /// Runs `work` exclusively on whichever pod holds the PostgreSQL advisory
    /// lock, automatically failing over if the leader's session drops and
    /// shutting down cleanly when `shutdown` sends `true`.
    ///
    /// `work` receives a child `watch::Receiver<bool>` that transitions to `true`
    /// either on global shutdown OR if leadership is lost (database disconnect).
    pub async fn run_as_leader<F, Fut>(
        &self,
        mut shutdown: watch::Receiver<bool>,
        mut work: F,
    ) -> Result<(), ChronosError>
    where
        F: FnMut(watch::Receiver<bool>) -> Fut,
        Fut: Future<Output = Result<(), ChronosError>>,
    {
        loop {
            if *shutdown.borrow() {
                return Ok(());
            }

            let lease = match self.try_acquire().await {
                Ok(Some(lease)) => lease,
                Ok(None) => {
                    debug!(
                        lock_name = self.lock_name,
                        "standby: advisory lock held by another pod"
                    );
                    if wait_or_shutdown(&mut shutdown, self.config.retry_interval).await {
                        return Ok(());
                    }
                    continue;
                }
                Err(err) => {
                    warn!(
                        lock_name = self.lock_name,
                        error = %err,
                        "failed to poll PostgreSQL advisory lock; backing off"
                    );
                    if wait_or_shutdown(&mut shutdown, self.config.retry_interval).await {
                        return Ok(());
                    }
                    continue;
                }
            };

            info!(
                lock_name = self.lock_name,
                lock_key = self.lock_key,
                "acquired PostgreSQL leader lease; starting singleton worker"
            );

            let (child_tx, child_rx) = watch::channel(false);
            let mut lease = lease;
            let work_fut = work(child_rx);
            tokio::pin!(work_fut);

            let mut leadership_lost = false;

            let work_result = loop {
                tokio::select! {
                    res = &mut work_fut => {
                        break res;
                    }
                    changed = shutdown.changed() => {
                        if changed.is_err() || *shutdown.borrow() {
                            let _ = child_tx.send(true);
                            break work_fut.await;
                        }
                    }
                    () = sleep(self.config.heartbeat_interval) => {
                        if !lease.is_alive().await {
                            warn!(
                                lock_name = self.lock_name,
                                "leader DB session lost; stepping down to standby"
                            );
                            leadership_lost = true;
                            let _ = child_tx.send(true);
                            break work_fut.await;
                        }
                    }
                }
            };

            if !leadership_lost && let Err(err) = lease.release().await {
                warn!(
                    lock_name = self.lock_name,
                    error = %err,
                    "failed to explicitly unlock advisory lock on step-down"
                );
            }

            if *shutdown.borrow() {
                info!(
                    lock_name = self.lock_name,
                    "leader stopped cleanly on shutdown"
                );
                return work_result;
            }

            if !leadership_lost {
                // `work` exited on its own (either cleanly or with a fatal error).
                return work_result;
            }

            // Leadership was lost due to transient DB disconnect; loop back to standby.
            if wait_or_shutdown(&mut shutdown, self.config.retry_interval).await {
                return Ok(());
            }
        }
    }
}

async fn wait_or_shutdown(shutdown: &mut watch::Receiver<bool>, duration: Duration) -> bool {
    tokio::select! {
        changed = shutdown.changed() => changed.is_err() || *shutdown.borrow(),
        () = sleep(duration) => false,
    }
}

/// Deterministic FNV-1a 64-bit hash converting a human-readable lock name into a
/// PostgreSQL `BIGINT` advisory lock key (stable across restarts and architectures).
#[must_use]
pub fn advisory_lock_key(name: &str) -> i64 {
    const FNV_OFFSET_BASIS: u64 = 0xcbf2_9ce4_8422_2325;
    const FNV_PRIME: u64 = 0x0100_0000_01b3;

    let mut hash = FNV_OFFSET_BASIS;
    for byte in name.as_bytes() {
        hash ^= u64::from(*byte);
        hash = hash.wrapping_mul(FNV_PRIME);
    }
    i64::from_ne_bytes(hash.to_ne_bytes())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn advisory_lock_key_is_deterministic_and_distinct() {
        let a1 = advisory_lock_key("order-svc:outbox-relay");
        let a2 = advisory_lock_key("order-svc:outbox-relay");
        let b = advisory_lock_key("order-svc:projection-worker");

        assert_eq!(a1, a2);
        assert_ne!(a1, b);
    }
}
