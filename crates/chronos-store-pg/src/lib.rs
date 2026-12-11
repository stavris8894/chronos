//! PostgreSQL Write-DB and Dedicated Read-DB (#2) adapters for **Chronos**.
//!
//! - **Write DB (`PgEventStore`)**: Implements [`chronos_core::store::EventStore`]
//!   with ACID event + Transactional Outbox writes, optimistic concurrency via
//!   row-level stream locking, Protobuf snapshots, safe stream compaction, and
//!   `LISTEN/NOTIFY` signaling.
//! - **Dedicated Read DB #2 (`PgCheckpointStore`, `PgProtoReadStore`, `PgProjectionWorker`)**:
//!   Runs projections against a separate PostgreSQL pool with durable checkpoints,
//!   Protobuf read views (or custom domain SQL tables), and near-real-time
//!   `LISTEN/NOTIFY` tailing with a polling fallback.

pub mod checkpoint_store;
mod convert;
pub mod event_store;
pub mod inbox_store;
pub mod leader;
pub mod maintenance;
pub mod read_store;
pub mod worker;

pub use checkpoint_store::{PgCheckpointStore, READ_SCHEMA_SQL};
pub use event_store::{DEFAULT_NOTIFY_CHANNEL, PgEventStore, PgEventStoreConfig, WRITE_SCHEMA_SQL};
pub use inbox_store::PgInboxStore;
pub use leader::{PgLeaderElection, PgLeaderElectionConfig, PgLeaderLease, advisory_lock_key};
pub use maintenance::{
    DEFAULT_MAINTENANCE_LOCK, DEFAULT_RETENTION, PgMaintenanceConfig, PgMaintenanceReport,
    PgMaintenanceWorker,
};
pub use read_store::PgProtoReadStore;
pub use worker::{PgProjectionWorker, PgProjectionWorkerConfig};

/// Convenient re-exports for PostgreSQL Write DB & Read DB #2 adapters.
pub mod prelude {
    pub use crate::checkpoint_store::PgCheckpointStore;
    pub use crate::event_store::{DEFAULT_NOTIFY_CHANNEL, PgEventStore, PgEventStoreConfig};
    pub use crate::inbox_store::PgInboxStore;
    pub use crate::leader::{PgLeaderElection, PgLeaderElectionConfig, PgLeaderLease};
    pub use crate::maintenance::{PgMaintenanceConfig, PgMaintenanceReport, PgMaintenanceWorker};
    pub use crate::read_store::PgProtoReadStore;
    pub use crate::worker::{PgProjectionWorker, PgProjectionWorkerConfig};
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;

    #[test]
    fn embedded_schemas_contain_expected_tables_and_indexes() {
        for expected in [
            "chronos_streams",
            "chronos_events",
            "chronos_snapshots",
            "chronos_outbox",
            "chronos_inbox",
            "chronos_idempotency",
            "cloudevent",
            "idx_chronos_events_stream",
            "idx_chronos_outbox_unpublished",
        ] {
            assert!(
                WRITE_SCHEMA_SQL.contains(expected),
                "write schema missing `{expected}`"
            );
        }

        for expected in [
            "chronos_checkpoints",
            "chronos_read_views",
            "last_global_sequence",
        ] {
            assert!(
                READ_SCHEMA_SQL.contains(expected),
                "read schema missing `{expected}`"
            );
        }
    }

    #[test]
    fn default_configs_have_sensible_values() {
        let store_cfg = PgEventStoreConfig::default();
        assert_eq!(
            store_cfg.notify_channel.as_deref(),
            Some(DEFAULT_NOTIFY_CHANNEL)
        );

        let worker_cfg = PgProjectionWorkerConfig::default();
        assert_eq!(worker_cfg.notify_channel, DEFAULT_NOTIFY_CHANNEL);
        assert_eq!(worker_cfg.batch_size, 100);
        assert_eq!(worker_cfg.poll_interval, Duration::from_secs(2));
        assert_eq!(worker_cfg.error_backoff, Duration::from_millis(500));
    }
}
