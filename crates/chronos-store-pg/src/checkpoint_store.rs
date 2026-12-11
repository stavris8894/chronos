//! PostgreSQL [`CheckpointStore`] implementation for Dedicated Read DB (#2) mode.

use async_trait::async_trait;
use chronos_core::error::ChronosError;
use chronos_core::projection::CheckpointStore;
use sqlx::PgPool;

use crate::convert::{from_pg_i64, map_sqlx_err, to_pg_i64};

/// Canonical pre-1.0 Dedicated Read-DB (#2) DDL embedded at compile time.
pub const READ_SCHEMA_SQL: &str = include_str!("../schema/read.sql");

const DROP_READ_SCHEMA_SQL: &str =
    "DROP TABLE IF EXISTS chronos_read_views, chronos_checkpoints CASCADE;";

/// PostgreSQL-backed [`CheckpointStore`] that persists each projection's last
/// processed `global_sequence` watermark in the `chronos_checkpoints` table.
///
/// Typically pointed at **Dedicated Read DB #2** so read-side checkpoints live
/// alongside the materialized read models, completely decoupled from Write DB #1.
#[derive(Debug, Clone)]
pub struct PgCheckpointStore {
    pool: PgPool,
}

impl PgCheckpointStore {
    /// Creates a new [`PgCheckpointStore`] backed by `pool`.
    #[must_use]
    pub fn new(pool: PgPool) -> Self {
        Self { pool }
    }

    /// Returns a reference to the underlying [`PgPool`].
    #[must_use]
    pub fn pool(&self) -> &PgPool {
        &self.pool
    }

    /// Creates the Read-DB tables (`chronos_checkpoints`, `chronos_read_views`)
    /// if they do not exist yet.
    pub async fn init_schema(&self) -> Result<(), ChronosError> {
        sqlx::raw_sql(READ_SCHEMA_SQL)
            .execute(&self.pool)
            .await
            .map_err(map_sqlx_err("initialize read DB schema"))?;
        Ok(())
    }

    /// Drops and recreates all Chronos Read-DB tables cleanly.
    ///
    /// Intended for pre-1.0 development and integration tests where evolving the
    /// canonical schema in-place is preferred over incremental migration scripts.
    pub async fn reset_schema(&self) -> Result<(), ChronosError> {
        sqlx::raw_sql(DROP_READ_SCHEMA_SQL)
            .execute(&self.pool)
            .await
            .map_err(map_sqlx_err("drop read DB schema"))?;
        self.init_schema().await
    }
}

#[async_trait]
impl CheckpointStore for PgCheckpointStore {
    async fn get_checkpoint(&self, projection_name: &str) -> Result<u64, ChronosError> {
        let seq_opt: Option<i64> = sqlx::query_scalar(
            "SELECT last_global_sequence
             FROM chronos_checkpoints
             WHERE projection_name = $1",
        )
        .bind(projection_name)
        .fetch_optional(&self.pool)
        .await
        .map_err(map_sqlx_err("get_checkpoint"))?;

        match seq_opt {
            Some(seq) => from_pg_i64(seq, "last_global_sequence"),
            None => Ok(0),
        }
    }

    async fn set_checkpoint(
        &self,
        projection_name: &str,
        global_sequence: u64,
    ) -> Result<(), ChronosError> {
        let seq_i64 = to_pg_i64(global_sequence, "global_sequence")?;

        sqlx::query(
            "INSERT INTO chronos_checkpoints (projection_name, last_global_sequence, updated_at)
             VALUES ($1, $2, NOW())
             ON CONFLICT (projection_name)
             DO UPDATE SET
                 last_global_sequence = EXCLUDED.last_global_sequence,
                 updated_at = NOW()",
        )
        .bind(projection_name)
        .bind(seq_i64)
        .execute(&self.pool)
        .await
        .map_err(map_sqlx_err("set_checkpoint"))?;

        Ok(())
    }

    async fn register_projection(&self, projection_name: &str) -> Result<(), ChronosError> {
        sqlx::query(
            "INSERT INTO chronos_checkpoints (projection_name, last_global_sequence, updated_at)
             VALUES ($1, 0, NOW())
             ON CONFLICT (projection_name) DO NOTHING",
        )
        .bind(projection_name)
        .execute(&self.pool)
        .await
        .map_err(map_sqlx_err("register_projection"))?;

        Ok(())
    }

    async fn min_checkpoint(&self) -> Result<Option<u64>, ChronosError> {
        let min_opt: Option<i64> =
            sqlx::query_scalar("SELECT MIN(last_global_sequence) FROM chronos_checkpoints")
                .fetch_one(&self.pool)
                .await
                .map_err(map_sqlx_err("min_checkpoint"))?;

        min_opt
            .map(|seq| from_pg_i64(seq, "min_checkpoint"))
            .transpose()
    }
}
