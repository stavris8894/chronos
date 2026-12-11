//! Generic Protobuf-backed Read Model store for Dedicated Read DB (#2) mode.
//!
//! Applications using Dedicated Read DB #2 have two options:
//! 1. **Custom relational SQL tables** directly via `PgPool` (best for rich SQL
//!    filters, joins, aggregations, and secondary indexes).
//! 2. **[`PgProtoReadStore<V>`]** (zero-boilerplate key-value Protobuf views stored
//!    in `chronos_read_views`, mirroring [`chronos_core::memory::InMemoryReadStore`]).

use std::marker::PhantomData;

use chronos_core::error::ChronosError;
use chronos_core::projection::ReadApplyOutcome;
use chronos_proto::{decode_proto, encode_proto};
use prost::Message;
use sqlx::{PgPool, Row};

use crate::convert::{from_pg_i64, map_sqlx_err, to_pg_i64};

/// Strongly-typed PostgreSQL Read Model store persisting Protobuf view messages `V`
/// in Read DB #2's `chronos_read_views` table.
#[derive(Debug, Clone)]
pub struct PgProtoReadStore<V> {
    pool: PgPool,
    view_name: String,
    _marker: PhantomData<fn() -> V>,
}

impl<V> PgProtoReadStore<V>
where
    V: Message + Default + Send + Sync,
{
    /// Creates a new [`PgProtoReadStore`] scoped to `view_name` (e.g. `"order_summary"`).
    ///
    /// Multiple projections can safely share the `chronos_read_views` table as long as
    /// each uses a distinct `view_name`.
    #[must_use]
    pub fn new(pool: PgPool, view_name: impl Into<String>) -> Self {
        Self {
            pool,
            view_name: view_name.into(),
            _marker: PhantomData,
        }
    }

    /// Returns the logical view namespace for this store.
    #[must_use]
    pub fn view_name(&self) -> &str {
        &self.view_name
    }

    /// Inserts or replaces the Protobuf view stored under `key` (unguarded overwrite).
    pub async fn upsert(&self, key: &str, value: &V) -> Result<(), ChronosError> {
        let payload = encode_proto(value).to_vec();

        sqlx::query(
            "INSERT INTO chronos_read_views (view_name, view_key, payload, updated_at)
             VALUES ($1, $2, $3, NOW())
             ON CONFLICT (view_name, view_key)
             DO UPDATE SET
                 payload = EXCLUDED.payload,
                 updated_at = NOW()",
        )
        .bind(&self.view_name)
        .bind(key)
        .bind(&payload)
        .execute(&self.pool)
        .await
        .map_err(map_sqlx_err("upsert read view"))?;

        Ok(())
    }

    /// Idempotently inserts or replaces the Protobuf view under `key` **only if**
    /// `global_sequence` is strictly greater than the row's stored `last_global_sequence`.
    ///
    /// Returns `Ok(true)` if the row was inserted/updated, or `Ok(false)` if skipped
    /// as an already-applied event replay.
    pub async fn upsert_at(
        &self,
        key: &str,
        global_sequence: u64,
        value: &V,
    ) -> Result<bool, ChronosError> {
        let payload = encode_proto(value).to_vec();
        let seq_i64 = to_pg_i64(global_sequence, "last_global_sequence")?;

        let result = sqlx::query(
            "INSERT INTO chronos_read_views (
                 view_name, view_key, payload, last_global_sequence, updated_at
             )
             VALUES ($1, $2, $3, $4, NOW())
             ON CONFLICT (view_name, view_key)
             DO UPDATE SET
                 payload = EXCLUDED.payload,
                 last_global_sequence = EXCLUDED.last_global_sequence,
                 updated_at = NOW()
             WHERE chronos_read_views.last_global_sequence < EXCLUDED.last_global_sequence",
        )
        .bind(&self.view_name)
        .bind(key)
        .bind(&payload)
        .bind(seq_i64)
        .execute(&self.pool)
        .await
        .map_err(map_sqlx_err("upsert_at read view"))?;

        Ok(result.rows_affected() > 0)
    }

    /// Fetches and decodes the Protobuf view stored under `key`, if present.
    pub async fn get(&self, key: &str) -> Result<Option<V>, ChronosError> {
        let payload_opt: Option<Vec<u8>> = sqlx::query_scalar(
            "SELECT payload
             FROM chronos_read_views
             WHERE view_name = $1 AND view_key = $2",
        )
        .bind(&self.view_name)
        .bind(key)
        .fetch_optional(&self.pool)
        .await
        .map_err(map_sqlx_err("get read view"))?;

        payload_opt
            .as_deref()
            .map(|bytes| decode_proto(bytes).map_err(ChronosError::from))
            .transpose()
    }

    /// Atomically loads (or initializes via `default_fn`), mutates via `f`, and
    /// persists the view under `key` inside a single PostgreSQL transaction.
    pub async fn update_or_insert_with<F>(
        &self,
        key: &str,
        default_fn: impl FnOnce() -> V,
        f: F,
    ) -> Result<V, ChronosError>
    where
        F: FnOnce(&mut V),
    {
        let mut tx = self
            .pool
            .begin()
            .await
            .map_err(map_sqlx_err("begin update read view tx"))?;

        let existing: Option<Vec<u8>> = sqlx::query_scalar(
            "SELECT payload
             FROM chronos_read_views
             WHERE view_name = $1 AND view_key = $2
             FOR UPDATE",
        )
        .bind(&self.view_name)
        .bind(key)
        .fetch_optional(&mut *tx)
        .await
        .map_err(map_sqlx_err("select read view for update"))?;

        let mut view = match existing {
            Some(bytes) => decode_proto(&bytes)?,
            None => default_fn(),
        };

        f(&mut view);
        let payload = encode_proto(&view).to_vec();

        sqlx::query(
            "INSERT INTO chronos_read_views (view_name, view_key, payload, updated_at)
             VALUES ($1, $2, $3, NOW())
             ON CONFLICT (view_name, view_key)
             DO UPDATE SET
                 payload = EXCLUDED.payload,
                 updated_at = NOW()",
        )
        .bind(&self.view_name)
        .bind(key)
        .bind(&payload)
        .execute(&mut *tx)
        .await
        .map_err(map_sqlx_err("upsert read view in tx"))?;

        tx.commit()
            .await
            .map_err(map_sqlx_err("commit update read view tx"))?;

        Ok(view)
    }

    /// Idempotently loads (or initializes via `default_fn`), mutates via `f`, and
    /// advances the row's `last_global_sequence` inside a single PostgreSQL transaction
    /// **only if** `global_sequence` is strictly greater than the row's stored watermark.
    ///
    /// Returns [`ReadApplyOutcome::SkippedDuplicate`] without invoking `f` if the row
    /// already applied an event at `>= global_sequence` (preventing double-counting on
    /// crash-recovery replay).
    pub async fn apply_at<F>(
        &self,
        key: &str,
        global_sequence: u64,
        default_fn: impl FnOnce() -> V,
        f: F,
    ) -> Result<ReadApplyOutcome<V>, ChronosError>
    where
        F: FnOnce(&mut V),
    {
        let seq_i64 = to_pg_i64(global_sequence, "last_global_sequence")?;

        let mut tx = self
            .pool
            .begin()
            .await
            .map_err(map_sqlx_err("begin apply_at read view tx"))?;

        let existing = sqlx::query(
            "SELECT payload, last_global_sequence
             FROM chronos_read_views
             WHERE view_name = $1 AND view_key = $2
             FOR UPDATE",
        )
        .bind(&self.view_name)
        .bind(key)
        .fetch_optional(&mut *tx)
        .await
        .map_err(map_sqlx_err("select read view for apply_at"))?;

        let mut view = match existing {
            Some(row) => {
                let existing_seq_i64: i64 = row
                    .try_get("last_global_sequence")
                    .map_err(map_sqlx_err("read last_global_sequence"))?;
                let existing_seq = from_pg_i64(existing_seq_i64, "last_global_sequence")?;
                if existing_seq >= global_sequence {
                    tx.commit()
                        .await
                        .map_err(map_sqlx_err("commit skipped apply_at tx"))?;
                    return Ok(ReadApplyOutcome::SkippedDuplicate);
                }
                let bytes: Vec<u8> = row
                    .try_get("payload")
                    .map_err(map_sqlx_err("read payload"))?;
                decode_proto(&bytes)?
            }
            None => default_fn(),
        };

        f(&mut view);
        let payload = encode_proto(&view).to_vec();

        sqlx::query(
            "INSERT INTO chronos_read_views (
                 view_name, view_key, payload, last_global_sequence, updated_at
             )
             VALUES ($1, $2, $3, $4, NOW())
             ON CONFLICT (view_name, view_key)
             DO UPDATE SET
                 payload = EXCLUDED.payload,
                 last_global_sequence = EXCLUDED.last_global_sequence,
                 updated_at = NOW()",
        )
        .bind(&self.view_name)
        .bind(key)
        .bind(&payload)
        .bind(seq_i64)
        .execute(&mut *tx)
        .await
        .map_err(map_sqlx_err("upsert read view in apply_at tx"))?;

        tx.commit()
            .await
            .map_err(map_sqlx_err("commit apply_at read view tx"))?;

        Ok(ReadApplyOutcome::Applied(view))
    }

    /// Removes the view stored under `key`, returning `true` if a row was deleted.
    pub async fn remove(&self, key: &str) -> Result<bool, ChronosError> {
        let result = sqlx::query(
            "DELETE FROM chronos_read_views
             WHERE view_name = $1 AND view_key = $2",
        )
        .bind(&self.view_name)
        .bind(key)
        .execute(&self.pool)
        .await
        .map_err(map_sqlx_err("delete read view"))?;

        Ok(result.rows_affected() > 0)
    }

    /// Lists all `(key, view)` entries belonging to this `view_name`, ordered by key.
    pub async fn list(&self) -> Result<Vec<(String, V)>, ChronosError> {
        let rows = sqlx::query(
            "SELECT view_key, payload
             FROM chronos_read_views
             WHERE view_name = $1
             ORDER BY view_key ASC",
        )
        .bind(&self.view_name)
        .fetch_all(&self.pool)
        .await
        .map_err(map_sqlx_err("list read views"))?;

        let mut results = Vec::with_capacity(rows.len());
        for row in rows {
            let key: String = row
                .try_get("view_key")
                .map_err(map_sqlx_err("read view_key"))?;
            let payload: Vec<u8> = row
                .try_get("payload")
                .map_err(map_sqlx_err("read payload"))?;
            let view: V = decode_proto(&payload)?;
            results.push((key, view));
        }

        Ok(results)
    }

    /// Clears all entries belonging to this `view_name` (used inside `Projection::reset`).
    pub async fn clear(&self) -> Result<(), ChronosError> {
        sqlx::query("DELETE FROM chronos_read_views WHERE view_name = $1")
            .bind(&self.view_name)
            .execute(&self.pool)
            .await
            .map_err(map_sqlx_err("clear read views"))?;

        Ok(())
    }
}
