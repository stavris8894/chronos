//! PostgreSQL Write-DB [`EventStore`] implementation with ACID Event + Outbox
//! appends, optimistic concurrency, Protobuf snapshots, safe stream compaction,
//! and `LISTEN/NOTIFY` publication for live projections.

use std::time::Duration;

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use chronos_core::error::ChronosError;
use chronos_core::store::{
    AppendResult, CompactionResult, EventStore, ExpectedVersion, LoadedStream, NewEvent,
    NewOutboxMessage, extract_idempotency_key,
};
use chronos_proto::cloudevents::v1::CloudEvent;
use chronos_proto::v1::{
    EventEnvelope, EventMetadata, IdempotencyRecord, OutboxEnvelope, SnapshotRecord,
};
use chronos_proto::{decode_proto, encode_proto};
use sqlx::{PgPool, Postgres, Row, Transaction};
use tracing::{debug, info};
use uuid::Uuid;

use crate::convert::{
    datetime_to_proto, decode_metadata, encode_metadata, from_pg_i32, from_pg_i64, limit_to_pg_i64,
    map_sqlx_err, proto_to_datetime, to_pg_i32, to_pg_i64,
};

/// Canonical pre-1.0 Write-DB DDL embedded at compile time.
pub const WRITE_SCHEMA_SQL: &str = include_str!("../schema/write.sql");

const DROP_WRITE_SCHEMA_SQL: &str = "DROP TABLE IF EXISTS chronos_idempotency, chronos_inbox, chronos_outbox, chronos_snapshots, chronos_events, chronos_streams CASCADE;";

/// Default PostgreSQL `LISTEN/NOTIFY` channel notified whenever new events are committed.
pub const DEFAULT_NOTIFY_CHANNEL: &str = "chronos_events";

/// Transaction-scoped advisory lock key (`"CHRONOS\x01"`) acquired only while
/// allocating `global_sequence` values during `INSERT INTO chronos_events`.
///
/// Lock ordering invariant (deadlock-free):
/// 1. Acquire per-stream row lock (`chronos_streams ... FOR UPDATE`)
/// 2. Acquire this global advisory lock (`pg_advisory_xact_lock`)
///
/// Serializing `global_sequence` allocation until transaction commit guarantees that
/// `global_sequence` order matches MVCC commit visibility order, so projections tailing
/// `WHERE global_sequence > checkpoint` never skip an uncommitted transaction's gap.
const GLOBAL_SEQUENCE_LOCK_KEY: i64 = 0x4348_524F_4E4F_5301;

/// Configuration options for [`PgEventStore`].
#[derive(Debug, Clone)]
pub struct PgEventStoreConfig {
    /// PostgreSQL `NOTIFY` channel fired inside the `append()` transaction when new
    /// events are persisted. Set to `None` to disable `pg_notify`.
    pub notify_channel: Option<String>,
}

impl Default for PgEventStoreConfig {
    fn default() -> Self {
        Self {
            notify_channel: Some(DEFAULT_NOTIFY_CHANNEL.to_owned()),
        }
    }
}

/// PostgreSQL-backed Write DB implementing [`EventStore`].
#[derive(Debug, Clone)]
pub struct PgEventStore {
    pool: PgPool,
    config: PgEventStoreConfig,
}

impl PgEventStore {
    /// Creates a new [`PgEventStore`] using the default configuration
    /// (`notify_channel = Some("chronos_events")`).
    #[must_use]
    pub fn new(pool: PgPool) -> Self {
        Self {
            pool,
            config: PgEventStoreConfig::default(),
        }
    }

    /// Creates a new [`PgEventStore`] with custom configuration.
    #[must_use]
    pub fn with_config(pool: PgPool, config: PgEventStoreConfig) -> Self {
        Self { pool, config }
    }

    /// Returns a reference to the underlying [`PgPool`].
    #[must_use]
    pub fn pool(&self) -> &PgPool {
        &self.pool
    }

    /// Returns the configured `LISTEN/NOTIFY` channel name, if enabled.
    #[must_use]
    pub fn notify_channel(&self) -> Option<&str> {
        self.config.notify_channel.as_deref()
    }

    /// Creates the Write-DB tables and indexes if they do not exist yet
    /// (`chronos_streams`, `chronos_events`, `chronos_snapshots`, `chronos_outbox`).
    pub async fn init_schema(&self) -> Result<(), ChronosError> {
        sqlx::raw_sql(WRITE_SCHEMA_SQL)
            .execute(&self.pool)
            .await
            .map_err(map_sqlx_err("initialize write DB schema"))?;
        Ok(())
    }

    /// Drops and recreates all Chronos Write-DB tables cleanly.
    ///
    /// Intended for pre-1.0 development and integration tests where evolving the
    /// canonical schema in-place is preferred over incremental migration scripts.
    pub async fn reset_schema(&self) -> Result<(), ChronosError> {
        sqlx::raw_sql(DROP_WRITE_SCHEMA_SQL)
            .execute(&self.pool)
            .await
            .map_err(map_sqlx_err("drop write DB schema"))?;
        self.init_schema().await
    }

    /// Returns the number of event rows currently stored for `(aggregate_type, aggregate_id)`.
    /// Useful in diagnostics and tests to verify compaction reduced history to 1 row.
    pub async fn stream_event_count(
        &self,
        aggregate_type: &str,
        aggregate_id: &str,
    ) -> Result<u64, ChronosError> {
        let count: i64 = sqlx::query_scalar(
            "SELECT COUNT(*)::BIGINT
             FROM chronos_events
             WHERE aggregate_type = $1 AND aggregate_id = $2",
        )
        .bind(aggregate_type)
        .bind(aggregate_id)
        .fetch_one(&self.pool)
        .await
        .map_err(map_sqlx_err("count stream events"))?;

        from_pg_i64(count, "stream_event_count")
    }

    /// Deletes already-published rows from `chronos_outbox` whose `published_at`
    /// timestamp is older than `older_than`, returning the number of deleted rows.
    ///
    /// Unpublished rows (`published_at IS NULL`) are never touched.
    pub async fn prune_published_outbox(&self, older_than: Duration) -> Result<u64, ChronosError> {
        let secs = older_than.as_secs_f64();
        let res = sqlx::query(
            "DELETE FROM chronos_outbox
             WHERE published_at IS NOT NULL
               AND published_at <= NOW() - make_interval(secs => $1)",
        )
        .bind(secs)
        .execute(&self.pool)
        .await
        .map_err(map_sqlx_err("prune published outbox"))?;

        Ok(res.rows_affected())
    }

    /// Deletes write-side deduplication entries from `chronos_idempotency` older
    /// than `older_than`, returning the number of deleted rows.
    pub async fn prune_idempotency_records(
        &self,
        older_than: Duration,
    ) -> Result<u64, ChronosError> {
        let secs = older_than.as_secs_f64();
        let res = sqlx::query(
            "DELETE FROM chronos_idempotency
             WHERE created_at <= NOW() - make_interval(secs => $1)",
        )
        .bind(secs)
        .execute(&self.pool)
        .await
        .map_err(map_sqlx_err("prune idempotency records"))?;

        Ok(res.rows_affected())
    }
}

#[async_trait]
impl EventStore for PgEventStore {
    async fn load_stream(
        &self,
        aggregate_type: &str,
        aggregate_id: &str,
    ) -> Result<LoadedStream, ChronosError> {
        // Use a REPEATABLE READ read-only transaction so `chronos_streams`,
        // `chronos_snapshots`, and `chronos_events` are read from the exact same
        // consistent MVCC snapshot even under concurrent appends or compaction.
        let mut tx = self
            .pool
            .begin()
            .await
            .map_err(map_sqlx_err("begin load_stream tx"))?;

        sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
            .execute(&mut *tx)
            .await
            .map_err(map_sqlx_err("set repeatable read isolation"))?;

        let current_version_opt: Option<i64> = sqlx::query_scalar(
            "SELECT current_version
             FROM chronos_streams
             WHERE aggregate_type = $1 AND aggregate_id = $2",
        )
        .bind(aggregate_type)
        .bind(aggregate_id)
        .fetch_optional(&mut *tx)
        .await
        .map_err(map_sqlx_err("select stream version"))?;

        let Some(v) = current_version_opt else {
            tx.commit()
                .await
                .map_err(map_sqlx_err("commit empty load_stream tx"))?;
            return Ok(LoadedStream::default());
        };
        let current_version = from_pg_i64(v, "current_version")?;

        let snapshot = fetch_snapshot_in_tx(&mut tx, aggregate_type, aggregate_id).await?;
        let snapshot_version_i64 = to_pg_i64(
            snapshot.as_ref().map_or(0, |s| s.version),
            "snapshot.version",
        )?;

        let event_rows = sqlx::query(
            "SELECT global_sequence, event_id, aggregate_type, aggregate_id,
                    aggregate_version, event_type, schema_version, payload,
                    is_compacted, occurred_at, metadata
             FROM chronos_events
             WHERE aggregate_type = $1
               AND aggregate_id = $2
               AND aggregate_version > $3
             ORDER BY aggregate_version ASC",
        )
        .bind(aggregate_type)
        .bind(aggregate_id)
        .bind(snapshot_version_i64)
        .fetch_all(&mut *tx)
        .await
        .map_err(map_sqlx_err("select stream events"))?;

        tx.commit()
            .await
            .map_err(map_sqlx_err("commit load_stream tx"))?;

        let mut events = Vec::with_capacity(event_rows.len());
        for row in event_rows {
            events.push(row_to_event_envelope(&row)?);
        }

        Ok(LoadedStream {
            snapshot,
            events,
            current_version,
        })
    }

    async fn append(
        &self,
        aggregate_type: &str,
        aggregate_id: &str,
        expected_version: ExpectedVersion,
        events: Vec<NewEvent>,
        outbox: Vec<NewOutboxMessage>,
    ) -> Result<AppendResult, ChronosError> {
        let idempotency_key = extract_idempotency_key(&events, &outbox).map(str::to_owned);

        let mut tx = self
            .pool
            .begin()
            .await
            .map_err(map_sqlx_err("begin append tx"))?;

        let actual_version = lock_stream_for_append(
            &mut tx,
            aggregate_type,
            aggregate_id,
            expected_version,
            idempotency_key.is_some(),
        )
        .await?;

        if let Some(ref key) = idempotency_key
            && let Some(previous) =
                fetch_idempotency_in_tx(&mut tx, aggregate_type, aggregate_id, key).await?
        {
            tx.commit()
                .await
                .map_err(map_sqlx_err("commit deduplicated append tx"))?;
            debug!(
                aggregate_type,
                aggregate_id,
                idempotency_key = key,
                version = previous.new_version,
                "deduplicated append via chronos_idempotency"
            );
            return Ok(previous);
        }

        verify_expected_version(
            aggregate_type,
            aggregate_id,
            expected_version,
            actual_version,
        )?;

        let (new_version, recorded_events) = insert_events_in_tx(
            &mut tx,
            aggregate_type,
            aggregate_id,
            actual_version,
            events,
        )
        .await?;

        let queued_outbox = insert_outbox_in_tx(&mut tx, outbox).await?;

        if let Some(ref key) = idempotency_key {
            insert_idempotency_in_tx(
                &mut tx,
                aggregate_type,
                aggregate_id,
                key,
                new_version,
                &recorded_events,
                &queued_outbox,
            )
            .await?;
        }

        if let (Some(channel), Some(last_event)) = (
            self.config.notify_channel.as_deref(),
            recorded_events.last(),
        ) {
            sqlx::query("SELECT pg_notify($1, $2)")
                .bind(channel)
                .bind(last_event.global_sequence.to_string())
                .execute(&mut *tx)
                .await
                .map_err(map_sqlx_err("pg_notify new events"))?;
        }

        tx.commit()
            .await
            .map_err(map_sqlx_err("commit append tx"))?;

        debug!(
            aggregate_type,
            aggregate_id,
            new_version,
            events = recorded_events.len(),
            outbox = queued_outbox.len(),
            "appended events and outbox messages to PostgreSQL"
        );

        Ok(AppendResult {
            new_version,
            recorded_events,
            queued_outbox,
            deduplicated: false,
        })
    }

    async fn find_idempotency_record(
        &self,
        aggregate_type: &str,
        aggregate_id: &str,
        idempotency_key: &str,
    ) -> Result<Option<AppendResult>, ChronosError> {
        let payload_opt: Option<Vec<u8>> = sqlx::query_scalar(
            "SELECT payload
             FROM chronos_idempotency
             WHERE aggregate_type = $1
               AND aggregate_id = $2
               AND idempotency_key = $3",
        )
        .bind(aggregate_type)
        .bind(aggregate_id)
        .bind(idempotency_key)
        .fetch_optional(&self.pool)
        .await
        .map_err(map_sqlx_err("find idempotency record"))?;

        payload_opt
            .as_deref()
            .map(decode_idempotency_record)
            .transpose()
    }

    async fn read_all_from(
        &self,
        after_global_sequence: u64,
        limit: usize,
    ) -> Result<Vec<EventEnvelope>, ChronosError> {
        let after_i64 = to_pg_i64(after_global_sequence, "after_global_sequence")?;
        let limit_i64 = limit_to_pg_i64(limit);

        let rows = sqlx::query(
            "SELECT global_sequence, event_id, aggregate_type, aggregate_id,
                    aggregate_version, event_type, schema_version, payload,
                    is_compacted, occurred_at, metadata
             FROM chronos_events
             WHERE global_sequence > $1
             ORDER BY global_sequence ASC
             LIMIT $2",
        )
        .bind(after_i64)
        .bind(limit_i64)
        .fetch_all(&self.pool)
        .await
        .map_err(map_sqlx_err("read_all_from"))?;

        let mut envelopes = Vec::with_capacity(rows.len());
        for row in rows {
            envelopes.push(row_to_event_envelope(&row)?);
        }
        Ok(envelopes)
    }

    async fn save_snapshot(&self, snapshot: SnapshotRecord) -> Result<(), ChronosError> {
        let mut tx = self
            .pool
            .begin()
            .await
            .map_err(map_sqlx_err("begin save_snapshot tx"))?;

        upsert_snapshot(&mut tx, &snapshot).await?;

        tx.commit()
            .await
            .map_err(map_sqlx_err("commit save_snapshot tx"))
    }

    async fn head_global_sequence(&self) -> Result<u64, ChronosError> {
        let max_seq: i64 =
            sqlx::query_scalar("SELECT COALESCE(MAX(global_sequence), 0) FROM chronos_events")
                .fetch_one(&self.pool)
                .await
                .map_err(map_sqlx_err("query head_global_sequence"))?;
        from_pg_i64(max_seq, "chronos_events.max_global_sequence")
    }

    async fn compact_stream(
        &self,
        snapshot: SnapshotRecord,
        safe_up_to_global_sequence: Option<u64>,
    ) -> Result<CompactionResult, ChronosError> {
        let mut tx = self
            .pool
            .begin()
            .await
            .map_err(map_sqlx_err("begin compact_stream tx"))?;

        let stream_exists: Option<i64> = sqlx::query_scalar(
            "SELECT current_version
             FROM chronos_streams
             WHERE aggregate_type = $1 AND aggregate_id = $2
             FOR UPDATE",
        )
        .bind(&snapshot.aggregate_type)
        .bind(&snapshot.aggregate_id)
        .fetch_optional(&mut *tx)
        .await
        .map_err(map_sqlx_err("lock stream for compaction"))?;

        if stream_exists.is_none() {
            return Err(ChronosError::NotFound {
                aggregate_type: snapshot.aggregate_type,
                aggregate_id: snapshot.aggregate_id,
            });
        }

        let snapshot_version_i64 = to_pg_i64(snapshot.version, "snapshot.version")?;
        let (events_compacted, max_compacted_seq) = query_compaction_stats(
            &mut tx,
            &snapshot.aggregate_type,
            &snapshot.aggregate_id,
            snapshot_version_i64,
        )
        .await?;

        if let Some(min_cp) = safe_up_to_global_sequence
            && max_compacted_seq > min_cp
        {
            return Err(ChronosError::CompactionBlocked {
                aggregate_id: snapshot.aggregate_id,
                stream_max_sequence: max_compacted_seq,
                min_projection_checkpoint: min_cp,
            });
        }

        sqlx::query(
            "DELETE FROM chronos_events
             WHERE aggregate_type = $1
               AND aggregate_id = $2
               AND aggregate_version <= $3",
        )
        .bind(&snapshot.aggregate_type)
        .bind(&snapshot.aggregate_id)
        .bind(snapshot_version_i64)
        .execute(&mut *tx)
        .await
        .map_err(map_sqlx_err("delete compacted events"))?;

        insert_compacted_checkpoint_in_tx(&mut tx, &snapshot, max_compacted_seq).await?;
        upsert_snapshot(&mut tx, &snapshot).await?;

        tx.commit()
            .await
            .map_err(map_sqlx_err("commit compact_stream tx"))?;

        info!(
            aggregate_type = snapshot.aggregate_type,
            aggregate_id = snapshot.aggregate_id,
            compacted_version = snapshot.version,
            events_compacted,
            "compacted PostgreSQL event stream to 1 checkpoint record"
        );

        Ok(CompactionResult {
            aggregate_type: snapshot.aggregate_type,
            aggregate_id: snapshot.aggregate_id,
            compacted_version: snapshot.version,
            events_compacted,
        })
    }

    async fn pending_outbox(&self, limit: usize) -> Result<Vec<OutboxEnvelope>, ChronosError> {
        let limit_i64 = limit_to_pg_i64(limit);

        let rows = sqlx::query(
            "SELECT message_id, topic, partition_key, cloudevent
             FROM chronos_outbox
             WHERE published_at IS NULL
             ORDER BY id ASC
             LIMIT $1",
        )
        .bind(limit_i64)
        .fetch_all(&self.pool)
        .await
        .map_err(map_sqlx_err("select pending outbox"))?;

        let mut envelopes = Vec::with_capacity(rows.len());
        for row in rows {
            envelopes.push(row_to_outbox_envelope(&row)?);
        }

        Ok(envelopes)
    }

    async fn mark_outbox_published(&self, message_ids: &[String]) -> Result<(), ChronosError> {
        if message_ids.is_empty() {
            return Ok(());
        }

        let mut uuids = Vec::with_capacity(message_ids.len());
        for raw in message_ids {
            let parsed = Uuid::parse_str(raw).map_err(|err| {
                ChronosError::Store(format!("invalid outbox message_id `{raw}`: {err}"))
            })?;
            uuids.push(parsed);
        }

        sqlx::query(
            "UPDATE chronos_outbox
             SET published_at = NOW()
             WHERE message_id = ANY($1) AND published_at IS NULL",
        )
        .bind(&uuids)
        .execute(&self.pool)
        .await
        .map_err(map_sqlx_err("mark outbox published"))?;

        Ok(())
    }
}

/// Acquires a per-stream `FOR UPDATE` row lock on `chronos_streams`, lazily creating
/// the row when allowed by `expected_version` (or when an idempotency key is being checked).
async fn lock_stream_for_append(
    tx: &mut Transaction<'_, Postgres>,
    aggregate_type: &str,
    aggregate_id: &str,
    expected_version: ExpectedVersion,
    has_idempotency_key: bool,
) -> Result<u64, ChronosError> {
    let existing: Option<i64> = sqlx::query_scalar(
        "SELECT current_version
         FROM chronos_streams
         WHERE aggregate_type = $1 AND aggregate_id = $2
         FOR UPDATE",
    )
    .bind(aggregate_type)
    .bind(aggregate_id)
    .fetch_optional(&mut **tx)
    .await
    .map_err(map_sqlx_err("lock stream version"))?;

    let actual_version = if let Some(v) = existing {
        from_pg_i64(v, "current_version")?
    } else {
        // Avoid creating a phantom stream row if the caller expected version > 0
        // and is not checking an idempotency key.
        if !has_idempotency_key
            && let ExpectedVersion::Exact(expected) = expected_version
            && expected > 0
        {
            return Err(ChronosError::ConcurrencyConflict {
                aggregate_type: aggregate_type.to_owned(),
                aggregate_id: aggregate_id.to_owned(),
                expected,
                actual: 0,
            });
        }

        // Safely handle concurrent stream creation: if another transaction is
        // inserting the same (aggregate_type, aggregate_id), PostgreSQL blocks on
        // the primary key until that tx commits, then DO NOTHING leaves its row
        // intact for our subsequent SELECT ... FOR UPDATE to observe!
        sqlx::query(
            "INSERT INTO chronos_streams (aggregate_type, aggregate_id, current_version)
             VALUES ($1, $2, 0)
             ON CONFLICT (aggregate_type, aggregate_id) DO NOTHING",
        )
        .bind(aggregate_type)
        .bind(aggregate_id)
        .execute(&mut **tx)
        .await
        .map_err(map_sqlx_err("insert stream row"))?;

        let v: i64 = sqlx::query_scalar(
            "SELECT current_version
             FROM chronos_streams
             WHERE aggregate_type = $1 AND aggregate_id = $2
             FOR UPDATE",
        )
        .bind(aggregate_type)
        .bind(aggregate_id)
        .fetch_one(&mut **tx)
        .await
        .map_err(map_sqlx_err("re-lock stream version"))?;

        from_pg_i64(v, "current_version")?
    };

    Ok(actual_version)
}

fn verify_expected_version(
    aggregate_type: &str,
    aggregate_id: &str,
    expected_version: ExpectedVersion,
    actual_version: u64,
) -> Result<(), ChronosError> {
    match expected_version {
        ExpectedVersion::NoStream if actual_version != 0 => {
            Err(ChronosError::ConcurrencyConflict {
                aggregate_type: aggregate_type.to_owned(),
                aggregate_id: aggregate_id.to_owned(),
                expected: 0,
                actual: actual_version,
            })
        }
        ExpectedVersion::Exact(expected) if actual_version != expected => {
            Err(ChronosError::ConcurrencyConflict {
                aggregate_type: aggregate_type.to_owned(),
                aggregate_id: aggregate_id.to_owned(),
                expected,
                actual: actual_version,
            })
        }
        ExpectedVersion::Any | ExpectedVersion::NoStream | ExpectedVersion::Exact(_) => Ok(()),
    }
}

async fn fetch_idempotency_in_tx(
    tx: &mut Transaction<'_, Postgres>,
    aggregate_type: &str,
    aggregate_id: &str,
    idempotency_key: &str,
) -> Result<Option<AppendResult>, ChronosError> {
    let payload_opt: Option<Vec<u8>> = sqlx::query_scalar(
        "SELECT payload
         FROM chronos_idempotency
         WHERE aggregate_type = $1
           AND aggregate_id = $2
           AND idempotency_key = $3",
    )
    .bind(aggregate_type)
    .bind(aggregate_id)
    .bind(idempotency_key)
    .fetch_optional(&mut **tx)
    .await
    .map_err(map_sqlx_err("select idempotency record in tx"))?;

    payload_opt
        .as_deref()
        .map(decode_idempotency_record)
        .transpose()
}

async fn insert_idempotency_in_tx(
    tx: &mut Transaction<'_, Postgres>,
    aggregate_type: &str,
    aggregate_id: &str,
    idempotency_key: &str,
    new_version: u64,
    recorded_events: &[EventEnvelope],
    queued_outbox: &[OutboxEnvelope],
) -> Result<(), ChronosError> {
    let record = IdempotencyRecord {
        new_version,
        recorded_events: recorded_events.to_vec(),
        queued_outbox: queued_outbox.to_vec(),
    };
    let payload = encode_proto(&record).to_vec();
    let version_i64 = to_pg_i64(new_version, "idempotency.new_version")?;

    sqlx::query(
        "INSERT INTO chronos_idempotency (
             aggregate_type, aggregate_id, idempotency_key, new_version, payload
         )
         VALUES ($1, $2, $3, $4, $5)",
    )
    .bind(aggregate_type)
    .bind(aggregate_id)
    .bind(idempotency_key)
    .bind(version_i64)
    .bind(&payload)
    .execute(&mut **tx)
    .await
    .map_err(map_sqlx_err("insert idempotency record"))?;

    Ok(())
}

fn decode_idempotency_record(bytes: &[u8]) -> Result<AppendResult, ChronosError> {
    let record: IdempotencyRecord = decode_proto(bytes)?;
    Ok(AppendResult {
        new_version: record.new_version,
        recorded_events: record.recorded_events,
        queued_outbox: record.queued_outbox,
        deduplicated: true,
    })
}

async fn insert_events_in_tx(
    tx: &mut Transaction<'_, Postgres>,
    aggregate_type: &str,
    aggregate_id: &str,
    starting_version: u64,
    events: Vec<NewEvent>,
) -> Result<(u64, Vec<EventEnvelope>), ChronosError> {
    if events.is_empty() {
        return Ok((starting_version, Vec::new()));
    }

    // Lock order: (1) stream row lock -> (2) global sequence advisory lock here.
    sqlx::query("SELECT pg_advisory_xact_lock($1)")
        .bind(GLOBAL_SEQUENCE_LOCK_KEY)
        .execute(&mut **tx)
        .await
        .map_err(map_sqlx_err("acquire global sequence advisory lock"))?;

    let mut next_version = starting_version;
    let mut recorded = Vec::with_capacity(events.len());

    for new_event in events {
        next_version = next_version
            .checked_add(1)
            .ok_or_else(|| ChronosError::Store("aggregate_version overflow".to_owned()))?;

        let event_uuid = Uuid::now_v7();
        let occurred_at = Utc::now();
        let proto_meta: EventMetadata = new_event.metadata.into();
        let meta_bytes = encode_metadata(&proto_meta);
        let version_i64 = to_pg_i64(next_version, "aggregate_version")?;
        let schema_i32 = to_pg_i32(new_event.schema_version, "schema_version")?;
        let payload_vec = new_event.payload.to_vec();

        let global_seq_i64: i64 = sqlx::query_scalar(
            "INSERT INTO chronos_events (
                 event_id, aggregate_type, aggregate_id, aggregate_version,
                 event_type, schema_version, payload, is_compacted,
                 occurred_at, metadata
             )
             VALUES ($1, $2, $3, $4, $5, $6, $7, FALSE, $8, $9)
             RETURNING global_sequence",
        )
        .bind(event_uuid)
        .bind(aggregate_type)
        .bind(aggregate_id)
        .bind(version_i64)
        .bind(&new_event.event_type)
        .bind(schema_i32)
        .bind(&payload_vec)
        .bind(occurred_at)
        .bind(&meta_bytes)
        .fetch_one(&mut **tx)
        .await
        .map_err(map_sqlx_err("insert event"))?;

        let global_sequence = from_pg_i64(global_seq_i64, "global_sequence")?;

        recorded.push(EventEnvelope {
            event_id: event_uuid.to_string(),
            aggregate_type: aggregate_type.to_owned(),
            aggregate_id: aggregate_id.to_owned(),
            aggregate_version: next_version,
            global_sequence,
            event_type: new_event.event_type,
            schema_version: new_event.schema_version,
            payload: payload_vec,
            is_compacted: false,
            occurred_at: Some(datetime_to_proto(occurred_at)),
            metadata: Some(proto_meta),
        });
    }

    let next_version_i64 = to_pg_i64(next_version, "current_version")?;
    sqlx::query(
        "UPDATE chronos_streams
         SET current_version = $3, updated_at = NOW()
         WHERE aggregate_type = $1 AND aggregate_id = $2",
    )
    .bind(aggregate_type)
    .bind(aggregate_id)
    .bind(next_version_i64)
    .execute(&mut **tx)
    .await
    .map_err(map_sqlx_err("update stream version"))?;

    Ok((next_version, recorded))
}

async fn insert_outbox_in_tx(
    tx: &mut Transaction<'_, Postgres>,
    outbox: Vec<NewOutboxMessage>,
) -> Result<Vec<OutboxEnvelope>, ChronosError> {
    let mut queued = Vec::with_capacity(outbox.len());
    for msg in outbox {
        let message_uuid = Uuid::now_v7();
        let message_id = message_uuid.to_string();
        let created_at = Utc::now();
        let cloud_event = msg.to_cloud_event(&message_id, datetime_to_proto(created_at));
        let cloudevent_bytes = encode_proto(&cloud_event).to_vec();

        sqlx::query(
            "INSERT INTO chronos_outbox (
                 message_id, topic, partition_key, event_type,
                 event_source, cloudevent, created_at
             )
             VALUES ($1, $2, $3, $4, $5, $6, $7)",
        )
        .bind(message_uuid)
        .bind(&msg.topic)
        .bind(&msg.partition_key)
        .bind(&cloud_event.r#type)
        .bind(&cloud_event.source)
        .bind(&cloudevent_bytes)
        .bind(created_at)
        .execute(&mut **tx)
        .await
        .map_err(map_sqlx_err("insert outbox message"))?;

        queued.push(OutboxEnvelope {
            message_id,
            topic: msg.topic,
            partition_key: msg.partition_key,
            event: Some(cloud_event),
        });
    }
    Ok(queued)
}

async fn query_compaction_stats(
    tx: &mut Transaction<'_, Postgres>,
    aggregate_type: &str,
    aggregate_id: &str,
    up_to_version: i64,
) -> Result<(usize, u64), ChronosError> {
    let stats_row = sqlx::query(
        "SELECT COUNT(*)::BIGINT AS cnt,
                COALESCE(MAX(global_sequence), 0)::BIGINT AS max_seq
         FROM chronos_events
         WHERE aggregate_type = $1
           AND aggregate_id = $2
           AND aggregate_version <= $3",
    )
    .bind(aggregate_type)
    .bind(aggregate_id)
    .bind(up_to_version)
    .fetch_one(&mut **tx)
    .await
    .map_err(map_sqlx_err("query compaction stats"))?;

    let count_i64: i64 = stats_row
        .try_get("cnt")
        .map_err(map_sqlx_err("read compaction cnt"))?;
    let max_seq_i64: i64 = stats_row
        .try_get("max_seq")
        .map_err(map_sqlx_err("read compaction max_seq"))?;

    let events_compacted_u64 = from_pg_i64(count_i64, "events_compacted")?;
    let events_compacted = usize::try_from(events_compacted_u64).unwrap_or(usize::MAX);
    let max_compacted_seq = from_pg_i64(max_seq_i64, "max_compacted_seq")?;

    Ok((events_compacted, max_compacted_seq))
}

async fn insert_compacted_checkpoint_in_tx(
    tx: &mut Transaction<'_, Postgres>,
    snapshot: &SnapshotRecord,
    max_compacted_seq: u64,
) -> Result<(), ChronosError> {
    let checkpoint_event_id = Uuid::now_v7();
    let snapshot_version_i64 = to_pg_i64(snapshot.version, "snapshot.version")?;
    let occurred_at = proto_to_datetime(snapshot.created_at);

    // Re-insert 1 single compacted checkpoint record at `max_compacted_seq` so:
    // - Already-caught-up projections (`checkpoint >= max_compacted_seq`) skip it.
    // - Newly built or rebuilt projections (`checkpoint == 0`) see the final state in 1 step!
    if max_compacted_seq > 0 {
        let max_seq_i64 = to_pg_i64(max_compacted_seq, "max_compacted_seq")?;
        sqlx::query(
            "INSERT INTO chronos_events (
                 global_sequence, event_id, aggregate_type, aggregate_id,
                 aggregate_version, event_type, schema_version, payload,
                 is_compacted, occurred_at, metadata
             )
             VALUES ($1, $2, $3, $4, $5, $6, 1, $7, TRUE, $8, NULL)",
        )
        .bind(max_seq_i64)
        .bind(checkpoint_event_id)
        .bind(&snapshot.aggregate_type)
        .bind(&snapshot.aggregate_id)
        .bind(snapshot_version_i64)
        .bind(&snapshot.state_type)
        .bind(&snapshot.payload)
        .bind(occurred_at)
        .execute(&mut **tx)
        .await
        .map_err(map_sqlx_err("insert compacted checkpoint event"))?;
    } else {
        sqlx::query("SELECT pg_advisory_xact_lock($1)")
            .bind(GLOBAL_SEQUENCE_LOCK_KEY)
            .execute(&mut **tx)
            .await
            .map_err(map_sqlx_err("acquire global sequence lock for compaction"))?;

        sqlx::query(
            "INSERT INTO chronos_events (
                 event_id, aggregate_type, aggregate_id,
                 aggregate_version, event_type, schema_version, payload,
                 is_compacted, occurred_at, metadata
             )
             VALUES ($1, $2, $3, $4, $5, 1, $6, TRUE, $7, NULL)",
        )
        .bind(checkpoint_event_id)
        .bind(&snapshot.aggregate_type)
        .bind(&snapshot.aggregate_id)
        .bind(snapshot_version_i64)
        .bind(&snapshot.state_type)
        .bind(&snapshot.payload)
        .bind(occurred_at)
        .execute(&mut **tx)
        .await
        .map_err(map_sqlx_err("insert compacted checkpoint event (new seq)"))?;
    }

    Ok(())
}

async fn fetch_snapshot_in_tx(
    tx: &mut Transaction<'_, Postgres>,
    aggregate_type: &str,
    aggregate_id: &str,
) -> Result<Option<SnapshotRecord>, ChronosError> {
    let snapshot_row = sqlx::query(
        "SELECT version, state_type, payload, is_terminal, created_at
         FROM chronos_snapshots
         WHERE aggregate_type = $1 AND aggregate_id = $2",
    )
    .bind(aggregate_type)
    .bind(aggregate_id)
    .fetch_optional(&mut **tx)
    .await
    .map_err(map_sqlx_err("select snapshot"))?;

    let Some(row) = snapshot_row else {
        return Ok(None);
    };

    let version_i64: i64 = row
        .try_get("version")
        .map_err(map_sqlx_err("read snapshot.version"))?;
    let state_type: String = row
        .try_get("state_type")
        .map_err(map_sqlx_err("read snapshot.state_type"))?;
    let payload: Vec<u8> = row
        .try_get("payload")
        .map_err(map_sqlx_err("read snapshot.payload"))?;
    let is_terminal: bool = row
        .try_get("is_terminal")
        .map_err(map_sqlx_err("read snapshot.is_terminal"))?;
    let created_at: DateTime<Utc> = row
        .try_get("created_at")
        .map_err(map_sqlx_err("read snapshot.created_at"))?;

    Ok(Some(SnapshotRecord {
        aggregate_type: aggregate_type.to_owned(),
        aggregate_id: aggregate_id.to_owned(),
        version: from_pg_i64(version_i64, "snapshot.version")?,
        state_type,
        payload,
        is_terminal,
        created_at: Some(datetime_to_proto(created_at)),
    }))
}

async fn upsert_snapshot(
    tx: &mut Transaction<'_, Postgres>,
    snapshot: &SnapshotRecord,
) -> Result<(), ChronosError> {
    let version_i64 = to_pg_i64(snapshot.version, "snapshot.version")?;
    let created_at = proto_to_datetime(snapshot.created_at);

    sqlx::query(
        "INSERT INTO chronos_snapshots (
             aggregate_type, aggregate_id, version, state_type,
             payload, is_terminal, created_at
         )
         VALUES ($1, $2, $3, $4, $5, $6, $7)
         ON CONFLICT (aggregate_type, aggregate_id)
         DO UPDATE SET
             version = EXCLUDED.version,
             state_type = EXCLUDED.state_type,
             payload = EXCLUDED.payload,
             is_terminal = EXCLUDED.is_terminal,
             created_at = EXCLUDED.created_at
         WHERE chronos_snapshots.version <= EXCLUDED.version",
    )
    .bind(&snapshot.aggregate_type)
    .bind(&snapshot.aggregate_id)
    .bind(version_i64)
    .bind(&snapshot.state_type)
    .bind(&snapshot.payload)
    .bind(snapshot.is_terminal)
    .bind(created_at)
    .execute(&mut **tx)
    .await
    .map_err(map_sqlx_err("upsert snapshot"))?;

    Ok(())
}

fn row_to_event_envelope(row: &sqlx::postgres::PgRow) -> Result<EventEnvelope, ChronosError> {
    let global_seq_i64: i64 = row
        .try_get("global_sequence")
        .map_err(map_sqlx_err("read event.global_sequence"))?;
    let event_id: Uuid = row
        .try_get("event_id")
        .map_err(map_sqlx_err("read event.event_id"))?;
    let aggregate_type: String = row
        .try_get("aggregate_type")
        .map_err(map_sqlx_err("read event.aggregate_type"))?;
    let aggregate_id: String = row
        .try_get("aggregate_id")
        .map_err(map_sqlx_err("read event.aggregate_id"))?;
    let aggregate_version_i64: i64 = row
        .try_get("aggregate_version")
        .map_err(map_sqlx_err("read event.aggregate_version"))?;
    let event_type: String = row
        .try_get("event_type")
        .map_err(map_sqlx_err("read event.event_type"))?;
    let schema_version_i32: i32 = row
        .try_get("schema_version")
        .map_err(map_sqlx_err("read event.schema_version"))?;
    let payload: Vec<u8> = row
        .try_get("payload")
        .map_err(map_sqlx_err("read event.payload"))?;
    let is_compacted: bool = row
        .try_get("is_compacted")
        .map_err(map_sqlx_err("read event.is_compacted"))?;
    let occurred_at: DateTime<Utc> = row
        .try_get("occurred_at")
        .map_err(map_sqlx_err("read event.occurred_at"))?;
    let metadata_bytes: Option<Vec<u8>> = row
        .try_get("metadata")
        .map_err(map_sqlx_err("read event.metadata"))?;

    Ok(EventEnvelope {
        event_id: event_id.to_string(),
        aggregate_type,
        aggregate_id,
        aggregate_version: from_pg_i64(aggregate_version_i64, "event.aggregate_version")?,
        global_sequence: from_pg_i64(global_seq_i64, "event.global_sequence")?,
        event_type,
        schema_version: from_pg_i32(schema_version_i32, "event.schema_version")?,
        payload,
        is_compacted,
        occurred_at: Some(datetime_to_proto(occurred_at)),
        metadata: decode_metadata(metadata_bytes.as_deref())?,
    })
}

fn row_to_outbox_envelope(row: &sqlx::postgres::PgRow) -> Result<OutboxEnvelope, ChronosError> {
    let message_id: Uuid = row
        .try_get("message_id")
        .map_err(map_sqlx_err("read outbox.message_id"))?;
    let topic: String = row
        .try_get("topic")
        .map_err(map_sqlx_err("read outbox.topic"))?;
    let partition_key: String = row
        .try_get("partition_key")
        .map_err(map_sqlx_err("read outbox.partition_key"))?;
    let cloudevent_bytes: Vec<u8> = row
        .try_get("cloudevent")
        .map_err(map_sqlx_err("read outbox.cloudevent"))?;

    let cloud_event: CloudEvent = decode_proto(&cloudevent_bytes)?;

    Ok(OutboxEnvelope {
        message_id: message_id.to_string(),
        topic,
        partition_key,
        event: Some(cloud_event),
    })
}
