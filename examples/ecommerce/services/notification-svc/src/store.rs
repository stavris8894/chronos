//! Storage for dispatched customer notifications (PostgreSQL `notification_db`
//! in production/Docker, or in-memory for standalone unit tests).

use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use chronos_core::error::ChronosError;
use ecommerce_contracts::notification::v1::NotificationRecord;
use sqlx::{PgPool, Row as _};

const INIT_NOTIFICATIONS_SQL: &str = "
CREATE TABLE IF NOT EXISTS notifications (
    notification_id TEXT PRIMARY KEY,
    order_id        TEXT NOT NULL,
    customer_id     TEXT NOT NULL,
    status          TEXT NOT NULL,
    message         TEXT NOT NULL,
    ce_id           TEXT NOT NULL UNIQUE,
    topic           TEXT NOT NULL,
    partition_id    INTEGER NOT NULL,
    kafka_offset    BIGINT NOT NULL,
    sent_at         TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE INDEX IF NOT EXISTS idx_notifications_customer ON notifications (customer_id, sent_at DESC);
";

/// Persistence interface for notifications dispatched by `notification-svc`.
#[async_trait]
pub trait NotificationStore: Send + Sync {
    /// Saves a dispatched [`NotificationRecord`] (idempotent on `ce_id`).
    async fn save(&self, record: NotificationRecord) -> Result<(), ChronosError>;

    /// Lists dispatched notifications, optionally filtered by `customer_id`.
    async fn list(
        &self,
        customer_id: Option<&str>,
    ) -> Result<Vec<NotificationRecord>, ChronosError>;
}

/// PostgreSQL-backed [`NotificationStore`] living inside `notification_db`.
#[derive(Debug, Clone)]
pub struct PgNotificationStore {
    pool: PgPool,
}

impl PgNotificationStore {
    /// Creates a new [`PgNotificationStore`] backed by `pool`.
    #[must_use]
    pub const fn new(pool: PgPool) -> Self {
        Self { pool }
    }

    /// Creates the `notifications` table if it does not already exist.
    pub async fn init_schema(&self) -> Result<(), ChronosError> {
        sqlx::raw_sql(INIT_NOTIFICATIONS_SQL)
            .execute(&self.pool)
            .await
            .map_err(|e| ChronosError::Store(format!("init notifications schema: {e}")))?;
        Ok(())
    }
}

#[async_trait]
impl NotificationStore for PgNotificationStore {
    async fn save(&self, record: NotificationRecord) -> Result<(), ChronosError> {
        sqlx::query(
            "INSERT INTO notifications
                (notification_id, order_id, customer_id, status, message, ce_id, topic, partition_id, kafka_offset)
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)
             ON CONFLICT (ce_id) DO NOTHING",
        )
        .bind(&record.notification_id)
        .bind(&record.order_id)
        .bind(&record.customer_id)
        .bind(&record.status)
        .bind(&record.message)
        .bind(&record.ce_id)
        .bind(&record.topic)
        .bind(record.partition)
        .bind(record.offset)
        .execute(&self.pool)
        .await
        .map_err(|e| ChronosError::Store(format!("insert notification: {e}")))?;
        Ok(())
    }

    async fn list(
        &self,
        customer_id: Option<&str>,
    ) -> Result<Vec<NotificationRecord>, ChronosError> {
        let rows = if let Some(cid) = customer_id.filter(|s| !s.is_empty()) {
            sqlx::query(
                "SELECT notification_id, order_id, customer_id, status, message, ce_id,
                        topic, partition_id, kafka_offset,
                        to_char(sent_at AT TIME ZONE 'UTC', 'YYYY-MM-DD\"T\"HH24:MI:SS\"Z\"') AS sent_at
                 FROM notifications
                 WHERE customer_id = $1
                 ORDER BY sent_at DESC",
            )
            .bind(cid)
            .fetch_all(&self.pool)
            .await
        } else {
            sqlx::query(
                "SELECT notification_id, order_id, customer_id, status, message, ce_id,
                        topic, partition_id, kafka_offset,
                        to_char(sent_at AT TIME ZONE 'UTC', 'YYYY-MM-DD\"T\"HH24:MI:SS\"Z\"') AS sent_at
                 FROM notifications
                 ORDER BY sent_at DESC",
            )
            .fetch_all(&self.pool)
            .await
        }
        .map_err(|e| ChronosError::Store(format!("list notifications: {e}")))?;

        Ok(rows
            .into_iter()
            .map(|r| NotificationRecord {
                notification_id: r.get("notification_id"),
                order_id: r.get("order_id"),
                customer_id: r.get("customer_id"),
                status: r.get("status"),
                message: r.get("message"),
                ce_id: r.get("ce_id"),
                topic: r.get("topic"),
                partition: r.get("partition_id"),
                offset: r.get("kafka_offset"),
                sent_at: r.get("sent_at"),
            })
            .collect())
    }
}

/// In-memory [`NotificationStore`] for unit & E2E tests.
#[derive(Debug, Default, Clone)]
pub struct InMemoryNotificationStore {
    records: Arc<Mutex<Vec<NotificationRecord>>>,
}

impl InMemoryNotificationStore {
    /// Creates an empty [`InMemoryNotificationStore`].
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }
}

#[async_trait]
impl NotificationStore for InMemoryNotificationStore {
    async fn save(&self, record: NotificationRecord) -> Result<(), ChronosError> {
        if let Ok(mut guard) = self.records.lock()
            && !guard.iter().any(|r| r.ce_id == record.ce_id)
        {
            guard.push(record);
        }
        Ok(())
    }

    async fn list(
        &self,
        customer_id: Option<&str>,
    ) -> Result<Vec<NotificationRecord>, ChronosError> {
        let guard = self
            .records
            .lock()
            .map_err(|e| ChronosError::Store(format!("lock notifications: {e}")))?;
        Ok(guard
            .iter()
            .rev()
            .filter(|r| customer_id.is_none_or(|c| c.is_empty() || r.customer_id == c))
            .cloned()
            .collect())
    }
}
