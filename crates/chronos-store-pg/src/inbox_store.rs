//! PostgreSQL [`InboxStore`] implementation for idempotent at-least-once
//! Kafka/MQ message consumption (the **Transactional Inbox** pattern).

use async_trait::async_trait;
use chronos_core::broker::InboxStore;
use chronos_core::error::ChronosError;
use sqlx::PgPool;

use crate::convert::map_sqlx_err;

/// PostgreSQL-backed [`InboxStore`] persisting processed `(consumer_group, message_id)`
/// pairs in the `chronos_inbox` table.
#[derive(Debug, Clone)]
pub struct PgInboxStore {
    pool: PgPool,
}

impl PgInboxStore {
    /// Creates a new [`PgInboxStore`] backed by `pool`.
    #[must_use]
    pub fn new(pool: PgPool) -> Self {
        Self { pool }
    }

    /// Returns a reference to the underlying [`PgPool`].
    #[must_use]
    pub fn pool(&self) -> &PgPool {
        &self.pool
    }
}

#[async_trait]
impl InboxStore for PgInboxStore {
    async fn has_processed(
        &self,
        consumer_group: &str,
        message_id: &str,
    ) -> Result<bool, ChronosError> {
        let exists: bool = sqlx::query_scalar(
            "SELECT EXISTS(
                 SELECT 1
                 FROM chronos_inbox
                 WHERE consumer_group = $1 AND message_id = $2
             )",
        )
        .bind(consumer_group)
        .bind(message_id)
        .fetch_one(&self.pool)
        .await
        .map_err(map_sqlx_err("inbox has_processed"))?;

        Ok(exists)
    }

    async fn mark_processed(
        &self,
        consumer_group: &str,
        message_id: &str,
    ) -> Result<bool, ChronosError> {
        let res = sqlx::query(
            "INSERT INTO chronos_inbox (consumer_group, message_id, processed_at)
             VALUES ($1, $2, NOW())
             ON CONFLICT (consumer_group, message_id) DO NOTHING",
        )
        .bind(consumer_group)
        .bind(message_id)
        .execute(&self.pool)
        .await
        .map_err(map_sqlx_err("inbox mark_processed"))?;

        Ok(res.rows_affected() > 0)
    }
}
