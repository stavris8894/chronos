//! Broker-agnostic messaging abstractions:
//! - [`BrokerPublisher`] for publishing `CloudEvents` v1.0 outbox messages & Dead Letter Records
//! - [`OutboxRelay`] background worker (`pending_outbox` -> broker -> `mark_outbox_published`)
//! - [`InboxStore`] for idempotent at-least-once message deduplication
//! - [`MessageHandler`], [`RetryPolicy`], and [`ConsumerProcessor`] with exponential backoff
//!   and Dead Letter Queue (DLQ) routing

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use chronos_proto::cloudevents::v1::CloudEvent;
use chronos_proto::v1::OutboxEnvelope;
use tokio::sync::watch;
use tokio::time::{MissedTickBehavior, interval, sleep};
use tracing::{debug, error, info, warn};

use crate::error::ChronosError;
use crate::store::EventStore;

/// Publishes external integration events (wrapped in CNCF `CloudEvents` v1.0)
/// and Dead Letter Records to a message broker such as Kafka / Redpanda.
#[async_trait]
pub trait BrokerPublisher: Send + Sync {
    /// Publishes an [`OutboxEnvelope`] to its target topic and partition key.
    async fn publish(&self, envelope: &OutboxEnvelope) -> Result<(), ChronosError>;

    /// Publishes a permanently failed message to its Dead Letter Queue (DLQ) topic.
    async fn publish_dlq(&self, record: &DeadLetterRecord) -> Result<(), ChronosError>;
}

/// Persists processed `message_id`s per `consumer_group` for idempotent at-least-once
/// message consumption (the **Transactional Inbox** pattern).
#[async_trait]
pub trait InboxStore: Send + Sync {
    /// Returns `true` if `message_id` has already been processed by `consumer_group`.
    async fn has_processed(
        &self,
        consumer_group: &str,
        message_id: &str,
    ) -> Result<bool, ChronosError>;

    /// Marks `message_id` as processed by `consumer_group`.
    ///
    /// Returns `Ok(true)` if newly recorded, or `Ok(false)` if it was already recorded
    /// (idempotent upsert).
    async fn mark_processed(
        &self,
        consumer_group: &str,
        message_id: &str,
    ) -> Result<bool, ChronosError>;
}

/// Incoming external integration event received from a message broker.
#[derive(Debug, Clone)]
pub struct IncomingMessage {
    /// Source broker topic.
    pub topic: String,
    /// Partition index (for diagnostics & DLQ metadata).
    pub partition: i32,
    /// Offset within the partition.
    pub offset: i64,
    /// Optional partition key.
    pub key: Option<String>,
    /// Decoded CNCF `CloudEvents` v1.0 envelope.
    pub event: CloudEvent,
}

/// Diagnostic wrapper sent to a Dead Letter Queue (DLQ) topic when a consumer
/// exhausts retries or encounters a non-retryable error.
#[derive(Debug, Clone)]
pub struct DeadLetterRecord {
    /// Target DLQ topic name (e.g., `"orders.events.v1.dlq"`).
    pub dlq_topic: String,
    /// Original topic where the message was consumed.
    pub original_topic: String,
    /// Original partition number.
    pub original_partition: i32,
    /// Original offset.
    pub original_offset: i64,
    /// Optional partition key preserved from the original record.
    pub partition_key: Option<String>,
    /// Consumer group that failed to process this message.
    pub consumer_group: String,
    /// Human-readable error message from the last failed attempt.
    pub error_reason: String,
    /// Total number of attempts made before routing to the DLQ.
    pub attempts: u32,
    /// The original `CloudEvent` payload and context attributes.
    pub event: CloudEvent,
}

/// Error returned by a [`MessageHandler`] distinguishing transient (retryable)
/// failures from permanent (immediately dead-lettered) failures.
#[derive(Debug, Clone)]
pub enum HandlerError {
    /// Transient failure (e.g., temporary DB/network hiccup) — eligible for retry with backoff.
    Retryable(String),
    /// Permanent failure (e.g., invalid schema or impossible business state) — route to DLQ immediately.
    Permanent(String),
}

impl HandlerError {
    /// Creates a retryable handler error from any displayable error.
    pub fn retryable(err: impl std::fmt::Display) -> Self {
        Self::Retryable(err.to_string())
    }

    /// Creates a permanent handler error from any displayable error.
    pub fn permanent(err: impl std::fmt::Display) -> Self {
        Self::Permanent(err.to_string())
    }

    /// Returns `true` if this error should be retried.
    #[must_use]
    pub const fn is_retryable(&self) -> bool {
        matches!(self, Self::Retryable(_))
    }

    /// Returns the underlying error message.
    #[must_use]
    pub fn message(&self) -> &str {
        match self {
            Self::Retryable(msg) | Self::Permanent(msg) => msg,
        }
    }
}

impl std::fmt::Display for HandlerError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Retryable(msg) => write!(f, "retryable handler error: {msg}"),
            Self::Permanent(msg) => write!(f, "permanent handler error: {msg}"),
        }
    }
}

impl std::error::Error for HandlerError {}

/// Application-level consumer for incoming external `CloudEvents`.
#[async_trait]
pub trait MessageHandler: Send + Sync {
    /// Processes a single incoming `CloudEvent` message.
    async fn handle(&self, message: &IncomingMessage) -> Result<(), HandlerError>;
}

/// Configuration for exponential-backoff retries before routing to a DLQ.
#[derive(Debug, Clone)]
pub struct RetryPolicy {
    /// Maximum number of *retry* attempts after the initial attempt fails
    /// (e.g., `3` means up to `4` total attempts).
    pub max_retries: u32,
    /// Delay before the first retry.
    pub initial_backoff: Duration,
    /// Upper cap on the backoff delay.
    pub max_backoff: Duration,
    /// Suffix appended to the original topic to form the DLQ topic name
    /// (e.g., `".dlq"` turns `"orders.events.v1"` into `"orders.events.v1.dlq"`).
    pub dlq_topic_suffix: String,
}

impl Default for RetryPolicy {
    fn default() -> Self {
        Self {
            max_retries: 3,
            initial_backoff: Duration::from_millis(200),
            max_backoff: Duration::from_secs(10),
            dlq_topic_suffix: ".dlq".to_owned(),
        }
    }
}

impl RetryPolicy {
    /// Computes the exponential backoff delay for 0-based retry index `retry_index`
    /// (`initial_backoff * 2^retry_index`, clamped at `max_backoff`).
    #[must_use]
    pub fn backoff_for_retry(&self, retry_index: u32) -> Duration {
        let shift = retry_index.min(30);
        let factor = 1_u32.checked_shl(shift).unwrap_or(u32::MAX);
        self.initial_backoff
            .saturating_mul(factor)
            .min(self.max_backoff)
    }

    /// Computes the DLQ topic name for `original_topic`.
    #[must_use]
    pub fn dlq_topic_for(&self, original_topic: &str) -> String {
        format!("{original_topic}{}", self.dlq_topic_suffix)
    }
}

/// Result of processing an [`IncomingMessage`] through [`ConsumerProcessor`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ProcessingOutcome {
    /// Message was processed successfully and recorded in the [`InboxStore`].
    Processed {
        /// Total attempts taken (`1` on first-try success).
        attempts: u32,
    },
    /// Message was already recorded in the [`InboxStore`] and safely skipped.
    DuplicateSkipped,
    /// Message failed permanently or exhausted retries and was routed to the DLQ.
    DeadLettered {
        /// Target DLQ topic where the record was published.
        dlq_topic: String,
        /// Total attempts made before routing to the DLQ.
        attempts: u32,
    },
}

/// Orchestrates idempotent consumer execution:
/// 1. Check [`InboxStore`] for duplicates
/// 2. Execute [`MessageHandler`] with exponential backoff retries
/// 3. Record `message_id` in [`InboxStore`] on success
/// 4. Publish [`DeadLetterRecord`] to DLQ if permanent or retries exhausted
pub struct ConsumerProcessor<H, I, P> {
    consumer_group: String,
    handler: Arc<H>,
    inbox: Arc<I>,
    dlq_publisher: Arc<P>,
    retry_policy: RetryPolicy,
}

impl<H, I, P> std::fmt::Debug for ConsumerProcessor<H, I, P> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ConsumerProcessor")
            .field("consumer_group", &self.consumer_group)
            .field("retry_policy", &self.retry_policy)
            .finish_non_exhaustive()
    }
}

impl<H, I, P> ConsumerProcessor<H, I, P>
where
    H: MessageHandler,
    I: InboxStore,
    P: BrokerPublisher,
{
    /// Creates a new [`ConsumerProcessor`] for `consumer_group`.
    #[must_use]
    pub fn new(
        consumer_group: impl Into<String>,
        handler: Arc<H>,
        inbox: Arc<I>,
        dlq_publisher: Arc<P>,
        retry_policy: RetryPolicy,
    ) -> Self {
        Self {
            consumer_group: consumer_group.into(),
            handler,
            inbox,
            dlq_publisher,
            retry_policy,
        }
    }

    /// Returns the consumer group name owned by this processor.
    #[must_use]
    pub fn consumer_group(&self) -> &str {
        &self.consumer_group
    }

    /// Processes a single incoming message with Inbox deduplication, exponential
    /// backoff retries, and DLQ routing.
    ///
    /// Returns `Ok(ProcessingOutcome)` whenever it is safe for the broker consumer
    /// to commit the message offset (`Processed`, `DuplicateSkipped`, or `DeadLettered`).
    /// Returns `Err(ChronosError)` only if infrastructure (Inbox or DLQ publish) itself fails.
    pub async fn process(
        &self,
        message: &IncomingMessage,
    ) -> Result<ProcessingOutcome, ChronosError> {
        let message_id = &message.event.id;

        if self
            .inbox
            .has_processed(&self.consumer_group, message_id)
            .await?
        {
            debug!(
                consumer_group = self.consumer_group,
                message_id,
                topic = message.topic,
                "skipping already-processed message (inbox hit)"
            );
            return Ok(ProcessingOutcome::DuplicateSkipped);
        }

        let mut attempts: u32 = 0;
        let last_error: HandlerError = loop {
            attempts += 1;
            match self.handler.handle(message).await {
                Ok(()) => {
                    self.inbox
                        .mark_processed(&self.consumer_group, message_id)
                        .await?;
                    debug!(
                        consumer_group = self.consumer_group,
                        message_id, attempts, "message processed and recorded in inbox"
                    );
                    return Ok(ProcessingOutcome::Processed { attempts });
                }
                Err(err) => {
                    let retry_index = attempts - 1;
                    if err.is_retryable() && retry_index < self.retry_policy.max_retries {
                        let delay = self.retry_policy.backoff_for_retry(retry_index);
                        warn!(
                            consumer_group = self.consumer_group,
                            message_id,
                            attempt = attempts,
                            max_retries = self.retry_policy.max_retries,
                            backoff_ms = delay.as_millis(),
                            error = %err,
                            "transient handler error; backing off before retry"
                        );
                        sleep(delay).await;
                    } else {
                        break err;
                    }
                }
            }
        };

        let dlq_topic = self.retry_policy.dlq_topic_for(&message.topic);
        let record = DeadLetterRecord {
            dlq_topic: dlq_topic.clone(),
            original_topic: message.topic.clone(),
            original_partition: message.partition,
            original_offset: message.offset,
            partition_key: message.key.clone(),
            consumer_group: self.consumer_group.clone(),
            error_reason: last_error.message().to_owned(),
            attempts,
            event: message.event.clone(),
        };

        error!(
            consumer_group = self.consumer_group,
            message_id,
            dlq_topic,
            attempts,
            error = %last_error,
            "routing failed message to Dead Letter Queue"
        );

        self.dlq_publisher.publish_dlq(&record).await?;
        self.inbox
            .mark_processed(&self.consumer_group, message_id)
            .await?;

        Ok(ProcessingOutcome::DeadLettered {
            dlq_topic,
            attempts,
        })
    }
}

/// Configuration for the background [`OutboxRelay`] worker.
#[derive(Debug, Clone)]
pub struct OutboxRelayConfig {
    /// Maximum outbox rows fetched and published per relay batch.
    pub batch_size: usize,
    /// Polling interval when no pending outbox messages remain.
    pub poll_interval: Duration,
    /// Backoff delay after a transient store or broker error.
    pub error_backoff: Duration,
}

impl Default for OutboxRelayConfig {
    fn default() -> Self {
        Self {
            batch_size: 100,
            poll_interval: Duration::from_millis(250),
            error_backoff: Duration::from_secs(1),
        }
    }
}

/// Polls unpublished [`OutboxEnvelope`]s from an [`EventStore`], publishes them
/// to a [`BrokerPublisher`] (wrapped in CNCF `CloudEvents` v1.0), and marks them
/// published for at-least-once external event delivery.
pub struct OutboxRelay<S, P> {
    store: Arc<S>,
    publisher: Arc<P>,
    config: OutboxRelayConfig,
}

impl<S, P> std::fmt::Debug for OutboxRelay<S, P> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("OutboxRelay")
            .field("config", &self.config)
            .finish_non_exhaustive()
    }
}

impl<S, P> OutboxRelay<S, P>
where
    S: EventStore,
    P: BrokerPublisher,
{
    /// Creates a new [`OutboxRelay`] with default configuration.
    #[must_use]
    pub fn new(store: Arc<S>, publisher: Arc<P>) -> Self {
        Self::with_config(store, publisher, OutboxRelayConfig::default())
    }

    /// Creates a new [`OutboxRelay`] with custom configuration.
    #[must_use]
    pub fn with_config(store: Arc<S>, publisher: Arc<P>, config: OutboxRelayConfig) -> Self {
        Self {
            store,
            publisher,
            config,
        }
    }

    /// Relays up to `batch_size` unpublished outbox messages once, returning the
    /// number of messages published and marked as published.
    ///
    /// If publishing fails mid-batch, any messages already acknowledged by the broker
    /// are still marked published before returning the error so duplicate publishes
    /// are minimized.
    pub async fn relay_once(&self) -> Result<usize, ChronosError> {
        let pending = self.store.pending_outbox(self.config.batch_size).await?;
        if pending.is_empty() {
            return Ok(0);
        }

        let mut published_ids = Vec::with_capacity(pending.len());
        let mut publish_err: Option<ChronosError> = None;

        for envelope in &pending {
            match self.publisher.publish(envelope).await {
                Ok(()) => published_ids.push(envelope.message_id.clone()),
                Err(err) => {
                    publish_err = Some(err);
                    break;
                }
            }
        }

        let count = published_ids.len();
        if !published_ids.is_empty() {
            self.store.mark_outbox_published(&published_ids).await?;
            debug!(published = count, "outbox relay published batch");
        }

        if let Some(err) = publish_err {
            return Err(err);
        }

        Ok(count)
    }

    /// Drains all currently pending outbox messages until none remain.
    pub async fn drain(&self) -> Result<usize, ChronosError> {
        let mut total = 0;
        loop {
            let relayed = self.relay_once().await?;
            total += relayed;
            if relayed == 0 {
                return Ok(total);
            }
        }
    }

    /// Runs the background relay loop until `shutdown` sends `true` (or sender drops).
    pub async fn run(&self, mut shutdown: watch::Receiver<bool>) -> Result<(), ChronosError> {
        info!(
            batch_size = self.config.batch_size,
            poll_interval_ms = self.config.poll_interval.as_millis(),
            "outbox relay worker started"
        );

        let mut ticker = interval(self.config.poll_interval);
        ticker.set_missed_tick_behavior(MissedTickBehavior::Delay);

        loop {
            if *shutdown.borrow() {
                break;
            }

            match self.drain().await {
                Ok(_) => {}
                Err(err) => {
                    warn!(error = %err, "outbox relay encountered error; backing off");
                    tokio::select! {
                        changed = shutdown.changed() => {
                            if changed.is_err() || *shutdown.borrow() {
                                break;
                            }
                        }
                        () = sleep(self.config.error_backoff) => {}
                    }
                    continue;
                }
            }

            tokio::select! {
                changed = shutdown.changed() => {
                    if changed.is_err() || *shutdown.borrow() {
                        break;
                    }
                }
                _ = ticker.tick() => {}
            }
        }

        info!("outbox relay worker stopped cleanly");
        Ok(())
    }
}
