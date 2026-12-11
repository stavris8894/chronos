//! Kafka / Redpanda consumer-group worker wrapping `rdkafka`'s [`StreamConsumer`]
//! with manual offset commits, CNCF `CloudEvents` v1.0 decoding, Inbox
//! deduplication, exponential backoff retries, and DLQ routing.

use std::sync::Arc;
use std::time::Duration;

use chronos_core::broker::{
    BrokerPublisher, ConsumerProcessor, DeadLetterRecord, InboxStore, IncomingMessage,
    MessageHandler,
};
use chronos_core::error::ChronosError;
use chronos_proto::cloudevents::CloudEventBuilder;
use chronos_proto::cloudevents::v1::{CloudEvent, cloud_event};
use chronos_proto::{decode_proto, now_timestamp};
use rdkafka::ClientConfig;
use rdkafka::consumer::{CommitMode, Consumer, StreamConsumer};
use rdkafka::message::{BorrowedMessage, Message as KafkaMessage};
use tokio::sync::watch;
use tokio::time::sleep;
use tracing::{debug, error, info, warn};

/// Configuration for [`KafkaConsumerWorker`].
#[derive(Debug, Clone)]
pub struct KafkaConsumerConfig {
    /// Comma-separated Kafka/Redpanda bootstrap servers (e.g., `"localhost:19092"`).
    pub brokers: String,
    /// Kafka consumer group ID (also used as the [`InboxStore`] namespace).
    pub group_id: String,
    /// Topics to subscribe to.
    pub topics: Vec<String>,
    /// Initial offset behavior when no committed offset exists (`"earliest"` or `"latest"`).
    pub auto_offset_reset: String,
    /// Backoff delay after transient Kafka poll/infrastructure errors.
    pub error_backoff: Duration,
    /// Optional raw `librdkafka` key-value overrides (e.g., SASL/SSL settings).
    pub extra_config: Vec<(String, String)>,
}

impl KafkaConsumerConfig {
    /// Creates a new [`KafkaConsumerConfig`].
    #[must_use]
    pub fn new(
        brokers: impl Into<String>,
        group_id: impl Into<String>,
        topics: Vec<String>,
    ) -> Self {
        Self {
            brokers: brokers.into(),
            group_id: group_id.into(),
            topics,
            auto_offset_reset: "earliest".to_owned(),
            error_backoff: Duration::from_millis(500),
            extra_config: Vec::new(),
        }
    }

    /// Sets `auto.offset.reset` (`"earliest"` or `"latest"`).
    #[must_use]
    pub fn auto_offset_reset(mut self, policy: impl Into<String>) -> Self {
        self.auto_offset_reset = policy.into();
        self
    }

    /// Appends a raw `librdkafka` configuration key-value pair.
    #[must_use]
    pub fn set(mut self, key: impl Into<String>, value: impl Into<String>) -> Self {
        self.extra_config.push((key.into(), value.into()));
        self
    }
}

/// Kafka consumer-group worker that decodes CNCF `CloudEvents` v1.0 messages,
/// delegates them to [`ConsumerProcessor`] (Inbox dedup + retries + DLQ), and
/// commits Kafka offsets **only** after safe processing or DLQ routing.
pub struct KafkaConsumerWorker<H, I, P> {
    consumer: StreamConsumer,
    processor: Arc<ConsumerProcessor<H, I, P>>,
    dlq_publisher: Arc<P>,
    dlq_topic_suffix: String,
    topics: Vec<String>,
    error_backoff: Duration,
}

impl<H, I, P> std::fmt::Debug for KafkaConsumerWorker<H, I, P> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("KafkaConsumerWorker")
            .field("topics", &self.topics)
            .field("dlq_topic_suffix", &self.dlq_topic_suffix)
            .field("error_backoff", &self.error_backoff)
            .finish_non_exhaustive()
    }
}

impl<H, I, P> KafkaConsumerWorker<H, I, P>
where
    H: MessageHandler,
    I: InboxStore,
    P: BrokerPublisher,
{
    /// Creates and configures a [`KafkaConsumerWorker`] with `enable.auto.commit = false`.
    pub fn new(
        config: &KafkaConsumerConfig,
        processor: Arc<ConsumerProcessor<H, I, P>>,
        dlq_publisher: Arc<P>,
        dlq_topic_suffix: impl Into<String>,
    ) -> Result<Self, ChronosError> {
        let mut client_cfg = ClientConfig::new();
        client_cfg
            .set("bootstrap.servers", &config.brokers)
            .set("group.id", &config.group_id)
            .set("enable.auto.commit", "false")
            .set("auto.offset.reset", &config.auto_offset_reset)
            .set("session.timeout.ms", "6000");

        for (key, value) in &config.extra_config {
            client_cfg.set(key, value);
        }

        let consumer: StreamConsumer = client_cfg.create().map_err(|err| {
            ChronosError::Broker(format!("failed to create Kafka consumer: {err}"))
        })?;

        Ok(Self {
            consumer,
            processor,
            dlq_publisher,
            dlq_topic_suffix: dlq_topic_suffix.into(),
            topics: config.topics.clone(),
            error_backoff: config.error_backoff,
        })
    }

    /// Subscribes to the configured topics and processes incoming `CloudEvents`
    /// until `shutdown` sends `true` (or the sender is dropped).
    pub async fn run(&self, mut shutdown: watch::Receiver<bool>) -> Result<(), ChronosError> {
        let topic_refs: Vec<&str> = self.topics.iter().map(String::as_str).collect();
        self.consumer.subscribe(&topic_refs).map_err(|err| {
            ChronosError::Broker(format!(
                "failed to subscribe to topics {topic_refs:?}: {err}"
            ))
        })?;

        info!(
            consumer_group = self.processor.consumer_group(),
            topics = ?self.topics,
            "Kafka consumer worker started"
        );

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
                recv_res = self.consumer.recv() => {
                    match recv_res {
                        Ok(msg) => {
                            self.handle_borrowed_message(&msg).await;
                        }
                        Err(err) => {
                            warn!(error = %err, "Kafka consumer recv error; backing off");
                            tokio::select! {
                                changed = shutdown.changed() => {
                                    if changed.is_err() || *shutdown.borrow() {
                                        break;
                                    }
                                }
                                () = sleep(self.error_backoff) => {}
                            }
                        }
                    }
                }
            }
        }

        info!(
            consumer_group = self.processor.consumer_group(),
            "Kafka consumer worker stopped cleanly"
        );
        Ok(())
    }

    async fn handle_borrowed_message(&self, msg: &BorrowedMessage<'_>) {
        let topic = msg.topic().to_owned();
        let partition = msg.partition();
        let offset = msg.offset();
        let key = msg
            .key()
            .map(|bytes| String::from_utf8_lossy(bytes).into_owned());

        let Some(raw_payload) = msg.payload() else {
            warn!(
                topic,
                partition, offset, "skipping empty Kafka tombstone message"
            );
            self.commit_offset(msg);
            return;
        };

        let event: CloudEvent = match decode_proto(raw_payload) {
            Ok(ev) => ev,
            Err(decode_err) => {
                // Route undecodable poison-pill bytes straight to DLQ so the partition
                // never stalls indefinitely.
                error!(
                    topic,
                    partition,
                    offset,
                    error = %decode_err,
                    "failed to decode CloudEvent protobuf; routing poison pill to DLQ"
                );
                let mut fallback_ce = CloudEventBuilder::new(
                    format!("kafka:{topic}:{partition}:{offset}"),
                    "chronos://kafka-consumer",
                    "chronos.v1.UndecodablePayload",
                )
                .time(now_timestamp())
                .build();
                fallback_ce.data = Some(cloud_event::Data::BinaryData(raw_payload.to_vec()));

                let dlq_record = DeadLetterRecord {
                    dlq_topic: format!("{topic}{}", self.dlq_topic_suffix),
                    original_topic: topic,
                    original_partition: partition,
                    original_offset: offset,
                    partition_key: key,
                    consumer_group: self.processor.consumer_group().to_owned(),
                    error_reason: decode_err.to_string(),
                    attempts: 1,
                    event: fallback_ce,
                };

                if let Err(dlq_err) = self.dlq_publisher.publish_dlq(&dlq_record).await {
                    error!(
                        error = %dlq_err,
                        "failed to publish poison pill to DLQ; leaving offset uncommitted"
                    );
                    return;
                }
                self.commit_offset(msg);
                return;
            }
        };

        let incoming = IncomingMessage {
            topic,
            partition,
            offset,
            key,
            event,
        };

        match self.processor.process(&incoming).await {
            Ok(outcome) => {
                debug!(?outcome, offset, "committing Kafka offset after processing");
                self.commit_offset(msg);
            }
            Err(err) => {
                error!(
                    error = %err,
                    topic = incoming.topic,
                    partition,
                    offset,
                    "infrastructure error during message processing; offset NOT committed"
                );
            }
        }
    }

    fn commit_offset(&self, msg: &BorrowedMessage<'_>) {
        if let Err(err) = self.consumer.commit_message(msg, CommitMode::Async) {
            warn!(error = %err, "failed to commit Kafka offset");
        }
    }
}
