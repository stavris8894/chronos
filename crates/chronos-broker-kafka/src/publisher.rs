//! Kafka / Redpanda [`BrokerPublisher`] implementation wrapping `rdkafka`'s
//! [`FutureProducer`] with CNCF `CloudEvents` v1.0 Protobuf serialization.

use std::time::Duration;

use async_trait::async_trait;
use chronos_core::broker::{BrokerPublisher, DeadLetterRecord};
use chronos_core::error::ChronosError;
use chronos_proto::encode_proto;
use chronos_proto::v1::OutboxEnvelope;
use rdkafka::ClientConfig;
use rdkafka::producer::{FutureProducer, FutureRecord};
use tracing::debug;

use crate::headers::{build_cloudevent_headers, build_dlq_headers, to_rdkafka_headers};

/// Configuration for [`KafkaPublisher`].
#[derive(Debug, Clone)]
pub struct KafkaPublisherConfig {
    /// Comma-separated Kafka/Redpanda bootstrap servers (e.g., `"localhost:19092"`).
    pub brokers: String,
    /// Kafka `client.id` for broker-side observability.
    pub client_id: String,
    /// Maximum duration to wait for broker delivery acknowledgment per message.
    pub delivery_timeout: Duration,
    /// Optional raw `librdkafka` key-value overrides (e.g., SASL/SSL settings).
    pub extra_config: Vec<(String, String)>,
}

impl KafkaPublisherConfig {
    /// Creates a new [`KafkaPublisherConfig`] pointing at `brokers`.
    #[must_use]
    pub fn new(brokers: impl Into<String>) -> Self {
        Self {
            brokers: brokers.into(),
            client_id: "chronos-producer".to_owned(),
            delivery_timeout: Duration::from_secs(5),
            extra_config: Vec::new(),
        }
    }

    /// Sets a custom Kafka `client.id`.
    #[must_use]
    pub fn client_id(mut self, client_id: impl Into<String>) -> Self {
        self.client_id = client_id.into();
        self
    }

    /// Sets the broker delivery acknowledgment timeout.
    #[must_use]
    pub const fn delivery_timeout(mut self, timeout: Duration) -> Self {
        self.delivery_timeout = timeout;
        self
    }

    /// Appends a raw `librdkafka` configuration key-value pair.
    #[must_use]
    pub fn set(mut self, key: impl Into<String>, value: impl Into<String>) -> Self {
        self.extra_config.push((key.into(), value.into()));
        self
    }
}

/// Kafka / Redpanda implementation of [`BrokerPublisher`].
///
/// Configured with `enable.idempotence = true` and `acks = all` by default so
/// retries inside `librdkafka` preserve strict in-partition FIFO ordering and
/// never duplicate messages within a broker session.
///
/// Ordering behavior per [`OutboxEnvelope`]:
/// - Non-empty `partition_key` -> sets the Kafka record key so all messages with
///   that key land on the exact same partition in strict order.
/// - Empty `partition_key` (`OrderingKey::Unordered`) -> omits the Kafka record key
///   (`NULL` key) so Kafka's partitioner distributes messages across all partitions.
#[derive(Clone)]
pub struct KafkaPublisher {
    producer: FutureProducer,
    delivery_timeout: Duration,
}

impl std::fmt::Debug for KafkaPublisher {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("KafkaPublisher")
            .field("delivery_timeout", &self.delivery_timeout)
            .finish_non_exhaustive()
    }
}

impl KafkaPublisher {
    /// Connects and creates a new [`KafkaPublisher`].
    pub fn new(config: &KafkaPublisherConfig) -> Result<Self, ChronosError> {
        let mut client_cfg = ClientConfig::new();
        client_cfg
            .set("bootstrap.servers", &config.brokers)
            .set("client.id", &config.client_id)
            .set("enable.idempotence", "true")
            .set("acks", "all")
            .set(
                "message.timeout.ms",
                config.delivery_timeout.as_millis().to_string(),
            );

        for (key, value) in &config.extra_config {
            client_cfg.set(key, value);
        }

        let producer: FutureProducer = client_cfg.create().map_err(|err| {
            ChronosError::Broker(format!("failed to create Kafka producer: {err}"))
        })?;

        Ok(Self {
            producer,
            delivery_timeout: config.delivery_timeout,
        })
    }
}

#[async_trait]
impl BrokerPublisher for KafkaPublisher {
    async fn publish(&self, envelope: &OutboxEnvelope) -> Result<(), ChronosError> {
        let event = envelope.event.as_ref().ok_or_else(|| {
            ChronosError::Broker(format!(
                "outbox envelope `{}` is missing CloudEvent payload",
                envelope.message_id
            ))
        })?;

        let payload = encode_proto(event);
        let header_pairs = build_cloudevent_headers(event);
        let headers = to_rdkafka_headers(&header_pairs);

        let mut record = FutureRecord::to(&envelope.topic)
            .payload(payload.as_ref())
            .headers(headers);

        if !envelope.partition_key.is_empty() {
            record = record.key(&envelope.partition_key);
        }

        let delivery = self
            .producer
            .send(record, self.delivery_timeout)
            .await
            .map_err(|(err, _)| {
                ChronosError::Broker(format!(
                    "failed to publish message `{}` to topic `{}`: {err}",
                    envelope.message_id, envelope.topic
                ))
            })?;

        debug!(
            message_id = envelope.message_id,
            topic = envelope.topic,
            partition_key = if envelope.partition_key.is_empty() {
                "<unordered>"
            } else {
                envelope.partition_key.as_str()
            },
            partition = delivery.partition,
            offset = delivery.offset,
            "published CloudEvent to Kafka"
        );

        Ok(())
    }

    async fn publish_dlq(&self, record: &DeadLetterRecord) -> Result<(), ChronosError> {
        let payload = encode_proto(&record.event);
        let header_pairs = build_dlq_headers(record);
        let headers = to_rdkafka_headers(&header_pairs);

        let mut kafka_record = FutureRecord::to(&record.dlq_topic)
            .payload(payload.as_ref())
            .headers(headers);

        if let Some(key) = &record.partition_key
            && !key.is_empty()
        {
            kafka_record = kafka_record.key(key);
        }

        let delivery = self
            .producer
            .send(kafka_record, self.delivery_timeout)
            .await
            .map_err(|(err, _)| {
                ChronosError::Broker(format!(
                    "failed to publish DLQ message `{}` to `{}`: {err}",
                    record.event.id, record.dlq_topic
                ))
            })?;

        debug!(
            message_id = record.event.id,
            dlq_topic = record.dlq_topic,
            partition = delivery.partition,
            offset = delivery.offset,
            attempts = record.attempts,
            "published DeadLetterRecord to Kafka DLQ"
        );

        Ok(())
    }
}
