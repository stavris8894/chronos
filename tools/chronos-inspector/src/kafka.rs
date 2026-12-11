//! Dynamic Kafka / Redpanda topic discovery, partition watermark inspection,
//! consumer group inspection, DLQ replay, and generic CNCF `CloudEvents` v1.0
//! stream observer for **Chronos Flow Inspector**.
//!
//! Periodically queries broker metadata to discover all non-internal topics and
//! their partition counts, dynamically subscribes to newly created topics, and
//! decodes any `CloudEvent` (or raw JSON/UTF-8) message without requiring any
//! domain-specific Protobuf schemas.

use std::collections::BTreeSet;
use std::time::{Duration, Instant};

use chrono::{DateTime, Utc};
use chronos_proto::cloudevents::v1::{
    CloudEvent, cloud_event,
    cloud_event::{CloudEventAttributeValue, cloud_event_attribute_value::Attr},
};
use chronos_proto::cloudevents::{
    ATTR_CORRELATION_ID, ATTR_DATACONTENTTYPE, ATTR_PARTITION_KEY, ATTR_SUBJECT, ATTR_TRACEPARENT,
    CloudEventBuilder, attr_str,
};
use chronos_proto::v1::EventMetadata;
use chronos_proto::{decode_proto, encode_proto, now_timestamp};
use rdkafka::consumer::{BaseConsumer, Consumer, StreamConsumer};
use rdkafka::message::{BorrowedMessage, Header, Headers as _, Message as _, OwnedHeaders};
use rdkafka::producer::{FutureProducer, FutureRecord};
use rdkafka::{ClientConfig, Offset, TopicPartitionList};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};
use tokio::sync::watch;
use tokio::time::{interval, sleep};
use tracing::{debug, info, warn};
use uuid::Uuid;

use crate::state::{
    IngestFlowRequest, InspectorState, RawKafkaRecord, RecordCloudEventInput, extract_dlq_metadata,
    is_dlq_topic,
};

/// Per-partition watermark and leader metadata for a Kafka topic.
#[derive(Debug, Clone, Serialize)]
pub struct PartitionDetail {
    /// Partition index.
    pub partition: i32,
    /// Earliest available offset (low watermark).
    pub low_offset: i64,
    /// Next offset to be written (high watermark).
    pub high_offset: i64,
    /// Approximate number of messages retained in this partition (`high_offset - low_offset`).
    pub message_count: i64,
    /// Broker ID currently leading this partition.
    pub leader: i32,
}

/// Detailed Kafka topic metadata including per-partition watermarks.
#[derive(Debug, Clone, Serialize)]
pub struct TopicDetails {
    /// Topic name.
    pub topic: String,
    /// Whether this topic is a Dead-Letter Queue (`*.dlq`).
    pub is_dlq: bool,
    /// Total number of partitions.
    pub partition_count: usize,
    /// Sum of `message_count` across all partitions.
    pub total_messages: i64,
    /// Per-partition watermark details sorted by partition ID.
    pub partitions: Vec<PartitionDetail>,
}

/// Active member of a Kafka consumer group.
#[derive(Debug, Clone, Serialize)]
pub struct ConsumerGroupMember {
    /// Member ID assigned by the group coordinator.
    pub id: String,
    /// Client ID reported by the consumer.
    pub client_id: String,
    /// Client host reported by the broker.
    pub client_host: String,
}

/// Active Kafka consumer group summary.
#[derive(Debug, Clone, Serialize)]
pub struct ConsumerGroupInfo {
    /// Consumer group name (`group.id`).
    pub name: String,
    /// Current coordinator state (e.g. `Stable`, `Empty`, `PreparingRebalance`).
    pub state: String,
    /// Group protocol type (e.g. `consumer`).
    pub protocol_type: String,
    /// Connected group members.
    pub members: Vec<ConsumerGroupMember>,
}

/// Per-partition lag for a Kafka consumer group.
#[derive(Debug, Clone, Serialize)]
pub struct PartitionLag {
    /// Topic name.
    pub topic: String,
    /// Partition index.
    pub partition: i32,
    /// Last offset committed by the consumer group on this partition.
    pub committed_offset: i64,
    /// Current high watermark (next offset to be written) on this partition.
    pub high_offset: i64,
    /// Unconsumed message lag (`(high_offset - committed_offset).max(0)`).
    pub lag: i64,
}

/// Aggregated per-partition lag report for a single Kafka consumer group.
#[derive(Debug, Clone, Serialize)]
pub struct ConsumerGroupLag {
    /// Consumer group name (`group.id`).
    pub group: String,
    /// Sum of `lag` across all partitions with a committed offset.
    pub total_lag: i64,
    /// Per-partition lag entries sorted by `(topic, partition)`.
    pub partitions: Vec<PartitionLag>,
}

fn default_publish_mode() -> String {
    "cloudevent".to_owned()
}

/// Request payload for `POST /api/kafka/topics/{topic}/publish`.
#[derive(Debug, Clone, Deserialize)]
pub struct PublishMessageRequest {
    /// Encoding mode: `"cloudevent"` (Protobuf CNCF `CloudEvent` wrapping `TextData`)
    /// or `"raw"` (plain UTF-8 bytes). Defaults to `"cloudevent"`.
    #[serde(default = "default_publish_mode")]
    pub mode: String,
    /// Optional Kafka partition key (also propagated to `CloudEvents` `partitionkey`).
    #[serde(default)]
    pub partition_key: Option<String>,
    /// Optional `CloudEvents` `type` (defaults to `"chronos.inspector.test.v1"`).
    #[serde(default)]
    pub ce_type: Option<String>,
    /// Optional `CloudEvents` `source` (defaults to `"/tools/chronos-inspector"`).
    #[serde(default)]
    pub ce_source: Option<String>,
    /// Optional `CloudEvents` `subject`.
    #[serde(default)]
    pub ce_subject: Option<String>,
    /// Optional `CloudEvents` `correlationid` extension attribute.
    #[serde(default)]
    pub correlation_id: Option<String>,
    /// UTF-8 message payload (e.g. JSON or plain text).
    pub payload: String,
}

/// Delivery confirmation returned by `POST /api/kafka/topics/{topic}/publish`.
#[derive(Debug, Clone, Serialize)]
pub struct PublishMessageResult {
    /// Destination topic name.
    pub topic: String,
    /// Partition assigned by the broker.
    pub partition: i32,
    /// Offset assigned by the broker.
    pub offset: i64,
    /// Mode used (`"cloudevent"` or `"raw"`).
    pub mode: String,
    /// Generated `CloudEvent` ID when published in `"cloudevent"` mode.
    pub ce_id: Option<String>,
}

/// Result of replaying a DLQ record back to a destination Kafka topic.
#[derive(Debug, Clone, Serialize)]
pub struct ReplayResult {
    /// Destination topic the message was re-published to.
    pub target_topic: String,
    /// Partition assigned by the broker.
    pub partition: i32,
    /// Offset assigned by the broker.
    pub offset: i64,
    /// `CloudEvent` ID of the replayed record.
    pub ce_id: String,
}

/// Decoded message browsed directly from a Kafka topic partition.
#[derive(Debug, Clone, Serialize)]
pub struct TopicMessageRecord {
    /// Topic name.
    pub topic: String,
    /// Partition index.
    pub partition: i32,
    /// Message offset within the partition.
    pub offset: i64,
    /// Broker/producer timestamp (ISO-8601 UTC) if present.
    pub timestamp: Option<String>,
    /// Partition key (UTF-8 lossy).
    pub partition_key: String,
    /// Whether this record is on a DLQ topic or carries DLQ headers.
    pub is_dlq: bool,
    /// `CloudEvent` ID (or synthetic `kafka:<topic>:<p>:<off>` for raw messages).
    pub ce_id: String,
    /// `CloudEvent` type (or `raw.kafka.message`).
    pub ce_type: String,
    /// `CloudEvent` source (or `kafka`).
    pub ce_source: String,
    /// `CloudEvent` subject.
    pub ce_subject: String,
    /// Correlation ID.
    pub correlation_id: String,
    /// W3C `traceparent`.
    pub traceparent: String,
    /// Kafka record headers as string key-value pairs.
    pub headers: Value,
    /// Decoded `CloudEvent` attributes and metadata.
    pub attributes: Value,
    /// Human-readable payload preview.
    pub data_preview: String,
    /// Pretty JSON value if the payload is valid UTF-8 JSON.
    pub data_json: Option<Value>,
    /// Payload size in bytes.
    pub payload_bytes: usize,
    /// Original topic before DLQ routing, if present.
    pub dlq_original_topic: Option<String>,
    /// DLQ error reason, if present.
    pub dlq_error_reason: Option<String>,
    /// DLQ retry attempts, if present.
    pub dlq_attempts: Option<u32>,
}

/// Response payload for `GET /api/kafka/topics/{topic}/messages`.
#[derive(Debug, Clone, Serialize)]
pub struct TopicMessagesResponse {
    /// Topic name.
    pub topic: String,
    /// Whether this topic is a Dead-Letter Queue (`*.dlq`).
    pub is_dlq: bool,
    /// Optional partition filter applied.
    pub partition_filter: Option<i32>,
    /// Per-partition watermarks for the topic.
    pub partitions: Vec<PartitionDetail>,
    /// Total retained messages across all partitions.
    pub total_messages: i64,
    /// Browsed messages sorted newest-first (by timestamp / offset).
    pub messages: Vec<TopicMessageRecord>,
}

/// Fetches per-partition watermarks (`low_offset`, `high_offset`, `message_count`, `leader`)
/// for a specific Kafka topic.
///
/// # Errors
///
/// Returns an error message if the broker cannot be reached, the topic does not exist,
/// or fetching watermarks fails.
pub async fn fetch_topic_details(brokers: &str, topic: &str) -> Result<TopicDetails, String> {
    let brokers_owned = brokers.to_owned();
    let topic_owned = topic.to_owned();

    tokio::task::spawn_blocking(move || {
        let timeout = Duration::from_secs(3);
        let consumer: BaseConsumer = ClientConfig::new()
            .set("bootstrap.servers", &brokers_owned)
            .set("client.id", "chronos-inspector-admin")
            .create()
            .map_err(|err| format!("failed to create Kafka admin consumer: {err}"))?;

        let metadata = consumer
            .fetch_metadata(Some(&topic_owned), timeout)
            .map_err(|err| format!("failed to fetch topic metadata: {err}"))?;

        let topic_meta = metadata
            .topics()
            .iter()
            .find(|t| t.name() == topic_owned)
            .ok_or_else(|| format!("topic '{topic_owned}' not found"))?;

        if let Some(err) = topic_meta.error() {
            return Err(format!("topic '{topic_owned}' metadata error: {err:?}"));
        }

        let mut partitions = Vec::with_capacity(topic_meta.partitions().len());
        let mut total_messages: i64 = 0;

        for p in topic_meta.partitions() {
            let (low_offset, high_offset) = consumer
                .fetch_watermarks(&topic_owned, p.id(), timeout)
                .map_err(|err| {
                    format!(
                        "failed to fetch watermarks for '{topic_owned}' partition {}: {err}",
                        p.id()
                    )
                })?;
            let message_count = (high_offset - low_offset).max(0);
            total_messages = total_messages.saturating_add(message_count);
            partitions.push(PartitionDetail {
                partition: p.id(),
                low_offset,
                high_offset,
                message_count,
                leader: p.leader(),
            });
        }

        partitions.sort_by_key(|p| p.partition);

        Ok(TopicDetails {
            is_dlq: is_dlq_topic(&topic_owned),
            partition_count: partitions.len(),
            total_messages,
            topic: topic_owned,
            partitions,
        })
    })
    .await
    .map_err(|err| format!("topic inspection task failed: {err}"))?
}

/// Browses the most recent messages directly from a Kafka topic (or a single partition)
/// without committing any consumer-group offsets.
///
/// # Errors
///
/// Returns an error message if the broker cannot be reached, the topic/partition does not
/// exist, or reading records fails.
#[allow(clippy::too_many_lines)]
pub async fn fetch_topic_messages(
    brokers: &str,
    topic: &str,
    partition_filter: Option<i32>,
    limit: usize,
) -> Result<TopicMessagesResponse, String> {
    let brokers_owned = brokers.to_owned();
    let topic_owned = topic.to_owned();
    let max_messages = limit.clamp(1, 200);

    tokio::task::spawn_blocking(move || {
        let timeout = Duration::from_secs(3);
        let group_id = format!(
            "chronos-inspector-browse-{}",
            &Uuid::new_v4().simple().to_string()[..8]
        );
        let consumer: BaseConsumer = ClientConfig::new()
            .set("bootstrap.servers", &brokers_owned)
            .set("group.id", &group_id)
            .set("client.id", "chronos-inspector-browser")
            .set("enable.auto.commit", "false")
            .set("enable.partition.eof", "false")
            .create()
            .map_err(|err| format!("failed to create Kafka browser consumer: {err}"))?;

        let metadata = consumer
            .fetch_metadata(Some(&topic_owned), timeout)
            .map_err(|err| format!("failed to fetch topic metadata: {err}"))?;

        let topic_meta = metadata
            .topics()
            .iter()
            .find(|t| t.name() == topic_owned)
            .ok_or_else(|| format!("topic '{topic_owned}' not found"))?;

        if let Some(err) = topic_meta.error() {
            return Err(format!("topic '{topic_owned}' metadata error: {err:?}"));
        }

        let mut partitions = Vec::with_capacity(topic_meta.partitions().len());
        let mut total_messages: i64 = 0;

        for p in topic_meta.partitions() {
            let (low_offset, high_offset) = consumer
                .fetch_watermarks(&topic_owned, p.id(), timeout)
                .map_err(|err| {
                    format!(
                        "failed to fetch watermarks for '{topic_owned}' partition {}: {err}",
                        p.id()
                    )
                })?;
            let message_count = (high_offset - low_offset).max(0);
            total_messages = total_messages.saturating_add(message_count);
            partitions.push(PartitionDetail {
                partition: p.id(),
                low_offset,
                high_offset,
                message_count,
                leader: p.leader(),
            });
        }

        partitions.sort_by_key(|p| p.partition);

        if let Some(pf) = partition_filter
            && !partitions.iter().any(|p| p.partition == pf)
        {
            return Err(format!("partition {pf} not found on topic '{topic_owned}'"));
        }

        let target_partitions: Vec<&PartitionDetail> = partitions
            .iter()
            .filter(|p| p.message_count > 0 && partition_filter.is_none_or(|pf| p.partition == pf))
            .collect();

        let mut messages = Vec::new();
        if !target_partitions.is_empty() {
            let mut tpl = TopicPartitionList::new();
            let mut expected_total: usize = 0;
            let per_partition_cap = if partition_filter.is_some() {
                max_messages
            } else {
                // Pull up to max_messages from each active partition so we never miss recent records
                max_messages
            };

            for p in &target_partitions {
                let cap_i64 = i64::try_from(per_partition_cap).unwrap_or(200);
                let start_offset = (p.high_offset - cap_i64).max(p.low_offset);
                let to_read = usize::try_from((p.high_offset - start_offset).max(0)).unwrap_or(0);
                if to_read == 0 {
                    continue;
                }
                tpl.add_partition_offset(&topic_owned, p.partition, Offset::Offset(start_offset))
                    .map_err(|err| format!("failed to assign partition {}: {err}", p.partition))?;
                expected_total = expected_total.saturating_add(to_read);
            }

            if expected_total > 0 {
                consumer
                    .assign(&tpl)
                    .map_err(|err| format!("failed to assign topic partitions: {err}"))?;

                let deadline = Instant::now() + Duration::from_secs(3);
                let mut empty_polls: u8 = 0;

                while messages.len() < expected_total && Instant::now() < deadline {
                    match consumer.poll(Duration::from_millis(120)) {
                        Some(Ok(msg)) => {
                            empty_polls = 0;
                            messages.push(decode_topic_message(&msg));
                        }
                        Some(Err(err)) => {
                            debug!(error = %err, "Kafka browse poll error");
                            break;
                        }
                        None => {
                            empty_polls = empty_polls.saturating_add(1);
                            if empty_polls >= 4 {
                                break;
                            }
                        }
                    }
                }
            }
        }

        // Sort newest-first by timestamp (fallback to offset, then partition)
        messages.sort_by(|a, b| {
            b.timestamp
                .cmp(&a.timestamp)
                .then_with(|| b.offset.cmp(&a.offset))
                .then_with(|| a.partition.cmp(&b.partition))
        });
        messages.truncate(max_messages);

        Ok(TopicMessagesResponse {
            is_dlq: is_dlq_topic(&topic_owned),
            topic: topic_owned,
            partition_filter,
            partitions,
            total_messages,
            messages,
        })
    })
    .await
    .map_err(|err| format!("topic browse task failed: {err}"))?
}

fn decode_topic_message(msg: &BorrowedMessage<'_>) -> TopicMessageRecord {
    let topic = msg.topic().to_owned();
    let partition = msg.partition();
    let offset = msg.offset();
    let timestamp = msg
        .timestamp()
        .to_millis()
        .and_then(|ms| DateTime::<Utc>::from_timestamp_millis(ms).map(|dt| dt.to_rfc3339()));
    let record_key = msg
        .key()
        .map_or_default(|b| String::from_utf8_lossy(b).into_owned());
    let raw = msg.payload().unwrap_or_default();

    let mut header_map = Map::new();
    if let Some(headers) = msg.headers() {
        for idx in 0..headers.count() {
            let h = headers.get(idx);
            let bytes = h.value.unwrap_or_default();
            let val = String::from_utf8_lossy(bytes).into_owned();
            header_map.insert(h.key.to_owned(), Value::String(val));
        }
    }

    let dlq = extract_dlq_metadata(&header_map);
    let is_dlq = is_dlq_topic(&topic) || dlq.original_topic.is_some() || dlq.error_reason.is_some();

    if let Ok(ce) = decode_proto::<CloudEvent>(raw) {
        let correlation_id = attr_str(&ce, ATTR_CORRELATION_ID)
            .unwrap_or_default()
            .to_owned();
        let traceparent = attr_str(&ce, ATTR_TRACEPARENT)
            .unwrap_or_default()
            .to_owned();
        let subject = attr_str(&ce, ATTR_SUBJECT).unwrap_or_default().to_owned();
        let partition_key = if record_key.is_empty() {
            attr_str(&ce, ATTR_PARTITION_KEY)
                .unwrap_or_default()
                .to_owned()
        } else {
            record_key
        };

        let (data_preview, payload_bytes) = preview_ce_data(&ce, raw.len());
        let data_json = extract_ce_json(&ce);
        let attrs_json = json!({
            "spec_version": ce.spec_version,
            "attributes": ce.attributes.keys().collect::<Vec<_>>(),
        });

        TopicMessageRecord {
            topic,
            partition,
            offset,
            timestamp,
            partition_key,
            is_dlq,
            ce_id: ce.id,
            ce_type: ce.r#type,
            ce_source: ce.source,
            ce_subject: subject,
            correlation_id,
            traceparent,
            headers: Value::Object(header_map),
            attributes: attrs_json,
            data_preview,
            data_json,
            payload_bytes,
            dlq_original_topic: dlq.original_topic,
            dlq_error_reason: dlq.error_reason,
            dlq_attempts: dlq.attempts,
        }
    } else {
        decode_raw_topic_message(
            topic, partition, offset, timestamp, record_key, raw, header_map, is_dlq, dlq,
        )
    }
}

#[allow(clippy::too_many_arguments)]
fn decode_raw_topic_message(
    topic: String,
    partition: i32,
    offset: i64,
    timestamp: Option<String>,
    partition_key: String,
    raw: &[u8],
    header_map: Map<String, Value>,
    is_dlq: bool,
    dlq: crate::state::DlqMetadata,
) -> TopicMessageRecord {
    let data_json = serde_json::from_slice::<Value>(raw).ok();
    let preview = String::from_utf8(raw.to_vec()).map_or_else(
        |_| format!("<binary {} bytes>", raw.len()),
        |s| truncate_str(&s, 240),
    );
    let correlation_id = header_map
        .get("ce_correlationid")
        .or_else(|| header_map.get("x-correlation-id"))
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_owned();
    let traceparent = header_map
        .get("traceparent")
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_owned();

    TopicMessageRecord {
        ce_id: format!("kafka:{topic}:{partition}:{offset}"),
        topic,
        partition,
        offset,
        timestamp,
        partition_key,
        is_dlq,
        ce_type: "raw.kafka.message".to_owned(),
        ce_source: "kafka".to_owned(),
        ce_subject: String::new(),
        correlation_id,
        traceparent,
        headers: Value::Object(header_map),
        attributes: json!({}),
        data_preview: preview,
        data_json,
        payload_bytes: raw.len(),
        dlq_original_topic: dlq.original_topic,
        dlq_error_reason: dlq.error_reason,
        dlq_attempts: dlq.attempts,
    }
}

fn extract_ce_json(ce: &CloudEvent) -> Option<Value> {
    match &ce.data {
        Some(cloud_event::Data::TextData(text)) => serde_json::from_str::<Value>(text).ok(),
        Some(cloud_event::Data::BinaryData(bytes)) => serde_json::from_slice::<Value>(bytes).ok(),
        _ => None,
    }
}

/// Fetches all active consumer groups and their connected members from the Kafka cluster.
///
/// # Errors
///
/// Returns an error message if the broker cannot be reached or group listing fails.
pub async fn fetch_consumer_groups(brokers: &str) -> Result<Vec<ConsumerGroupInfo>, String> {
    let brokers_owned = brokers.to_owned();

    tokio::task::spawn_blocking(move || {
        let timeout = Duration::from_secs(3);
        let consumer: BaseConsumer = ClientConfig::new()
            .set("bootstrap.servers", &brokers_owned)
            .set("client.id", "chronos-inspector-groups")
            .create()
            .map_err(|err| format!("failed to create Kafka consumer: {err}"))?;

        let group_list = consumer
            .fetch_group_list(None, timeout)
            .map_err(|err| format!("failed to fetch consumer groups: {err}"))?;

        let mut groups: Vec<ConsumerGroupInfo> = group_list
            .groups()
            .iter()
            .map(|g| {
                let members = g
                    .members()
                    .iter()
                    .map(|m| ConsumerGroupMember {
                        id: m.id().to_owned(),
                        client_id: m.client_id().to_owned(),
                        client_host: m.client_host().to_owned(),
                    })
                    .collect();

                ConsumerGroupInfo {
                    name: g.name().to_owned(),
                    state: g.state().to_owned(),
                    protocol_type: g.protocol_type().to_owned(),
                    members,
                }
            })
            .collect();

        groups.sort_by(|a, b| a.name.cmp(&b.name));
        Ok(groups)
    })
    .await
    .map_err(|err| format!("consumer group inspection task failed: {err}"))?
}

/// Fetches per-partition committed offsets and high-watermark lag for a single Kafka
/// consumer group across all non-internal topics.
///
/// Only topic-partitions with a valid committed offset are included in the returned
/// [`ConsumerGroupLag`].
///
/// # Errors
///
/// Returns an error message if the broker cannot be reached or querying committed
/// offsets / watermarks fails.
pub async fn fetch_consumer_group_lag(
    brokers: &str,
    group: &str,
) -> Result<ConsumerGroupLag, String> {
    let brokers_owned = brokers.to_owned();
    let group_owned = group.to_owned();

    tokio::task::spawn_blocking(move || {
        let timeout = Duration::from_secs(3);
        let consumer: BaseConsumer = ClientConfig::new()
            .set("bootstrap.servers", &brokers_owned)
            .set("group.id", &group_owned)
            .set("client.id", "chronos-inspector-group-lag")
            .set("enable.auto.commit", "false")
            .create()
            .map_err(|err| format!("failed to create Kafka lag consumer: {err}"))?;

        let metadata = consumer
            .fetch_metadata(None, timeout)
            .map_err(|err| format!("failed to fetch cluster metadata: {err}"))?;

        let mut tpl = TopicPartitionList::new();
        for topic in metadata.topics() {
            let name = topic.name();
            if name.starts_with("__") || name.starts_with('_') || topic.error().is_some() {
                continue;
            }
            for p in topic.partitions() {
                tpl.add_partition(name, p.id());
            }
        }

        if tpl.count() == 0 {
            return Ok(ConsumerGroupLag {
                group: group_owned,
                total_lag: 0,
                partitions: Vec::new(),
            });
        }

        let committed = consumer
            .committed_offsets(tpl, timeout)
            .map_err(|err| format!("failed to fetch committed offsets for '{group_owned}': {err}"))?;

        let mut partitions = Vec::new();
        let mut total_lag: i64 = 0;

        for elem in committed.elements() {
            let Offset::Offset(committed_offset) = elem.offset() else {
                continue;
            };
            if committed_offset < 0 {
                continue;
            }
            let topic_name = elem.topic();
            let partition_id = elem.partition();
            let (_low_offset, high_offset) = consumer
                .fetch_watermarks(topic_name, partition_id, timeout)
                .map_err(|err| {
                    format!(
                        "failed to fetch watermarks for '{topic_name}' partition {partition_id}: {err}"
                    )
                })?;

            let lag = (high_offset - committed_offset).max(0);
            total_lag = total_lag.saturating_add(lag);
            partitions.push(PartitionLag {
                topic: topic_name.to_owned(),
                partition: partition_id,
                committed_offset,
                high_offset,
                lag,
            });
        }

        partitions.sort_by(|a, b| a.topic.cmp(&b.topic).then_with(|| a.partition.cmp(&b.partition)));

        Ok(ConsumerGroupLag {
            group: group_owned,
            total_lag,
            partitions,
        })
    })
    .await
    .map_err(|err| format!("consumer group lag task failed: {err}"))?
}

/// Encodes a [`PublishMessageRequest`] into wire bytes (either a Protobuf CNCF
/// `CloudEvent` with `TextData` or raw UTF-8 bytes) and returns `(bytes, mode, ce_id)`.
///
/// # Errors
///
/// Returns an error string if `req.mode` is not `"cloudevent"` or `"raw"`.
pub fn build_publish_payload(
    req: &PublishMessageRequest,
) -> Result<(Vec<u8>, String, Option<String>), String> {
    let normalized_mode = req.mode.trim().to_ascii_lowercase();
    match normalized_mode.as_str() {
        "" | "cloudevent" => {
            let ce_id = Uuid::new_v4().to_string();
            let ce_source = req
                .ce_source
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .unwrap_or("/tools/chronos-inspector");
            let ce_type = req
                .ce_type
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .unwrap_or("chronos.inspector.test.v1");

            let mut builder =
                CloudEventBuilder::new(&ce_id, ce_source, ce_type).time(now_timestamp());

            if let Some(subject) = req
                .ce_subject
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
            {
                builder = builder.subject(subject);
            }
            if let Some(key) = req
                .partition_key
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
            {
                builder = builder.partition_key(key);
            }
            if let Some(corr) = req
                .correlation_id
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
            {
                let meta = EventMetadata {
                    correlation_id: corr.to_owned(),
                    ..Default::default()
                };
                builder = builder.metadata(&meta);
            }

            let mut ce = builder.build();
            let trimmed = req.payload.trim();
            let content_type = if (trimmed.starts_with('{') && trimmed.ends_with('}'))
                || (trimmed.starts_with('[') && trimmed.ends_with(']'))
            {
                "application/json"
            } else {
                "text/plain; charset=utf-8"
            };
            ce.attributes.insert(
                ATTR_DATACONTENTTYPE.to_owned(),
                CloudEventAttributeValue {
                    attr: Some(Attr::CeString(content_type.to_owned())),
                },
            );
            ce.data = Some(cloud_event::Data::TextData(req.payload.clone()));

            Ok((
                encode_proto(&ce).to_vec(),
                "cloudevent".to_owned(),
                Some(ce_id),
            ))
        }
        "raw" => Ok((req.payload.as_bytes().to_vec(), "raw".to_owned(), None)),
        other => Err(format!(
            "unsupported publish mode '{other}': expected 'cloudevent' or 'raw'"
        )),
    }
}

/// Publishes a test message to a Kafka topic as either a Protobuf CNCF `CloudEvent`
/// (`TextData`) or raw UTF-8 bytes.
///
/// # Errors
///
/// Returns an error message if the publish mode is invalid, the Kafka producer cannot be
/// created, or broker delivery fails.
pub async fn publish_topic_message(
    brokers: &str,
    topic: &str,
    req: &PublishMessageRequest,
) -> Result<PublishMessageResult, String> {
    let (payload_bytes, mode, ce_id) = build_publish_payload(req)?;

    let producer: FutureProducer = ClientConfig::new()
        .set("bootstrap.servers", brokers)
        .set("client.id", "chronos-inspector-publisher")
        .set("message.timeout.ms", "5000")
        .create()
        .map_err(|err| format!("failed to create Kafka producer: {err}"))?;

    let trimmed_key = req
        .partition_key
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty());

    let mut future_record = FutureRecord::to(topic).payload(payload_bytes.as_slice());
    if let Some(key) = trimmed_key {
        future_record = future_record.key(key.as_bytes());
    }

    let delivery = producer
        .send(future_record, Duration::from_secs(5))
        .await
        .map_err(|(err, _)| format!("failed to publish message to '{topic}': {err}"))?;

    info!(
        topic,
        mode = %mode,
        partition = delivery.partition,
        offset = delivery.offset,
        ce_id = ?ce_id,
        "published test message to Kafka"
    );

    Ok(PublishMessageResult {
        topic: topic.to_owned(),
        partition: delivery.partition,
        offset: delivery.offset,
        mode,
        ce_id,
    })
}

/// Re-publishes a captured DLQ Kafka record back to `target_topic`, preserving the
/// original raw `CloudEvent` payload, partition key, and non-DLQ headers.
///
/// # Errors
///
/// Returns an error message if the Kafka producer cannot be created or broker delivery fails.
pub async fn replay_dlq_record(
    brokers: &str,
    record: &RawKafkaRecord,
    target_topic: &str,
) -> Result<ReplayResult, String> {
    let producer: FutureProducer = ClientConfig::new()
        .set("bootstrap.servers", brokers)
        .set("client.id", "chronos-inspector-replay")
        .set("message.timeout.ms", "5000")
        .create()
        .map_err(|err| format!("failed to create Kafka replay producer: {err}"))?;

    let headers = build_replay_headers(&record.headers, &record.topic);
    let mut future_record = FutureRecord::to(target_topic)
        .payload(record.payload.as_slice())
        .headers(headers);

    if let Some(key) = &record.key
        && !key.is_empty()
    {
        future_record = future_record.key(key.as_slice());
    }

    let delivery = producer
        .send(future_record, Duration::from_secs(5))
        .await
        .map_err(|(err, _)| format!("failed to replay record to '{target_topic}': {err}"))?;

    info!(
        source_topic = %record.topic,
        target_topic,
        partition = delivery.partition,
        offset = delivery.offset,
        ce_id = %record.ce_id,
        "replayed DLQ message to Kafka"
    );

    Ok(ReplayResult {
        target_topic: target_topic.to_owned(),
        partition: delivery.partition,
        offset: delivery.offset,
        ce_id: record.ce_id.clone(),
    })
}

/// Returns `true` for DLQ diagnostic headers that should be stripped before replaying.
#[must_use]
pub fn is_dlq_header(key: &str) -> bool {
    key.starts_with("chronos_dlq_") || key.starts_with("x-chronos-dlq-")
}

fn build_replay_headers(original: &[(String, Vec<u8>)], source_dlq_topic: &str) -> OwnedHeaders {
    let mut owned = OwnedHeaders::new();
    for (key, value) in original {
        if is_dlq_header(key) {
            continue;
        }
        owned = owned.insert(Header {
            key,
            value: Some(value.as_slice()),
        });
    }
    owned.insert(Header {
        key: "x-chronos-replayed-from",
        value: Some(source_dlq_topic.as_bytes()),
    })
}

/// Spawns the background Kafka topic-discovery & generic `CloudEvents` consumer loop.
pub fn spawn_kafka_observer(
    brokers: String,
    topic_filter: Option<Vec<String>>,
    state: InspectorState,
    mut shutdown: watch::Receiver<bool>,
) {
    tokio::spawn(async move {
        let group_id = format!(
            "chronos-inspector-{}",
            &Uuid::new_v4().simple().to_string()[..8]
        );

        let consumer: StreamConsumer = match ClientConfig::new()
            .set("bootstrap.servers", &brokers)
            .set("group.id", &group_id)
            .set("enable.auto.commit", "false")
            .set("auto.offset.reset", "earliest")
            .set("session.timeout.ms", "6000")
            .create()
        {
            Ok(c) => c,
            Err(err) => {
                warn!(brokers, error = %err, "failed to create Kafka observer client");
                return;
            }
        };

        info!(brokers, group_id, "dynamic Kafka topic observer started");

        let mut subscribed_topics: BTreeSet<String> = BTreeSet::new();
        let mut discovery_tick = interval(Duration::from_secs(4));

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
                _ = discovery_tick.tick() => {
                    refresh_topics(&consumer, topic_filter.as_deref(), &mut subscribed_topics, &state);
                }
                recv = consumer.recv(), if !subscribed_topics.is_empty() => {
                    match recv {
                        Ok(msg) => observe_message(&msg, &state),
                        Err(err) => {
                            debug!(error = %err, "Kafka observer recv error; backing off");
                            sleep(Duration::from_millis(500)).await;
                        }
                    }
                }
            }
        }
    });
}

fn refresh_topics(
    consumer: &StreamConsumer,
    topic_filter: Option<&[String]>,
    subscribed: &mut BTreeSet<String>,
    state: &InspectorState,
) {
    let Ok(metadata) = consumer.fetch_metadata(None, Duration::from_secs(2)) else {
        return;
    };

    let mut discovered = Vec::new();
    let mut desired = BTreeSet::new();

    for topic in metadata.topics() {
        let name = topic.name();
        if name.starts_with("__") || name.starts_with('_') {
            continue;
        }
        let matches_filter = match topic_filter {
            Some(allow) => allow.iter().any(|t| t == name),
            None => true,
        };
        if matches_filter {
            desired.insert(name.to_owned());
        }
        discovered.push((name.to_owned(), topic.partitions().len(), matches_filter));
    }

    if desired != *subscribed && !desired.is_empty() {
        let refs: Vec<&str> = desired.iter().map(String::as_str).collect();
        if let Err(err) = consumer.subscribe(&refs) {
            warn!(topics = ?refs, error = %err, "failed to subscribe to discovered Kafka topics");
        } else {
            info!(topics = ?refs, "dynamically subscribed to Kafka topics");
            *subscribed = desired;
        }
    }

    state.update_topics(discovered);
}

#[allow(clippy::too_many_lines)]
fn observe_message(msg: &BorrowedMessage<'_>, state: &InspectorState) {
    let topic = msg.topic().to_owned();
    let partition = msg.partition();
    let offset = msg.offset();
    let raw_key = msg.key().map(<[u8]>::to_vec);
    let record_key = raw_key
        .as_deref()
        .map_or_default(|b| String::from_utf8_lossy(b).into_owned());
    let raw = msg.payload().unwrap_or_default();

    let mut header_map = Map::new();
    let mut raw_headers = Vec::new();
    if let Some(headers) = msg.headers() {
        for idx in 0..headers.count() {
            let h = headers.get(idx);
            let bytes = h.value.unwrap_or_default();
            let val = String::from_utf8_lossy(bytes).into_owned();
            header_map.insert(h.key.to_owned(), Value::String(val));
            raw_headers.push((h.key.to_owned(), bytes.to_vec()));
        }
    }

    let dlq = extract_dlq_metadata(&header_map);
    let dlq_topic = is_dlq_topic(&topic);

    if let Ok(ce) = decode_proto::<CloudEvent>(raw) {
        let correlation_id = attr_str(&ce, ATTR_CORRELATION_ID)
            .unwrap_or_default()
            .to_owned();
        let traceparent = attr_str(&ce, ATTR_TRACEPARENT)
            .unwrap_or_default()
            .to_owned();
        let subject = attr_str(&ce, ATTR_SUBJECT).unwrap_or_default().to_owned();
        let partition_key = if record_key.is_empty() {
            attr_str(&ce, ATTR_PARTITION_KEY)
                .unwrap_or_default()
                .to_owned()
        } else {
            record_key
        };

        let (data_preview, payload_bytes) = preview_ce_data(&ce, raw.len());
        let attrs_json = json!({
            "spec_version": ce.spec_version,
            "headers": header_map,
            "attributes": ce.attributes.keys().collect::<Vec<_>>(),
        });

        let ce_id = ce.id.clone();
        let ce_type = ce.r#type.clone();
        let ce_source = ce.source.clone();

        let _ = state.record_cloudevent(RecordCloudEventInput {
            topic: topic.clone(),
            partition,
            offset,
            partition_key: partition_key.clone(),
            ce_id: ce_id.clone(),
            ce_type: ce_type.clone(),
            ce_source: ce_source.clone(),
            ce_subject: subject.clone(),
            correlation_id: correlation_id.clone(),
            traceparent: traceparent.clone(),
            attributes: attrs_json,
            data_preview: data_preview.clone(),
            payload_bytes,
            dlq: dlq.clone(),
            raw_key,
            raw_payload: raw.to_vec(),
            raw_headers,
        });

        let short_type = ce_type.rsplit('.').next().unwrap_or(&ce_type);
        let source_node = normalize_source_node(&ce_source);
        let key_label = if partition_key.is_empty() {
            "unordered".to_owned()
        } else {
            format!("key={partition_key}")
        };

        let _ = state.record_flow(IngestFlowRequest {
            service: source_node.clone(),
            correlation_id,
            traceparent,
            from: source_node,
            to: format!("kafka:{topic}"),
            protocol: if dlq_topic {
                "DLQ".to_owned()
            } else {
                "CloudEvent".to_owned()
            },
            kind: if dlq_topic {
                "error".to_owned()
            } else {
                "event".to_owned()
            },
            summary: format!("{short_type} (p{partition}@{offset}, {key_label})"),
            duration_ms: None,
            payload: json!({
                "topic": topic,
                "is_dlq": dlq_topic,
                "dlq_original_topic": dlq.original_topic,
                "dlq_error_reason": dlq.error_reason,
                "dlq_attempts": dlq.attempts,
                "partition": partition,
                "offset": offset,
                "partition_key": partition_key,
                "ce_id": ce_id,
                "ce_type": ce_type,
                "ce_source": ce_source,
                "ce_subject": subject,
                "data_preview": data_preview,
                "headers": header_map,
            }),
        });
    } else {
        // Generic non-CloudEvent Kafka message fallback (plain JSON or UTF-8)
        let preview = String::from_utf8(raw.to_vec()).map_or_else(
            |_| format!("<binary {} bytes>", raw.len()),
            |s| truncate_str(&s, 240),
        );

        let correlation_id = header_map
            .get("ce_correlationid")
            .or_else(|| header_map.get("x-correlation-id"))
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_owned();
        let traceparent = header_map
            .get("traceparent")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_owned();

        let _ = state.record_cloudevent(RecordCloudEventInput {
            topic: topic.clone(),
            partition,
            offset,
            partition_key: record_key,
            ce_id: format!("kafka:{topic}:{partition}:{offset}"),
            ce_type: "raw.kafka.message".to_owned(),
            ce_source: "kafka".to_owned(),
            ce_subject: String::new(),
            correlation_id,
            traceparent,
            attributes: json!({ "headers": header_map }),
            data_preview: preview,
            payload_bytes: raw.len(),
            dlq,
            raw_key,
            raw_payload: raw.to_vec(),
            raw_headers,
        });
    }
}

fn preview_ce_data(ce: &CloudEvent, raw_len: usize) -> (String, usize) {
    match &ce.data {
        Some(cloud_event::Data::TextData(text)) => (truncate_str(text, 240), text.len()),
        Some(cloud_event::Data::BinaryData(bytes)) => {
            let preview = String::from_utf8(bytes.clone()).map_or_else(
                |_| format!("<binary {} bytes>", bytes.len()),
                |s| truncate_str(&s, 240),
            );
            (preview, bytes.len())
        }
        Some(cloud_event::Data::ProtoData(any)) => (
            format!(
                "protobuf({}) [{} bytes]",
                if any.type_url.is_empty() {
                    "google.protobuf.Any"
                } else {
                    &any.type_url
                },
                any.value.len()
            ),
            any.value.len(),
        ),
        None => ("<empty>".to_owned(), raw_len),
    }
}

fn normalize_source_node(source: &str) -> String {
    let trimmed = source
        .trim_start_matches("chronos://")
        .trim_start_matches("urn:service:")
        .trim_start_matches("urn:")
        .trim_start_matches("/services/")
        .trim_start_matches("services/")
        .trim_start_matches('/');
    if trimmed.is_empty() {
        "producer".to_owned()
    } else {
        trimmed.to_owned()
    }
}

fn truncate_str(s: &str, max: usize) -> String {
    if s.len() <= max {
        s.to_owned()
    } else {
        let mut end = max;
        while !s.is_char_boundary(end) && end > 0 {
            end -= 1;
        }
        format!("{}...", &s[..end])
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn replay_headers_strip_dlq_headers_and_tag_origin() {
        assert!(is_dlq_header("chronos_dlq_original_topic"));
        assert!(is_dlq_header("x-chronos-dlq-reason"));
        assert!(!is_dlq_header("ce_type"));
        assert!(!is_dlq_header("traceparent"));

        let original = vec![
            ("ce_type".to_owned(), b"order.created".to_vec()),
            (
                "chronos_dlq_original_topic".to_owned(),
                b"orders.events".to_vec(),
            ),
            ("x-chronos-dlq-attempts".to_owned(), b"3".to_vec()),
        ];

        let headers = build_replay_headers(&original, "orders.events.dlq");
        let mut keys = Vec::new();
        for idx in 0..headers.count() {
            keys.push(headers.get(idx).key.to_owned());
        }

        assert!(keys.contains(&"ce_type".to_owned()));
        assert!(keys.contains(&"x-chronos-replayed-from".to_owned()));
        assert!(!keys.contains(&"chronos_dlq_original_topic".to_owned()));
        assert!(!keys.contains(&"x-chronos-dlq-attempts".to_owned()));
    }

    #[test]
    fn normalize_source_node_strips_common_prefixes() {
        assert_eq!(normalize_source_node("/services/order-svc"), "order-svc");
        assert_eq!(normalize_source_node("chronos://order-svc"), "order-svc");
        assert_eq!(
            normalize_source_node("urn:service:payment-svc"),
            "payment-svc"
        );
        assert_eq!(normalize_source_node(""), "producer");
    }

    #[test]
    fn build_publish_payload_encodes_cloudevent_and_raw_modes() {
        let ce_req = PublishMessageRequest {
            mode: "cloudevent".to_owned(),
            partition_key: Some("ord-42".to_owned()),
            ce_type: Some("orders.v1.OrderCreated".to_owned()),
            ce_source: Some("/services/order-svc".to_owned()),
            ce_subject: Some("ord-42".to_owned()),
            correlation_id: Some("corr-99".to_owned()),
            payload: r#"{"amount":100}"#.to_owned(),
        };

        let (bytes, mode, ce_id) =
            build_publish_payload(&ce_req).expect("cloudevent publish payload");
        assert_eq!(mode, "cloudevent");
        let ce_id = ce_id.expect("ce_id should be generated");

        let decoded: CloudEvent = decode_proto(&bytes).expect("decode CloudEvent");
        assert_eq!(decoded.id, ce_id);
        assert_eq!(decoded.r#type, "orders.v1.OrderCreated");
        assert_eq!(decoded.source, "/services/order-svc");
        assert_eq!(attr_str(&decoded, ATTR_SUBJECT), Some("ord-42"));
        assert_eq!(attr_str(&decoded, ATTR_PARTITION_KEY), Some("ord-42"));
        assert_eq!(attr_str(&decoded, ATTR_CORRELATION_ID), Some("corr-99"));
        assert_eq!(
            attr_str(&decoded, ATTR_DATACONTENTTYPE),
            Some("application/json")
        );
        assert_eq!(
            decoded.data,
            Some(cloud_event::Data::TextData(r#"{"amount":100}"#.to_owned()))
        );

        let raw_req = PublishMessageRequest {
            mode: "raw".to_owned(),
            partition_key: None,
            ce_type: None,
            ce_source: None,
            ce_subject: None,
            correlation_id: None,
            payload: "plain-text".to_owned(),
        };
        let (raw_bytes, raw_mode, raw_ce_id) =
            build_publish_payload(&raw_req).expect("raw publish payload");
        assert_eq!(raw_mode, "raw");
        assert_eq!(raw_bytes, b"plain-text");
        assert!(raw_ce_id.is_none());

        let invalid_req = PublishMessageRequest {
            mode: "avro".to_owned(),
            ..raw_req
        };
        assert!(build_publish_payload(&invalid_req).is_err());
    }
}
