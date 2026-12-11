//! Dynamic Kafka / Redpanda topic discovery and generic CNCF `CloudEvents` v1.0
//! stream observer for **Chronos Flow Inspector**.
//!
//! Periodically queries broker metadata to discover all non-internal topics and
//! their partition counts, dynamically subscribes to newly created topics, and
//! decodes any `CloudEvent` (or raw JSON/UTF-8) message without requiring any
//! domain-specific Protobuf schemas.

use std::collections::BTreeSet;
use std::time::Duration;

use chronos_proto::cloudevents::v1::{CloudEvent, cloud_event};
use chronos_proto::cloudevents::{
    ATTR_CORRELATION_ID, ATTR_PARTITION_KEY, ATTR_SUBJECT, ATTR_TRACEPARENT, attr_str,
};
use chronos_proto::decode_proto;
use rdkafka::ClientConfig;
use rdkafka::consumer::{Consumer, StreamConsumer};
use rdkafka::message::{BorrowedMessage, Headers as _, Message as _};
use serde_json::{Map, Value, json};
use tokio::sync::watch;
use tokio::time::{interval, sleep};
use tracing::{debug, info, warn};
use uuid::Uuid;

use crate::state::{IngestFlowRequest, InspectorState};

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
    let record_key = msg
        .key()
        .map(|b| String::from_utf8_lossy(b).into_owned())
        .unwrap_or_default();
    let raw = msg.payload().unwrap_or_default();

    let mut header_map = Map::new();
    if let Some(headers) = msg.headers() {
        for idx in 0..headers.count() {
            let h = headers.get(idx);
            let val = h
                .value
                .map(|b| String::from_utf8_lossy(b).into_owned())
                .unwrap_or_default();
            header_map.insert(h.key.to_owned(), Value::String(val));
        }
    }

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

        let _ = state.record_cloudevent(
            &topic,
            partition,
            offset,
            partition_key.clone(),
            ce_id.clone(),
            ce_type.clone(),
            ce_source.clone(),
            subject.clone(),
            correlation_id.clone(),
            traceparent.clone(),
            attrs_json,
            data_preview.clone(),
            payload_bytes,
        );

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
            protocol: "CloudEvent".to_owned(),
            kind: "event".to_owned(),
            summary: format!("{short_type} (p{partition}@{offset}, {key_label})"),
            duration_ms: None,
            payload: json!({
                "topic": topic,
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

        let _ = state.record_cloudevent(
            &topic,
            partition,
            offset,
            record_key,
            format!("kafka:{topic}:{partition}:{offset}"),
            "raw.kafka.message".to_owned(),
            "kafka".to_owned(),
            String::new(),
            correlation_id,
            traceparent,
            json!({ "headers": header_map }),
            preview,
            raw.len(),
        );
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
        .trim_start_matches("urn:");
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
