//! Dynamic in-memory state hub for **Chronos Flow Inspector**.
//!
//! Tracks discovered topology nodes & edges, live flow hops, discovered Kafka
//! topics/partitions, and decoded CNCF `CloudEvents` v1.0 records (including
//! raw Kafka bytes/headers for DLQ replay), broadcasting every new hop over
//! SSE to connected browsers.

use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use chrono::Utc;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use tokio::sync::broadcast;

const MAX_MESSAGES: usize = 1000;
const MAX_CLOUDEVENTS: usize = 500;

/// Single observable hop/span between two dynamically discovered nodes.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FlowMessage {
    /// Monotonically increasing display sequence number.
    pub seq: u64,
    /// UTC ISO-8601 timestamp when recorded.
    pub timestamp: String,
    /// Emitting service name (e.g. `order-svc`, `kafka-observer`, or OTLP `service.name`).
    pub service: String,
    /// Correlation ID or W3C trace ID grouping related hops.
    pub correlation_id: String,
    /// W3C `traceparent` header (`00-<trace_id>-<span_id>-01`) if available.
    pub traceparent: String,
    /// Source node ID (auto-added to the dynamic topology graph).
    pub from: String,
    /// Target node ID (auto-added to the dynamic topology graph).
    pub to: String,
    /// Transport or engine layer (`gRPC`, `Saga`, `WriteDB`, `ReadDB`, `CloudEvent`, `OTLP`, etc.).
    pub protocol: String,
    /// Visual semantic kind (`request`, `response`, `compensate`, `error`, `event`).
    pub kind: String,
    /// Human-readable label shown on topology edges and sequence arrows.
    pub summary: String,
    /// Optional hop duration in milliseconds.
    pub duration_ms: Option<u64>,
    /// Arbitrary structured JSON payload / attributes.
    pub payload: Value,
}

/// Incoming JSON payload for `POST /api/telemetry/ingest`.
#[derive(Debug, Clone, Deserialize)]
pub struct IngestFlowRequest {
    /// Emitting service name.
    #[serde(default)]
    pub service: String,
    /// Correlation ID.
    #[serde(default)]
    pub correlation_id: String,
    /// W3C `traceparent`.
    #[serde(default)]
    pub traceparent: String,
    /// Source node ID.
    pub from: String,
    /// Target node ID.
    pub to: String,
    /// Protocol label.
    #[serde(default = "default_protocol")]
    pub protocol: String,
    /// Semantic kind.
    #[serde(default = "default_kind")]
    pub kind: String,
    /// Arrow / hop summary.
    #[serde(default)]
    pub summary: String,
    /// Optional duration in ms.
    #[serde(default)]
    pub duration_ms: Option<u64>,
    /// Arbitrary JSON details.
    #[serde(default = "default_payload")]
    pub payload: Value,
}

fn default_protocol() -> String {
    "Event".to_owned()
}

fn default_kind() -> String {
    "event".to_owned()
}

fn default_payload() -> Value {
    Value::Object(Map::new())
}

/// Extracted Chronos Dead-Letter Queue metadata from Kafka record headers.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct DlqMetadata {
    /// Original topic before DLQ routing (`chronos_dlq_original_topic` or
    /// `x-chronos-dlq-original-topic`).
    pub original_topic: Option<String>,
    /// Error reason recorded when routing to DLQ (`chronos_dlq_error_reason` or
    /// `x-chronos-dlq-reason`).
    pub error_reason: Option<String>,
    /// Number of delivery attempts (`chronos_dlq_attempts` or `x-chronos-dlq-attempts`).
    pub attempts: Option<u32>,
}

/// Input bundle for recording an observed Kafka `CloudEvent` (or raw Kafka record).
#[derive(Debug, Clone)]
pub struct RecordCloudEventInput {
    /// Kafka topic name.
    pub topic: String,
    /// Kafka partition index.
    pub partition: i32,
    /// Kafka offset within the partition.
    pub offset: i64,
    /// Display partition key (UTF-8).
    pub partition_key: String,
    /// `CloudEvent` `id`.
    pub ce_id: String,
    /// `CloudEvent` `type`.
    pub ce_type: String,
    /// `CloudEvent` `source`.
    pub ce_source: String,
    /// `CloudEvent` `subject`.
    pub ce_subject: String,
    /// `CloudEvent` `correlationid` extension.
    pub correlation_id: String,
    /// W3C `traceparent` extension.
    pub traceparent: String,
    /// Structured attributes & headers JSON for the inspector.
    pub attributes: Value,
    /// Human-readable preview of the data payload.
    pub data_preview: String,
    /// Payload size in bytes.
    pub payload_bytes: usize,
    /// Extracted DLQ metadata (if any DLQ headers were present).
    pub dlq: DlqMetadata,
    /// Raw Kafka record key bytes retained for replay.
    pub raw_key: Option<Vec<u8>>,
    /// Raw Kafka record payload bytes retained for replay.
    pub raw_payload: Vec<u8>,
    /// Raw Kafka record headers retained for replay.
    pub raw_headers: Vec<(String, Vec<u8>)>,
}

/// Raw Kafka payload, key, and headers retained in memory for DLQ replay.
#[derive(Debug, Clone)]
pub struct RawKafkaRecord {
    /// Sequence number matching [`ObservedCloudEvent::seq`].
    pub seq: u64,
    /// `CloudEvent` ID matching [`ObservedCloudEvent::ce_id`].
    pub ce_id: String,
    /// Kafka topic where this record was observed.
    pub topic: String,
    /// Optional Kafka partition key bytes.
    pub key: Option<Vec<u8>>,
    /// Raw Kafka payload bytes.
    pub payload: Vec<u8>,
    /// Original Kafka headers `(key, value)`.
    pub headers: Vec<(String, Vec<u8>)>,
    /// Extracted original topic (if DLQ).
    pub dlq_original_topic: Option<String>,
}

/// Discovered Kafka / Redpanda topic metadata.
#[derive(Debug, Clone, Serialize)]
pub struct DiscoveredTopic {
    /// Topic name.
    pub name: String,
    /// Number of partitions on the broker.
    pub partitions: usize,
    /// Whether the inspector is currently subscribed to this topic.
    pub subscribed: bool,
    /// Total messages observed on this topic since startup/clear.
    pub message_count: u64,
    /// Whether this topic is a Dead-Letter Queue (`*.dlq`).
    pub is_dlq: bool,
}

/// Decoded generic CNCF `CloudEvents` v1.0 record observed from any Kafka topic.
#[derive(Debug, Clone, Serialize)]
pub struct ObservedCloudEvent {
    /// Display sequence number.
    pub seq: u64,
    /// UTC timestamp when observed.
    pub observed_at: String,
    /// Kafka topic name.
    pub topic: String,
    /// Kafka partition index.
    pub partition: i32,
    /// Kafka offset within the partition.
    pub offset: i64,
    /// Kafka record key (empty when `OrderingKey::Unordered`).
    pub partition_key: String,
    /// `CloudEvent` `id`.
    pub ce_id: String,
    /// `CloudEvent` `type`.
    pub ce_type: String,
    /// `CloudEvent` `source`.
    pub ce_source: String,
    /// `CloudEvent` `subject` (if present).
    pub ce_subject: String,
    /// `CloudEvent` `correlationid` extension (if present).
    pub correlation_id: String,
    /// `CloudEvent` `traceparent` extension (if present).
    pub traceparent: String,
    /// All `CloudEvent` attributes + Kafka headers as JSON.
    pub attributes: Value,
    /// Decoded data preview (JSON/UTF-8 text or base64/byte-length summary for binary Protobuf).
    pub data_preview: String,
    /// Payload size in bytes.
    pub payload_bytes: usize,
    /// Whether this message was observed on a Dead-Letter Queue (`*.dlq`) topic.
    pub is_dlq: bool,
    /// Original topic extracted from DLQ headers, if present.
    pub dlq_original_topic: Option<String>,
    /// Error reason extracted from DLQ headers, if present.
    pub dlq_error_reason: Option<String>,
    /// Delivery attempt count extracted from DLQ headers, if present.
    pub dlq_attempts: Option<u32>,
}

/// Dynamically discovered node in the live topology graph.
#[derive(Debug, Clone, Serialize)]
pub struct TopologyNode {
    /// Unique node identifier.
    pub id: String,
    /// Inferred visual role (`client`, `service`, `broker`, `database`).
    pub role: String,
    /// Total hops sent from or received by this node.
    pub message_count: u64,
    /// Timestamp of most recent activity.
    pub last_seen: String,
}

/// Dynamically discovered directed edge between two topology nodes.
#[derive(Debug, Clone, Serialize)]
pub struct TopologyEdge {
    /// Source node ID.
    pub from: String,
    /// Target node ID.
    pub to: String,
    /// Protocols observed on this edge.
    pub protocols: Vec<String>,
    /// Total messages traversing this edge.
    pub count: u64,
    /// Most recent hop summary on this edge.
    pub last_summary: String,
    /// Most recent hop kind (`request`, `response`, `error`, `compensate`, `event`).
    pub last_kind: String,
}

/// Live SSE event pushed to connected browser clients.
#[derive(Debug, Clone, Serialize)]
#[serde(tag = "event_type", content = "data", rename_all = "snake_case")]
pub enum LiveUpdate {
    /// New flow hop recorded (from ingest, OTLP, or Kafka).
    Flow(FlowMessage),
    /// New Kafka `CloudEvent` observed.
    CloudEvent(ObservedCloudEvent),
    /// Discovered Kafka topics list refreshed.
    Topics(Vec<DiscoveredTopic>),
}

/// Full state snapshot returned by `GET /api/state`.
#[derive(Debug, Clone, Serialize)]
pub struct InspectorSnapshot {
    /// Configured Kafka bootstrap servers (empty if Kafka discovery disabled).
    pub kafka_brokers: String,
    /// Dynamically discovered topology nodes.
    pub nodes: Vec<TopologyNode>,
    /// Dynamically discovered directed edges.
    pub edges: Vec<TopologyEdge>,
    /// Discovered Kafka topics & partition counts.
    pub topics: Vec<DiscoveredTopic>,
    /// Recent observed Kafka `CloudEvents`.
    pub cloudevents: Vec<ObservedCloudEvent>,
    /// Recent flow hops across all services.
    pub messages: Vec<FlowMessage>,
}

struct InnerState {
    nodes: BTreeMap<String, TopologyNode>,
    edges: HashMap<(String, String), TopologyEdge>,
    topics: BTreeMap<String, DiscoveredTopic>,
    cloudevents: Vec<ObservedCloudEvent>,
    raw_records: HashMap<u64, RawKafkaRecord>,
    messages: Vec<FlowMessage>,
}

/// Thread-safe state store shared across HTTP handlers, OTLP ingest, and Kafka observers.
#[derive(Clone)]
pub struct InspectorState {
    kafka_brokers: String,
    flow_seq: Arc<AtomicU64>,
    ce_seq: Arc<AtomicU64>,
    inner: Arc<Mutex<InnerState>>,
    tx: broadcast::Sender<LiveUpdate>,
}

impl std::fmt::Debug for InspectorState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("InspectorState")
            .field("kafka_brokers", &self.kafka_brokers)
            .finish_non_exhaustive()
    }
}

impl InspectorState {
    /// Creates a new empty [`InspectorState`].
    #[must_use]
    pub fn new(kafka_brokers: impl Into<String>) -> Self {
        let (tx, _) = broadcast::channel(512);
        Self {
            kafka_brokers: kafka_brokers.into(),
            flow_seq: Arc::new(AtomicU64::new(0)),
            ce_seq: Arc::new(AtomicU64::new(0)),
            inner: Arc::new(Mutex::new(InnerState {
                nodes: BTreeMap::new(),
                edges: HashMap::new(),
                topics: BTreeMap::new(),
                cloudevents: Vec::new(),
                raw_records: HashMap::new(),
                messages: Vec::new(),
            })),
            tx,
        }
    }

    /// Returns the configured Kafka bootstrap servers string (empty when disabled).
    #[must_use]
    pub fn kafka_brokers(&self) -> &str {
        &self.kafka_brokers
    }

    /// Records a [`FlowMessage`], updates dynamic topology nodes/edges, and broadcasts it.
    #[must_use]
    pub fn record_flow(&self, req: IngestFlowRequest) -> FlowMessage {
        let now = Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Millis, true);
        let correlation_id = if req.correlation_id.is_empty() {
            extract_trace_id(&req.traceparent).unwrap_or_else(|| "ungrouped".to_owned())
        } else {
            req.correlation_id
        };

        let msg = FlowMessage {
            seq: self.flow_seq.fetch_add(1, Ordering::Relaxed) + 1,
            timestamp: now.clone(),
            service: if req.service.is_empty() {
                req.from.clone()
            } else {
                req.service
            },
            correlation_id,
            traceparent: req.traceparent,
            from: req.from,
            to: req.to,
            protocol: req.protocol,
            kind: req.kind,
            summary: req.summary,
            duration_ms: req.duration_ms,
            payload: req.payload,
        };

        if let Ok(mut guard) = self.inner.lock() {
            touch_node(&mut guard.nodes, &msg.from, &now);
            touch_node(&mut guard.nodes, &msg.to, &now);

            let edge_key = (msg.from.clone(), msg.to.clone());
            let edge = guard.edges.entry(edge_key).or_insert_with(|| TopologyEdge {
                from: msg.from.clone(),
                to: msg.to.clone(),
                protocols: Vec::new(),
                count: 0,
                last_summary: String::new(),
                last_kind: String::new(),
            });
            edge.count += 1;
            edge.last_summary.clone_from(&msg.summary);
            edge.last_kind.clone_from(&msg.kind);
            if !edge.protocols.contains(&msg.protocol) {
                edge.protocols.push(msg.protocol.clone());
            }

            if guard.messages.len() >= MAX_MESSAGES {
                guard.messages.remove(0);
            }
            guard.messages.push(msg.clone());
        }

        let _ = self.tx.send(LiveUpdate::Flow(msg.clone()));
        msg
    }

    /// Records a decoded generic Kafka `CloudEvent`, retains its raw bytes/headers for
    /// DLQ replay, and increments topic counters.
    #[must_use]
    pub fn record_cloudevent(&self, input: RecordCloudEventInput) -> ObservedCloudEvent {
        let now = Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Millis, true);
        let seq = self.ce_seq.fetch_add(1, Ordering::Relaxed) + 1;
        let is_dlq = is_dlq_topic(&input.topic);

        let raw_record = RawKafkaRecord {
            seq,
            ce_id: input.ce_id.clone(),
            topic: input.topic.clone(),
            key: input.raw_key,
            payload: input.raw_payload,
            headers: input.raw_headers,
            dlq_original_topic: input.dlq.original_topic.clone(),
        };

        let record = ObservedCloudEvent {
            seq,
            observed_at: now,
            topic: input.topic.clone(),
            partition: input.partition,
            offset: input.offset,
            partition_key: input.partition_key,
            ce_id: input.ce_id,
            ce_type: input.ce_type,
            ce_source: input.ce_source,
            ce_subject: input.ce_subject,
            correlation_id: input.correlation_id,
            traceparent: input.traceparent,
            attributes: input.attributes,
            data_preview: input.data_preview,
            payload_bytes: input.payload_bytes,
            is_dlq,
            dlq_original_topic: input.dlq.original_topic,
            dlq_error_reason: input.dlq.error_reason,
            dlq_attempts: input.dlq.attempts,
        };

        if let Ok(mut guard) = self.inner.lock() {
            if let Some(t) = guard.topics.get_mut(&input.topic) {
                t.message_count += 1;
            }
            if guard.cloudevents.len() >= MAX_CLOUDEVENTS {
                let evicted = guard.cloudevents.remove(0);
                guard.raw_records.remove(&evicted.seq);
            }
            guard.raw_records.insert(seq, raw_record);
            guard.cloudevents.push(record.clone());
        }

        let _ = self.tx.send(LiveUpdate::CloudEvent(record.clone()));
        record
    }

    /// Looks up a retained [`RawKafkaRecord`] by sequence number or `CloudEvent` ID for DLQ replay.
    #[must_use]
    pub fn find_raw_record(&self, seq: Option<u64>, ce_id: Option<&str>) -> Option<RawKafkaRecord> {
        let guard = self.inner.lock().ok()?;
        if let Some(s) = seq {
            return guard.raw_records.get(&s).cloned();
        }
        if let Some(id) = ce_id {
            return guard.raw_records.values().find(|r| r.ce_id == id).cloned();
        }
        None
    }

    /// Returns all recorded [`FlowMessage`]s where `from == node_id` or `to == node_id`.
    #[must_use]
    pub fn filter_messages_for_node(&self, node_id: &str) -> Vec<FlowMessage> {
        self.inner.lock().map_or_else(
            |_| Vec::new(),
            |guard| {
                guard
                    .messages
                    .iter()
                    .filter(|m| m.from == node_id || m.to == node_id)
                    .cloned()
                    .collect()
            },
        )
    }

    /// Replaces the discovered Kafka topics metadata (preserving observed message counts).
    pub fn update_topics(&self, discovered: Vec<(String, usize, bool)>) {
        let topics_vec = if let Ok(mut guard) = self.inner.lock() {
            let mut next = BTreeMap::new();
            for (name, partitions, subscribed) in discovered {
                let prev_count = guard.topics.get(&name).map_or(0, |t| t.message_count);
                let is_dlq = is_dlq_topic(&name);
                next.insert(
                    name.clone(),
                    DiscoveredTopic {
                        name,
                        partitions,
                        subscribed,
                        message_count: prev_count,
                        is_dlq,
                    },
                );
            }
            guard.topics = next;
            guard.topics.values().cloned().collect::<Vec<_>>()
        } else {
            return;
        };

        let _ = self.tx.send(LiveUpdate::Topics(topics_vec));
    }

    /// Returns a full snapshot of discovered topology, topics, `CloudEvents`, and flows.
    #[must_use]
    pub fn snapshot(&self) -> InspectorSnapshot {
        if let Ok(guard) = self.inner.lock() {
            let mut edges: Vec<TopologyEdge> = guard.edges.values().cloned().collect();
            edges.sort_by(|a, b| a.from.cmp(&b.from).then_with(|| a.to.cmp(&b.to)));
            InspectorSnapshot {
                kafka_brokers: self.kafka_brokers.clone(),
                nodes: guard.nodes.values().cloned().collect(),
                edges,
                topics: guard.topics.values().cloned().collect(),
                cloudevents: guard.cloudevents.clone(),
                messages: guard.messages.clone(),
            }
        } else {
            InspectorSnapshot {
                kafka_brokers: self.kafka_brokers.clone(),
                nodes: Vec::new(),
                edges: Vec::new(),
                topics: Vec::new(),
                cloudevents: Vec::new(),
                messages: Vec::new(),
            }
        }
    }

    /// Clears recorded flows, `CloudEvents`, raw replay records, and discovered topology
    /// nodes/edges (keeping discovered Kafka topics intact).
    pub fn clear(&self) {
        if let Ok(mut guard) = self.inner.lock() {
            guard.nodes.clear();
            guard.edges.clear();
            guard.cloudevents.clear();
            guard.raw_records.clear();
            guard.messages.clear();
            for t in guard.topics.values_mut() {
                t.message_count = 0;
            }
        }
    }

    /// Subscribes to live SSE updates.
    #[must_use]
    pub fn subscribe(&self) -> broadcast::Receiver<LiveUpdate> {
        self.tx.subscribe()
    }
}

/// Returns `true` when `topic` follows the Chronos Dead-Letter Queue suffix convention (`*.dlq`).
#[must_use]
pub fn is_dlq_topic(topic: &str) -> bool {
    std::path::Path::new(topic)
        .extension()
        .is_some_and(|ext| ext.eq_ignore_ascii_case("dlq"))
}

/// Extracts Chronos DLQ metadata from a Kafka header map.
///
/// Supports both `chronos_dlq_*` headers and `x-chronos-dlq-*` headers emitted by
/// `chronos-broker-kafka`.
#[must_use]
pub fn extract_dlq_metadata(headers: &Map<String, Value>) -> DlqMetadata {
    let get_str = |keys: &[&str]| -> Option<String> {
        keys.iter()
            .find_map(|k| headers.get(*k).and_then(Value::as_str))
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(ToOwned::to_owned)
    };

    let original_topic = get_str(&["chronos_dlq_original_topic", "x-chronos-dlq-original-topic"]);
    let error_reason = get_str(&[
        "chronos_dlq_error_reason",
        "x-chronos-dlq-reason",
        "x-chronos-dlq-error-reason",
    ]);
    let attempts = get_str(&["chronos_dlq_attempts", "x-chronos-dlq-attempts"])
        .and_then(|v| v.parse::<u32>().ok());

    DlqMetadata {
        original_topic,
        error_reason,
        attempts,
    }
}

fn touch_node(nodes: &mut BTreeMap<String, TopologyNode>, id: &str, now: &str) {
    let entry = nodes.entry(id.to_owned()).or_insert_with(|| TopologyNode {
        id: id.to_owned(),
        role: infer_node_role(id).to_owned(),
        message_count: 0,
        last_seen: now.to_owned(),
    });
    entry.message_count += 1;
    now.clone_into(&mut entry.last_seen);
}

/// Infers a visual topology layer (`client`, `broker`, `database`, `service`) from node name.
#[must_use]
pub fn infer_node_role(node_id: &str) -> &'static str {
    let lower = node_id.to_ascii_lowercase();
    if lower == "client" || lower.contains("gateway") || lower.contains("browser") {
        "client"
    } else if lower == "kafka"
        || lower.starts_with("kafka:")
        || lower.starts_with("topic:")
        || lower.contains("redpanda")
        || lower.contains("broker")
    {
        "broker"
    } else if lower.contains("db")
        || lower.contains("postgres")
        || lower.contains("store")
        || lower.contains("redis")
    {
        "database"
    } else {
        "service"
    }
}

/// Extracts the 32-hex W3C `trace_id` from a `traceparent` header if valid.
#[must_use]
pub fn extract_trace_id(traceparent: &str) -> Option<String> {
    let parts: Vec<&str> = traceparent.split('-').collect();
    if parts.len() == 4 && parts[1].len() == 32 {
        Some(parts[1].to_owned())
    } else {
        None
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    #[test]
    fn dlq_header_extraction_supports_chronos_and_x_headers() {
        let mut h1 = Map::new();
        h1.insert(
            "chronos_dlq_original_topic".to_owned(),
            Value::String("orders.events".to_owned()),
        );
        h1.insert(
            "chronos_dlq_error_reason".to_owned(),
            Value::String("inventory timeout".to_owned()),
        );
        h1.insert(
            "chronos_dlq_attempts".to_owned(),
            Value::String("3".to_owned()),
        );

        let meta1 = extract_dlq_metadata(&h1);
        assert_eq!(meta1.original_topic.as_deref(), Some("orders.events"));
        assert_eq!(meta1.error_reason.as_deref(), Some("inventory timeout"));
        assert_eq!(meta1.attempts, Some(3));

        let mut h2 = Map::new();
        h2.insert(
            "x-chronos-dlq-original-topic".to_owned(),
            Value::String("payments.events".to_owned()),
        );
        h2.insert(
            "x-chronos-dlq-reason".to_owned(),
            Value::String("deserialization failed".to_owned()),
        );
        h2.insert(
            "x-chronos-dlq-attempts".to_owned(),
            Value::String("5".to_owned()),
        );

        let meta2 = extract_dlq_metadata(&h2);
        assert_eq!(meta2.original_topic.as_deref(), Some("payments.events"));
        assert_eq!(
            meta2.error_reason.as_deref(),
            Some("deserialization failed")
        );
        assert_eq!(meta2.attempts, Some(5));
    }

    #[test]
    fn topic_metadata_marks_dlq_flag() {
        let state = InspectorState::new("localhost:9092");
        state.update_topics(vec![
            ("orders.events".to_owned(), 6, true),
            ("orders.events.dlq".to_owned(), 3, true),
        ]);

        let snap = state.snapshot();
        assert_eq!(snap.topics.len(), 2);

        let normal = snap
            .topics
            .iter()
            .find(|t| t.name == "orders.events")
            .expect("normal topic");
        assert!(!normal.is_dlq);
        assert_eq!(normal.partitions, 6);

        let dlq = snap
            .topics
            .iter()
            .find(|t| t.name == "orders.events.dlq")
            .expect("dlq topic");
        assert!(dlq.is_dlq);
        assert_eq!(dlq.partitions, 3);
    }

    #[test]
    fn record_cloudevent_retains_raw_record_for_replay() {
        let state = InspectorState::new("localhost:9092");
        let observed = state.record_cloudevent(RecordCloudEventInput {
            topic: "orders.events.dlq".to_owned(),
            partition: 1,
            offset: 42,
            partition_key: "order-123".to_owned(),
            ce_id: "evt-abc".to_owned(),
            ce_type: "com.example.order.created".to_owned(),
            ce_source: "chronos://order-svc".to_owned(),
            ce_subject: "order-123".to_owned(),
            correlation_id: "corr-1".to_owned(),
            traceparent: String::new(),
            attributes: json!({}),
            data_preview: "{\"id\":\"order-123\"}".to_owned(),
            payload_bytes: 18,
            dlq: DlqMetadata {
                original_topic: Some("orders.events".to_owned()),
                error_reason: Some("db unavailable".to_owned()),
                attempts: Some(4),
            },
            raw_key: Some(b"order-123".to_vec()),
            raw_payload: b"raw-bytes".to_vec(),
            raw_headers: vec![(
                "chronos_dlq_original_topic".to_owned(),
                b"orders.events".to_vec(),
            )],
        });

        assert!(observed.is_dlq);
        assert_eq!(
            observed.dlq_original_topic.as_deref(),
            Some("orders.events")
        );
        assert_eq!(observed.dlq_error_reason.as_deref(), Some("db unavailable"));
        assert_eq!(observed.dlq_attempts, Some(4));

        let by_seq = state
            .find_raw_record(Some(observed.seq), None)
            .expect("raw record by seq");
        assert_eq!(by_seq.payload, b"raw-bytes");
        assert_eq!(by_seq.key.as_deref(), Some(b"order-123".as_slice()));

        let by_id = state
            .find_raw_record(None, Some("evt-abc"))
            .expect("raw record by ce_id");
        assert_eq!(by_id.seq, observed.seq);

        state.clear();
        assert!(state.find_raw_record(Some(observed.seq), None).is_none());
    }

    #[test]
    fn filter_messages_for_node_matches_incoming_and_outgoing() {
        let state = InspectorState::new("");
        let _ = state.record_flow(IngestFlowRequest {
            service: "gateway".to_owned(),
            correlation_id: "c1".to_owned(),
            traceparent: String::new(),
            from: "gateway".to_owned(),
            to: "order-svc".to_owned(),
            protocol: "gRPC".to_owned(),
            kind: "request".to_owned(),
            summary: "CreateOrder".to_owned(),
            duration_ms: Some(12),
            payload: json!({}),
        });
        let _ = state.record_flow(IngestFlowRequest {
            service: "order-svc".to_owned(),
            correlation_id: "c1".to_owned(),
            traceparent: String::new(),
            from: "order-svc".to_owned(),
            to: "kafka:orders.events".to_owned(),
            protocol: "CloudEvent".to_owned(),
            kind: "event".to_owned(),
            summary: "OrderCreated".to_owned(),
            duration_ms: None,
            payload: json!({}),
        });
        let _ = state.record_flow(IngestFlowRequest {
            service: "billing-svc".to_owned(),
            correlation_id: "c2".to_owned(),
            traceparent: String::new(),
            from: "billing-svc".to_owned(),
            to: "billing-db".to_owned(),
            protocol: "WriteDB".to_owned(),
            kind: "request".to_owned(),
            summary: "InsertInvoice".to_owned(),
            duration_ms: Some(4),
            payload: json!({}),
        });

        let order_hops = state.filter_messages_for_node("order-svc");
        assert_eq!(order_hops.len(), 2);
        assert!(
            order_hops
                .iter()
                .all(|m| m.from == "order-svc" || m.to == "order-svc")
        );

        let billing_hops = state.filter_messages_for_node("billing-db");
        assert_eq!(billing_hops.len(), 1);
        assert_eq!(billing_hops[0].from, "billing-svc");
    }
}
