//! Dynamic in-memory state hub for **Chronos Flow Inspector**.
//!
//! Tracks discovered topology nodes & edges, live flow hops, discovered Kafka
//! topics/partitions, and decoded CNCF `CloudEvents` v1.0 records, broadcasting
//! every new hop over SSE to connected browsers.

use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use chrono::Utc;
use serde::{Deserialize, Serialize};
use serde_json::Value;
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
    Value::Object(serde_json::Map::new())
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
                messages: Vec::new(),
            })),
            tx,
        }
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

    /// Records a decoded generic Kafka `CloudEvent` and increments topic counters.
    #[must_use]
    #[allow(clippy::too_many_arguments)]
    pub fn record_cloudevent(
        &self,
        topic: &str,
        partition: i32,
        offset: i64,
        partition_key: String,
        ce_id: String,
        ce_type: String,
        ce_source: String,
        ce_subject: String,
        correlation_id: String,
        traceparent: String,
        attributes: Value,
        data_preview: String,
        payload_bytes: usize,
    ) -> ObservedCloudEvent {
        let now = Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Millis, true);
        let record = ObservedCloudEvent {
            seq: self.ce_seq.fetch_add(1, Ordering::Relaxed) + 1,
            observed_at: now,
            topic: topic.to_owned(),
            partition,
            offset,
            partition_key,
            ce_id,
            ce_type,
            ce_source,
            ce_subject,
            correlation_id,
            traceparent,
            attributes,
            data_preview,
            payload_bytes,
        };

        if let Ok(mut guard) = self.inner.lock() {
            if let Some(t) = guard.topics.get_mut(topic) {
                t.message_count += 1;
            }
            if guard.cloudevents.len() >= MAX_CLOUDEVENTS {
                guard.cloudevents.remove(0);
            }
            guard.cloudevents.push(record.clone());
        }

        let _ = self.tx.send(LiveUpdate::CloudEvent(record.clone()));
        record
    }

    /// Replaces the discovered Kafka topics metadata (preserving observed message counts).
    pub fn update_topics(&self, discovered: Vec<(String, usize, bool)>) {
        let topics_vec = if let Ok(mut guard) = self.inner.lock() {
            let mut next = BTreeMap::new();
            for (name, partitions, subscribed) in discovered {
                let prev_count = guard.topics.get(&name).map_or(0, |t| t.message_count);
                next.insert(
                    name.clone(),
                    DiscoveredTopic {
                        name,
                        partitions,
                        subscribed,
                        message_count: prev_count,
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

    /// Clears recorded flows, `CloudEvents`, and discovered topology nodes/edges
    /// (keeping discovered Kafka topics intact).
    pub fn clear(&self) {
        if let Ok(mut guard) = self.inner.lock() {
            guard.nodes.clear();
            guard.edges.clear();
            guard.cloudevents.clear();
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
