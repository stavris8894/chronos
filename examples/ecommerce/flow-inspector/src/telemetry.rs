//! Live telemetry hub and `tracing_subscriber::Layer` capturing structured
//! `target: "chronos.flow"` events emitted by all independent microservices
//! (`order-svc`, `inventory-svc`, `payment-svc`, `notification-svc`) with zero
//! UI coupling inside the services themselves.

use std::fmt;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use chrono::Utc;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use tokio::sync::broadcast;
use tracing::field::{Field, Visit};
use tracing::{Event, Subscriber};
use tracing_subscriber::Layer;
use tracing_subscriber::layer::Context;

const MAX_HISTORY: usize = 500;

/// Target name used by Chronos microservices for structured flow observability events.
pub const FLOW_EVENT_TARGET: &str = "chronos.flow";

/// Single observable hop/message between two components in the Chronos topology.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FlowMessage {
    /// Monotonically increasing display sequence number.
    pub seq: u64,
    /// UTC ISO-8601 timestamp when the hop occurred.
    pub timestamp: String,
    /// Correlation ID tying together all hops in one distributed flow.
    pub correlation_id: String,
    /// W3C `traceparent` header propagated across services.
    pub traceparent: String,
    /// Source node ID (`client`, `order-svc`, `inventory-svc`, `payment-svc`, `write-db`, `read-db`, `kafka`, `notification-svc`).
    pub from: String,
    /// Target node ID.
    pub to: String,
    /// Transport or engine layer (`gRPC`, `Saga`, `WriteDB`, `ReadDB`, `Projection`, `Compaction`, `CloudEvent`, `Inbox`, `Idempotency`).
    pub protocol: String,
    /// Visual semantic kind (`request`, `response`, `compensate`, `error`, `event`).
    pub kind: String,
    /// Concise human-readable arrow label.
    pub summary: String,
    /// Optional hop duration in milliseconds.
    pub duration_ms: Option<u64>,
    /// Structured JSON inspection payload (Protobuf fields, `CloudEvent` headers, etc.).
    pub payload: Value,
}

/// Thread-safe event hub storing recent [`FlowMessage`] history and broadcasting
/// live updates to connected SSE UI clients.
#[derive(Debug)]
pub struct TelemetryHub {
    seq: AtomicU64,
    history: Mutex<Vec<FlowMessage>>,
    tx: broadcast::Sender<FlowMessage>,
}

impl Default for TelemetryHub {
    fn default() -> Self {
        Self::new()
    }
}

impl TelemetryHub {
    /// Creates an empty [`TelemetryHub`].
    #[must_use]
    pub fn new() -> Self {
        let (tx, _) = broadcast::channel(256);
        Self {
            seq: AtomicU64::new(0),
            history: Mutex::new(Vec::new()),
            tx,
        }
    }

    /// Records a new [`FlowMessage`] synchronously and broadcasts it to all active SSE clients.
    #[allow(clippy::too_many_arguments)]
    pub fn record(
        &self,
        correlation_id: impl Into<String>,
        traceparent: impl Into<String>,
        from: impl Into<String>,
        to: impl Into<String>,
        protocol: impl Into<String>,
        kind: impl Into<String>,
        summary: impl Into<String>,
        duration_ms: Option<u64>,
        payload: Value,
    ) -> FlowMessage {
        let msg = FlowMessage {
            seq: self.seq.fetch_add(1, Ordering::Relaxed) + 1,
            timestamp: Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Millis, true),
            correlation_id: correlation_id.into(),
            traceparent: traceparent.into(),
            from: from.into(),
            to: to.into(),
            protocol: protocol.into(),
            kind: kind.into(),
            summary: summary.into(),
            duration_ms,
            payload,
        };

        if let Ok(mut guard) = self.history.lock() {
            if guard.len() >= MAX_HISTORY {
                guard.remove(0);
            }
            guard.push(msg.clone());
        }

        let _ = self.tx.send(msg.clone());
        msg
    }

    /// Returns a snapshot of all recorded messages.
    #[must_use]
    pub fn history(&self) -> Vec<FlowMessage> {
        self.history
            .lock()
            .map(|guard| guard.clone())
            .unwrap_or_default()
    }

    /// Clears recorded message history.
    pub fn clear(&self) {
        if let Ok(mut guard) = self.history.lock() {
            guard.clear();
        }
    }

    /// Subscribes to live [`FlowMessage`] broadcasts.
    #[must_use]
    pub fn subscribe(&self) -> broadcast::Receiver<FlowMessage> {
        self.tx.subscribe()
    }
}

/// `tracing_subscriber::Layer` capturing structured `target: "chronos.flow"` events
/// from any independent microservice and forwarding them into [`TelemetryHub`].
#[derive(Debug, Clone)]
pub struct TracingFlowLayer {
    hub: Arc<TelemetryHub>,
}

impl TracingFlowLayer {
    /// Creates a new [`TracingFlowLayer`] feeding `hub`.
    #[must_use]
    pub const fn new(hub: Arc<TelemetryHub>) -> Self {
        Self { hub }
    }
}

#[derive(Default)]
struct FlowFieldVisitor {
    correlation_id: String,
    traceparent: String,
    from: String,
    to: String,
    protocol: String,
    kind: String,
    summary: String,
    duration_ms: Option<u64>,
    payload: Map<String, Value>,
}

impl FlowFieldVisitor {
    fn record_string_field(&mut self, name: &str, value: String) {
        match name {
            "correlation_id" => self.correlation_id = value,
            "traceparent" => self.traceparent = value,
            "from" => self.from = value,
            "to" => self.to = value,
            "protocol" => self.protocol = value,
            "kind" => self.kind = value,
            "summary" => self.summary = value,
            "message" => {}
            other => {
                if !value.is_empty() {
                    self.payload.insert(other.to_owned(), Value::String(value));
                }
            }
        }
    }
}

impl Visit for FlowFieldVisitor {
    fn record_str(&mut self, field: &Field, value: &str) {
        self.record_string_field(field.name(), value.to_owned());
    }

    fn record_u64(&mut self, field: &Field, value: u64) {
        if field.name() == "duration_ms" {
            self.duration_ms = Some(value);
        } else {
            self.payload
                .insert(field.name().to_owned(), Value::from(value));
        }
    }

    fn record_i64(&mut self, field: &Field, value: i64) {
        self.payload
            .insert(field.name().to_owned(), Value::from(value));
    }

    fn record_bool(&mut self, field: &Field, value: bool) {
        self.payload
            .insert(field.name().to_owned(), Value::from(value));
    }

    fn record_debug(&mut self, field: &Field, value: &dyn fmt::Debug) {
        self.record_string_field(field.name(), format!("{value:?}"));
    }
}

impl<S: Subscriber> Layer<S> for TracingFlowLayer {
    fn on_event(&self, event: &Event<'_>, _ctx: Context<'_, S>) {
        if event.metadata().target() != FLOW_EVENT_TARGET {
            return;
        }
        let mut visitor = FlowFieldVisitor::default();
        event.record(&mut visitor);

        if visitor.from.is_empty() || visitor.to.is_empty() {
            return;
        }

        self.hub.record(
            visitor.correlation_id,
            visitor.traceparent,
            visitor.from,
            visitor.to,
            visitor.protocol,
            visitor.kind,
            visitor.summary,
            visitor.duration_ms,
            Value::Object(visitor.payload),
        );
    }
}
