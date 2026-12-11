//! Lightweight distributed telemetry exporter for the E-Commerce microservices.
//!
//! Captures structured `target: "chronos.flow"` tracing events emitted by any
//! microservice and forwards them asynchronously (non-blocking) to:
//! 1. **Flow Inspector UI** (`FLOW_INSPECTOR_URL`, e.g. `http://flow-inspector:3000`)
//!    via `POST /api/telemetry/ingest` so the Live Topology & Sequence Diagram show
//!    all inter-service hops across distributed Docker containers.
//! 2. **Jaeger / OpenTelemetry Collector** (`OTEL_EXPORTER_OTLP_ENDPOINT`, e.g.
//!    `http://jaeger:4318`) via standard OTLP/HTTP JSON (`POST /v1/traces`),
//!    preserving the exact W3C `traceparent` `traceId` & `parentSpanId` so all
//!    microservices stitch together into one unified distributed trace.

use std::fmt;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::net::TcpStream;
use tokio::sync::mpsc;
use tracing::field::{Field, Visit};
use tracing::{Event, Subscriber};
use tracing_subscriber::layer::{Context, SubscriberExt as _};
use tracing_subscriber::util::SubscriberInitExt as _;
use tracing_subscriber::{EnvFilter, Layer};
use uuid::Uuid;

/// Tracing target name used across Chronos microservices for flow observability events.
pub const FLOW_EVENT_TARGET: &str = "chronos.flow";

/// JSON payload posted to `flow-inspector`'s `POST /api/telemetry/ingest` endpoint.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct IngestFlowEvent {
    /// Service name that emitted this event.
    pub service: String,
    /// Correlation ID tying together all hops in one distributed flow.
    pub correlation_id: String,
    /// W3C `traceparent` header propagated across services.
    pub traceparent: String,
    /// Source node ID (`client`, `order-svc`, `inventory-svc`, `payment-svc`, etc.).
    pub from: String,
    /// Target node ID.
    pub to: String,
    /// Transport or engine layer (`gRPC`, `Saga`, `WriteDB`, `ReadDB`, `CloudEvent`, `Inbox`, etc.).
    pub protocol: String,
    /// Visual semantic kind (`request`, `response`, `compensate`, `error`, `event`).
    pub kind: String,
    /// Concise human-readable arrow label.
    pub summary: String,
    /// Optional hop duration in milliseconds.
    pub duration_ms: Option<u64>,
    /// Structured JSON inspection payload.
    pub payload: Value,
}

/// Non-blocking `tracing_subscriber::Layer` that ships `chronos.flow` events to
/// Flow Inspector and/or an OTLP/HTTP collector (Jaeger).
#[derive(Debug, Clone)]
pub struct RemoteTelemetryLayer {
    service_name: &'static str,
    tx: Option<mpsc::Sender<IngestFlowEvent>>,
}

impl RemoteTelemetryLayer {
    /// Creates a [`RemoteTelemetryLayer`] configured from `FLOW_INSPECTOR_URL` and
    /// `OTEL_EXPORTER_OTLP_ENDPOINT`.
    ///
    /// If neither environment variable is set, this layer is a zero-cost no-op.
    #[must_use]
    pub fn from_env(service_name: &'static str) -> Self {
        let inspector_url = std::env::var("FLOW_INSPECTOR_URL")
            .ok()
            .filter(|s| !s.trim().is_empty());
        let otlp_url = std::env::var("OTEL_EXPORTER_OTLP_ENDPOINT")
            .ok()
            .filter(|s| !s.trim().is_empty());

        Self::new(service_name, inspector_url, otlp_url)
    }

    /// Creates a [`RemoteTelemetryLayer`] with explicit optional endpoints.
    #[must_use]
    pub fn new(
        service_name: &'static str,
        inspector_url: Option<String>,
        otlp_url: Option<String>,
    ) -> Self {
        if inspector_url.is_none() && otlp_url.is_none() {
            return Self {
                service_name,
                tx: None,
            };
        }

        let (tx, mut rx) = mpsc::channel::<IngestFlowEvent>(512);
        let inspector_endpoint = inspector_url
            .map(|base| format!("{}/api/telemetry/ingest", base.trim_end_matches('/')));
        let otlp_endpoint = otlp_url.map(|base| {
            let trimmed = base.trim_end_matches('/');
            if trimmed.ends_with("/v1/traces") {
                trimmed.to_owned()
            } else {
                format!("{trimmed}/v1/traces")
            }
        });

        tokio::spawn(async move {
            while let Some(event) = rx.recv().await {
                if let Some(url) = &inspector_endpoint
                    && let Ok(body) = serde_json::to_string(&event)
                {
                    let _ = post_json(url, &body).await;
                }
                if let Some(url) = &otlp_endpoint {
                    let otlp_body = build_otlp_trace_json(&event);
                    let _ = post_json(url, &otlp_body).await;
                }
            }
        });

        Self {
            service_name,
            tx: Some(tx),
        }
    }
}

/// Initializes structured stdout logging plus remote Flow Inspector & Jaeger OTLP
/// trace shipping for a standalone Chronos microservice.
pub fn init_service_tracing(service_name: &'static str) {
    let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info"));
    tracing_subscriber::registry()
        .with(filter)
        .with(tracing_subscriber::fmt::layer())
        .with(RemoteTelemetryLayer::from_env(service_name))
        .init();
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
    extras: Map<String, Value>,
}

impl Visit for FlowFieldVisitor {
    fn record_u64(&mut self, field: &Field, value: u64) {
        if field.name() == "duration_ms" {
            self.duration_ms = Some(value);
        } else {
            self.extras
                .insert(field.name().to_owned(), Value::from(value));
        }
    }

    fn record_i64(&mut self, field: &Field, value: i64) {
        if field.name() == "duration_ms" && value >= 0 {
            self.duration_ms = u64::try_from(value).ok();
        } else {
            self.extras
                .insert(field.name().to_owned(), Value::from(value));
        }
    }

    fn record_bool(&mut self, field: &Field, value: bool) {
        self.extras
            .insert(field.name().to_owned(), Value::from(value));
    }

    fn record_str(&mut self, field: &Field, value: &str) {
        match field.name() {
            "correlation_id" => value.clone_into(&mut self.correlation_id),
            "traceparent" => value.clone_into(&mut self.traceparent),
            "from" => value.clone_into(&mut self.from),
            "to" => value.clone_into(&mut self.to),
            "protocol" => value.clone_into(&mut self.protocol),
            "kind" => value.clone_into(&mut self.kind),
            "summary" => value.clone_into(&mut self.summary),
            "message" => {}
            other => {
                self.extras
                    .insert(other.to_owned(), Value::String(value.to_owned()));
            }
        }
    }

    fn record_debug(&mut self, field: &Field, value: &dyn fmt::Debug) {
        let formatted = format!("{value:?}");
        let cleaned = formatted.trim_matches('"').to_owned();
        match field.name() {
            "correlation_id" => self.correlation_id = cleaned,
            "traceparent" => self.traceparent = cleaned,
            "from" => self.from = cleaned,
            "to" => self.to = cleaned,
            "protocol" => self.protocol = cleaned,
            "kind" => self.kind = cleaned,
            "summary" => self.summary = cleaned,
            "message" => {}
            other => {
                self.extras.insert(other.to_owned(), Value::String(cleaned));
            }
        }
    }
}

impl<S: Subscriber> Layer<S> for RemoteTelemetryLayer {
    fn on_event(&self, event: &Event<'_>, _ctx: Context<'_, S>) {
        let Some(tx) = &self.tx else {
            return;
        };
        if event.metadata().target() != FLOW_EVENT_TARGET {
            return;
        }

        let mut visitor = FlowFieldVisitor::default();
        event.record(&mut visitor);

        if visitor.from.is_empty() || visitor.to.is_empty() {
            return;
        }

        let payload = IngestFlowEvent {
            service: self.service_name.to_owned(),
            correlation_id: visitor.correlation_id,
            traceparent: visitor.traceparent,
            from: visitor.from,
            to: visitor.to,
            protocol: if visitor.protocol.is_empty() {
                "Event".to_owned()
            } else {
                visitor.protocol
            },
            kind: if visitor.kind.is_empty() {
                "event".to_owned()
            } else {
                visitor.kind
            },
            summary: visitor.summary,
            duration_ms: visitor.duration_ms,
            payload: Value::Object(visitor.extras),
        };

        let _ = tx.try_send(payload);
    }
}

/// Converts a [`IngestFlowEvent`] into a standard OTLP/HTTP JSON `ExportTraceServiceRequest`
/// so Jaeger stitches all microservices together under the same W3C `traceId`.
fn build_otlp_trace_json(event: &IngestFlowEvent) -> String {
    let (trace_id, parent_span_id) = parse_w3c_traceparent(&event.traceparent);
    let span_id = new_span_id();

    let end_nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos();
    let duration_nanos = u128::from(event.duration_ms.unwrap_or(1).max(1)) * 1_000_000;
    let start_nanos = end_nanos.saturating_sub(duration_nanos);

    let span_kind = match event.kind.as_str() {
        "request" => 3,                           // SPAN_KIND_CLIENT
        "response" | "error" | "compensate" => 2, // SPAN_KIND_SERVER
        _ => 4,                                   // SPAN_KIND_PRODUCER / event
    };

    let status_code = if event.kind == "error" { 2 } else { 1 }; // ERROR vs OK

    let mut attributes = vec![
        otlp_attr("chronos.correlation_id", &event.correlation_id),
        otlp_attr("chronos.from", &event.from),
        otlp_attr("chronos.to", &event.to),
        otlp_attr("chronos.protocol", &event.protocol),
        otlp_attr("chronos.kind", &event.kind),
    ];

    if let Value::Object(map) = &event.payload {
        for (k, v) in map {
            let val_str = match v {
                Value::String(s) => s.clone(),
                other => other.to_string(),
            };
            attributes.push(otlp_attr(&format!("chronos.{k}"), &val_str));
        }
    }

    let mut span = json!({
        "traceId": trace_id,
        "spanId": span_id,
        "name": format!("{} -> {}: {}", event.from, event.to, event.summary),
        "kind": span_kind,
        "startTimeUnixNano": start_nanos.to_string(),
        "endTimeUnixNano": end_nanos.to_string(),
        "attributes": attributes,
        "status": { "code": status_code }
    });

    if let Some(parent) = parent_span_id
        && let Some(obj) = span.as_object_mut()
    {
        obj.insert("parentSpanId".to_owned(), Value::String(parent));
    }

    json!({
        "resourceSpans": [{
            "resource": {
                "attributes": [
                    otlp_attr("service.name", &event.service)
                ]
            },
            "scopeSpans": [{
                "scope": {
                    "name": "chronos.flow",
                    "version": "0.1.0"
                },
                "spans": [span]
            }]
        }]
    })
    .to_string()
}

fn otlp_attr(key: &str, value: &str) -> Value {
    json!({
        "key": key,
        "value": { "stringValue": value }
    })
}

fn parse_w3c_traceparent(traceparent: &str) -> (String, Option<String>) {
    let parts: Vec<&str> = traceparent.split('-').collect();
    if parts.len() == 4
        && parts[1].len() == 32
        && parts[1].bytes().all(|b| b.is_ascii_hexdigit())
        && parts[2].len() == 16
        && parts[2].bytes().all(|b| b.is_ascii_hexdigit())
    {
        return (
            parts[1].to_ascii_lowercase(),
            Some(parts[2].to_ascii_lowercase()),
        );
    }

    let fallback_trace = Uuid::new_v4().simple().to_string();
    (fallback_trace, None)
}

fn new_span_id() -> String {
    let full = Uuid::new_v4().simple().to_string();
    full[..16].to_owned()
}

/// Minimal async HTTP/1.1 JSON POST over TCP (no extra HTTP client crate required).
async fn post_json(url: &str, body: &str) -> Result<(), ()> {
    let stripped = url.strip_prefix("http://").ok_or(())?;
    let (host_port, path) = match stripped.find('/') {
        Some(idx) => (&stripped[..idx], &stripped[idx..]),
        None => (stripped, "/"),
    };

    let connect_addr = if host_port.contains(':') {
        host_port.to_owned()
    } else {
        format!("{host_port}:80")
    };

    let mut stream =
        tokio::time::timeout(Duration::from_secs(2), TcpStream::connect(&connect_addr))
            .await
            .map_err(|_| ())?
            .map_err(|_| ())?;

    let request = format!(
        "POST {path} HTTP/1.1\r\nHost: {host_port}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );

    tokio::time::timeout(Duration::from_secs(2), stream.write_all(request.as_bytes()))
        .await
        .map_err(|_| ())?
        .map_err(|_| ())?;

    let mut buf = [0_u8; 256];
    let _ = tokio::time::timeout(Duration::from_secs(2), stream.read(&mut buf)).await;
    Ok(())
}
