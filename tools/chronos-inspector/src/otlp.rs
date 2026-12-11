//! OpenTelemetry **OTLP/HTTP JSON** (`POST /v1/traces`) receiver.
//!
//! Allows any OpenTelemetry-instrumented microservice (Rust, Go, Java, Node, etc.)
//! to point `OTEL_EXPORTER_OTLP_ENDPOINT` directly at **Chronos Flow Inspector**
//! and automatically populate the live dynamic topology and sequence diagrams.

use serde_json::{Map, Value};

use crate::state::{IngestFlowRequest, InspectorState};

/// Parses a standard OTLP/HTTP JSON `ExportTraceServiceRequest` body and records
/// each span into [`InspectorState`], returning the number of ingested spans.
#[allow(clippy::too_many_lines)]
pub fn ingest_otlp_json(payload: &Value, state: &InspectorState) -> usize {
    let Some(resource_spans) = payload.get("resourceSpans").and_then(Value::as_array) else {
        return 0;
    };

    let mut count = 0usize;

    for rs in resource_spans {
        let resource_attrs = extract_otlp_attrs(
            rs.get("resource")
                .and_then(|r| r.get("attributes"))
                .and_then(Value::as_array),
        );
        let service_name = resource_attrs
            .get("service.name")
            .and_then(Value::as_str)
            .unwrap_or("unknown-service")
            .to_owned();

        let Some(scope_spans) = rs.get("scopeSpans").and_then(Value::as_array) else {
            continue;
        };

        for ss in scope_spans {
            let Some(spans) = ss.get("spans").and_then(Value::as_array) else {
                continue;
            };

            for span in spans {
                let attrs = extract_otlp_attrs(span.get("attributes").and_then(Value::as_array));

                let trace_id = span
                    .get("traceId")
                    .and_then(Value::as_str)
                    .unwrap_or_default();
                let span_id = span
                    .get("spanId")
                    .and_then(Value::as_str)
                    .unwrap_or_default();
                let traceparent = if trace_id.len() == 32 && span_id.len() == 16 {
                    format!("00-{trace_id}-{span_id}-01")
                } else {
                    String::new()
                };

                let correlation_id = attrs
                    .get("chronos.correlation_id")
                    .and_then(Value::as_str)
                    .map_or_else(|| trace_id.to_owned(), ToOwned::to_owned);

                let from = attrs
                    .get("chronos.from")
                    .and_then(Value::as_str)
                    .map_or_else(|| service_name.clone(), ToOwned::to_owned);

                let to = attrs
                    .get("chronos.to")
                    .and_then(Value::as_str)
                    .or_else(|| attrs.get("peer.service").and_then(Value::as_str))
                    .or_else(|| attrs.get("db.system").and_then(Value::as_str))
                    .or_else(|| {
                        attrs
                            .get("messaging.destination.name")
                            .and_then(Value::as_str)
                    })
                    .map_or_else(|| service_name.clone(), ToOwned::to_owned);

                let protocol = attrs
                    .get("chronos.protocol")
                    .and_then(Value::as_str)
                    .or_else(|| attrs.get("rpc.system").and_then(Value::as_str))
                    .or_else(|| attrs.get("messaging.system").and_then(Value::as_str))
                    .or_else(|| attrs.get("db.system").and_then(Value::as_str))
                    .unwrap_or("OTLP")
                    .to_owned();

                let status_code = span
                    .get("status")
                    .and_then(|s| s.get("code"))
                    .and_then(Value::as_u64)
                    .unwrap_or(0);
                let kind = attrs
                    .get("chronos.kind")
                    .and_then(Value::as_str)
                    .map_or_else(
                        || {
                            if status_code == 2 {
                                "error".to_owned()
                            } else {
                                "event".to_owned()
                            }
                        },
                        ToOwned::to_owned,
                    );

                let summary = span
                    .get("name")
                    .and_then(Value::as_str)
                    .unwrap_or("span")
                    .to_owned();

                let duration_ms = parse_span_duration_ms(span);

                let _ = state.record_flow(IngestFlowRequest {
                    service: service_name.clone(),
                    correlation_id,
                    traceparent,
                    from,
                    to,
                    protocol,
                    kind,
                    summary,
                    duration_ms,
                    payload: Value::Object(attrs),
                });
                count += 1;
            }
        }
    }

    count
}

fn extract_otlp_attrs(attrs: Option<&Vec<Value>>) -> Map<String, Value> {
    let mut out = Map::new();
    let Some(list) = attrs.map(Vec::as_slice) else {
        return out;
    };

    for item in list {
        let Some(key) = item.get("key").and_then(Value::as_str) else {
            continue;
        };
        let Some(val_obj) = item.get("value").and_then(Value::as_object) else {
            continue;
        };
        let extracted = val_obj
            .get("stringValue")
            .or_else(|| val_obj.get("intValue"))
            .or_else(|| val_obj.get("doubleValue"))
            .or_else(|| val_obj.get("boolValue"))
            .cloned()
            .unwrap_or(Value::Null);
        out.insert(key.to_owned(), extracted);
    }

    out
}

fn parse_span_duration_ms(span: &Value) -> Option<u64> {
    let start: u128 = span.get("startTimeUnixNano").and_then(|v| {
        v.as_str()
            .and_then(|s| s.parse().ok())
            .or_else(|| v.as_u64().map(u128::from))
    })?;
    let end: u128 = span.get("endTimeUnixNano").and_then(|v| {
        v.as_str()
            .and_then(|s| s.parse().ok())
            .or_else(|| v.as_u64().map(u128::from))
    })?;
    u64::try_from(end.saturating_sub(start) / 1_000_000).ok()
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    #[test]
    fn ingests_otlp_trace_and_discovers_topology_nodes() {
        let state = InspectorState::new("");
        let otlp = json!({
            "resourceSpans": [{
                "resource": {
                    "attributes": [{ "key": "service.name", "value": { "stringValue": "billing-svc" } }]
                },
                "scopeSpans": [{
                    "spans": [{
                        "traceId": "0123456789abcdef0123456789abcdef",
                        "spanId": "0123456789abcdef",
                        "name": "ChargeInvoice",
                        "startTimeUnixNano": "1000000000",
                        "endTimeUnixNano": "1015000000",
                        "attributes": [
                            { "key": "peer.service", "value": { "stringValue": "ledger-db" } },
                            { "key": "rpc.system", "value": { "stringValue": "gRPC" } }
                        ],
                        "status": { "code": 1 }
                    }]
                }]
            }]
        });

        let ingested = ingest_otlp_json(&otlp, &state);
        assert_eq!(ingested, 1);

        let snap = state.snapshot();
        assert_eq!(snap.nodes.len(), 2);
        assert_eq!(snap.edges.len(), 1);
        assert_eq!(snap.messages[0].duration_ms, Some(15));
        assert_eq!(snap.messages[0].from, "billing-svc");
        assert_eq!(snap.messages[0].to, "ledger-db");
    }
}
