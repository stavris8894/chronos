//! Axum HTTP + SSE server for the standalone **Chronos Flow Inspector UI**.

use std::convert::Infallible;
use std::time::Duration;

use axum::extract::{Path, Query, State};
use axum::http::{StatusCode, header};
use axum::response::sse::{Event, KeepAlive, Sse};
use axum::response::{Html, IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use serde::Deserialize;
use serde_json::{Value, json};
use tokio_stream::StreamExt as _;
use tokio_stream::wrappers::BroadcastStream;

use crate::kafka::{
    PublishMessageRequest, fetch_consumer_group_lag, fetch_consumer_groups, fetch_topic_details,
    fetch_topic_messages, publish_topic_message, replay_dlq_record,
};
use crate::otlp::ingest_otlp_json;
use crate::state::{IngestFlowRequest, InspectorSnapshot, InspectorState, RawKafkaRecord};

const INDEX_HTML: &str = include_str!("../ui/index.html");
const TOKENS_CSS: &str = include_str!("../ui/styles/tokens.css");
const LAYOUT_CSS: &str = include_str!("../ui/styles/layout.css");
const COMPONENTS_CSS: &str = include_str!("../ui/styles/components.css");

const JS_STATE: &str = include_str!("../ui/js/state.js");
const JS_API: &str = include_str!("../ui/js/api.js");
const JS_INSPECTOR: &str = include_str!("../ui/js/inspector.js");
const JS_TOPOLOGY: &str = include_str!("../ui/js/topology.js");
const JS_SEQUENCE: &str = include_str!("../ui/js/sequence.js");
const JS_TABLES: &str = include_str!("../ui/js/tables.js");
const JS_TOPICS: &str = include_str!("../ui/js/topics.js");
const JS_MAIN: &str = include_str!("../ui/js/main.js");

/// Query parameters for `GET /api/kafka/topics/{topic}/messages`.
#[derive(Debug, Clone, Deserialize)]
pub struct TopicMessagesQuery {
    /// Optional single partition to inspect.
    #[serde(default)]
    pub partition: Option<i32>,
    /// Maximum number of messages to return (default 50, max 200).
    #[serde(default)]
    pub limit: Option<usize>,
}

/// Request body for `POST /api/kafka/dlq/replay`.
#[derive(Debug, Clone, Deserialize)]
pub struct ReplayDlqRequest {
    /// Observed `CloudEvent` sequence number.
    #[serde(default)]
    pub seq: Option<u64>,
    /// Observed `CloudEvent` ID (fallback when `seq` is omitted).
    #[serde(default)]
    pub ce_id: Option<String>,
    /// Optional explicit target topic (defaults to `chronos_dlq_original_topic` or strips `.dlq`).
    #[serde(default)]
    pub target_topic: Option<String>,
}

/// Builds the Axum [`Router`] for the standalone Chronos Flow Inspector.
pub fn build_router(state: InspectorState) -> Router {
    Router::new()
        .route("/", get(serve_index))
        .route("/styles/{file}", get(serve_style))
        .route("/js/{file}", get(serve_script))
        .route("/api/state", get(get_state))
        .route("/api/events", get(stream_events))
        .route("/api/kafka/topics/{topic}", get(get_topic_details))
        .route(
            "/api/kafka/topics/{topic}/messages",
            get(get_topic_messages),
        )
        .route("/api/kafka/topics/{topic}/publish", post(publish_to_topic))
        .route("/api/kafka/groups", get(get_consumer_groups))
        .route("/api/kafka/groups/{group}/lag", get(get_consumer_group_lag))
        .route("/api/kafka/dlq/replay", post(replay_dlq))
        .route("/api/telemetry/ingest", post(ingest_flow))
        .route("/v1/traces", post(ingest_otlp))
        .route("/api/actions/clear", post(clear_state))
        .with_state(state)
}

async fn serve_index() -> Html<&'static str> {
    Html(INDEX_HTML)
}

async fn serve_style(Path(file): Path<String>) -> impl IntoResponse {
    let body = match file.as_str() {
        "tokens.css" => TOKENS_CSS,
        "layout.css" => LAYOUT_CSS,
        "components.css" => COMPONENTS_CSS,
        _ => return (StatusCode::NOT_FOUND, "stylesheet not found").into_response(),
    };
    ([(header::CONTENT_TYPE, "text/css; charset=utf-8")], body).into_response()
}

async fn serve_script(Path(file): Path<String>) -> impl IntoResponse {
    let body = match file.as_str() {
        "state.js" => JS_STATE,
        "api.js" => JS_API,
        "inspector.js" => JS_INSPECTOR,
        "topology.js" => JS_TOPOLOGY,
        "sequence.js" => JS_SEQUENCE,
        "tables.js" => JS_TABLES,
        "topics.js" => JS_TOPICS,
        "main.js" => JS_MAIN,
        _ => return (StatusCode::NOT_FOUND, "script not found").into_response(),
    };
    (
        [(
            header::CONTENT_TYPE,
            "application/javascript; charset=utf-8",
        )],
        body,
    )
        .into_response()
}

async fn get_state(State(state): State<InspectorState>) -> Json<InspectorSnapshot> {
    Json(state.snapshot())
}

async fn get_topic_details(
    State(state): State<InspectorState>,
    Path(topic): Path<String>,
) -> Response {
    let brokers = state.kafka_brokers();
    if brokers.is_empty() {
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(json!({ "error": "Kafka observer is not configured (CHRONOS_KAFKA_BROKERS is empty)" })),
        )
            .into_response();
    }

    match fetch_topic_details(brokers, &topic).await {
        Ok(details) => (StatusCode::OK, Json(details)).into_response(),
        Err(err) => {
            let status = if err.contains("not found") {
                StatusCode::NOT_FOUND
            } else {
                StatusCode::BAD_GATEWAY
            };
            (status, Json(json!({ "error": err }))).into_response()
        }
    }
}

async fn get_topic_messages(
    State(state): State<InspectorState>,
    Path(topic): Path<String>,
    Query(query): Query<TopicMessagesQuery>,
) -> Response {
    let brokers = state.kafka_brokers();
    if brokers.is_empty() {
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(json!({ "error": "Kafka observer is not configured (CHRONOS_KAFKA_BROKERS is empty)" })),
        )
            .into_response();
    }

    let limit = query.limit.unwrap_or(50);
    match fetch_topic_messages(brokers, &topic, query.partition, limit).await {
        Ok(result) => (StatusCode::OK, Json(result)).into_response(),
        Err(err) => {
            let status = if err.contains("not found") {
                StatusCode::NOT_FOUND
            } else {
                StatusCode::BAD_GATEWAY
            };
            (status, Json(json!({ "error": err }))).into_response()
        }
    }
}

async fn get_consumer_groups(State(state): State<InspectorState>) -> Response {
    let brokers = state.kafka_brokers();
    if brokers.is_empty() {
        return (
            StatusCode::OK,
            Json(json!({ "kafka_enabled": false, "groups": [] })),
        )
            .into_response();
    }

    match fetch_consumer_groups(brokers).await {
        Ok(groups) => (
            StatusCode::OK,
            Json(json!({ "kafka_enabled": true, "groups": groups })),
        )
            .into_response(),
        Err(err) => (StatusCode::BAD_GATEWAY, Json(json!({ "error": err }))).into_response(),
    }
}

async fn get_consumer_group_lag(
    State(state): State<InspectorState>,
    Path(group): Path<String>,
) -> Response {
    let brokers = state.kafka_brokers();
    if brokers.is_empty() {
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(json!({ "error": "Kafka observer is not configured (CHRONOS_KAFKA_BROKERS is empty)" })),
        )
            .into_response();
    }

    match fetch_consumer_group_lag(brokers, &group).await {
        Ok(lag) => (StatusCode::OK, Json(lag)).into_response(),
        Err(err) => (StatusCode::BAD_GATEWAY, Json(json!({ "error": err }))).into_response(),
    }
}

async fn publish_to_topic(
    State(state): State<InspectorState>,
    Path(topic): Path<String>,
    Json(req): Json<PublishMessageRequest>,
) -> Response {
    let brokers = state.kafka_brokers();
    if brokers.is_empty() {
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(json!({ "error": "Kafka observer is not configured (CHRONOS_KAFKA_BROKERS is empty)" })),
        )
            .into_response();
    }

    let trimmed_topic = topic.trim();
    if trimmed_topic.is_empty() {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({ "error": "topic name must not be empty" })),
        )
            .into_response();
    }

    match publish_topic_message(brokers, trimmed_topic, &req).await {
        Ok(result) => (StatusCode::OK, Json(result)).into_response(),
        Err(err) => {
            let status = if err.starts_with("unsupported publish mode") {
                StatusCode::BAD_REQUEST
            } else {
                StatusCode::BAD_GATEWAY
            };
            (status, Json(json!({ "error": err }))).into_response()
        }
    }
}

async fn replay_dlq(
    State(state): State<InspectorState>,
    Json(req): Json<ReplayDlqRequest>,
) -> Response {
    let brokers = state.kafka_brokers();
    if brokers.is_empty() {
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(json!({ "error": "Kafka observer is not configured (CHRONOS_KAFKA_BROKERS is empty)" })),
        )
            .into_response();
    }

    let Some(record) = state.find_raw_record(req.seq, req.ce_id.as_deref()) else {
        return (
            StatusCode::NOT_FOUND,
            Json(json!({ "error": "CloudEvent record not found in inspector buffer" })),
        )
            .into_response();
    };

    let Some(target_topic) = resolve_replay_target_topic(&record, req.target_topic.as_deref())
    else {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({
                "error": "Could not determine target_topic (provide target_topic or chronos_dlq_original_topic header)"
            })),
        )
            .into_response();
    };

    match replay_dlq_record(brokers, &record, &target_topic).await {
        Ok(result) => (StatusCode::OK, Json(result)).into_response(),
        Err(err) => (StatusCode::BAD_GATEWAY, Json(json!({ "error": err }))).into_response(),
    }
}

fn resolve_replay_target_topic(
    record: &RawKafkaRecord,
    explicit_target: Option<&str>,
) -> Option<String> {
    explicit_target
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToOwned::to_owned)
        .or_else(|| record.dlq_original_topic.clone())
        .or_else(|| {
            record
                .topic
                .strip_suffix(".dlq")
                .filter(|s| !s.is_empty())
                .map(ToOwned::to_owned)
        })
}

async fn stream_events(
    State(state): State<InspectorState>,
) -> Sse<impl tokio_stream::Stream<Item = Result<Event, Infallible>>> {
    let rx = state.subscribe();
    let stream = BroadcastStream::new(rx).filter_map(|item| match item {
        Ok(update) => serde_json::to_string(&update)
            .ok()
            .map(|data| Ok(Event::default().data(data))),
        Err(_) => None,
    });

    Sse::new(stream).keep_alive(
        KeepAlive::new()
            .interval(Duration::from_secs(15))
            .text("keep-alive"),
    )
}

async fn ingest_flow(
    State(state): State<InspectorState>,
    Json(req): Json<IngestFlowRequest>,
) -> StatusCode {
    if req.from.is_empty() || req.to.is_empty() {
        return StatusCode::BAD_REQUEST;
    }
    let _ = state.record_flow(req);
    StatusCode::ACCEPTED
}

async fn ingest_otlp(
    State(state): State<InspectorState>,
    Json(payload): Json<Value>,
) -> (StatusCode, Json<Value>) {
    let ingested = ingest_otlp_json(&payload, &state);
    (StatusCode::OK, Json(json!({ "ingestedSpans": ingested })))
}

async fn clear_state(State(state): State<InspectorState>) -> StatusCode {
    state.clear();
    StatusCode::NO_CONTENT
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_record(topic: &str, original_topic: Option<&str>) -> RawKafkaRecord {
        RawKafkaRecord {
            seq: 1,
            ce_id: "evt-1".to_owned(),
            topic: topic.to_owned(),
            key: None,
            payload: vec![1, 2, 3],
            headers: Vec::new(),
            dlq_original_topic: original_topic.map(ToOwned::to_owned),
        }
    }

    #[test]
    fn resolve_replay_target_topic_precedence() {
        let rec = sample_record("orders.events.dlq", Some("orders.v1"));
        assert_eq!(
            resolve_replay_target_topic(&rec, Some("orders.custom")).as_deref(),
            Some("orders.custom")
        );
        assert_eq!(
            resolve_replay_target_topic(&rec, None).as_deref(),
            Some("orders.v1")
        );

        let no_hdr = sample_record("orders.events.dlq", None);
        assert_eq!(
            resolve_replay_target_topic(&no_hdr, None).as_deref(),
            Some("orders.events")
        );

        let non_dlq = sample_record("orders.events", None);
        assert_eq!(resolve_replay_target_topic(&non_dlq, None), None);
    }
}
