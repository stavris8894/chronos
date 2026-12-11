//! Axum HTTP + SSE server for the standalone **Chronos Flow Inspector UI**.

use std::convert::Infallible;
use std::time::Duration;

use axum::extract::{Path, State};
use axum::http::{StatusCode, header};
use axum::response::sse::{Event, KeepAlive, Sse};
use axum::response::{Html, IntoResponse};
use axum::routing::{get, post};
use axum::{Json, Router};
use serde_json::{Value, json};
use tokio_stream::StreamExt as _;
use tokio_stream::wrappers::BroadcastStream;

use crate::otlp::ingest_otlp_json;
use crate::state::{IngestFlowRequest, InspectorSnapshot, InspectorState};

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
const JS_MAIN: &str = include_str!("../ui/js/main.js");

/// Builds the Axum [`Router`] for the standalone Chronos Flow Inspector.
pub fn build_router(state: InspectorState) -> Router {
    Router::new()
        .route("/", get(serve_index))
        .route("/styles/{file}", get(serve_style))
        .route("/js/{file}", get(serve_script))
        .route("/api/state", get(get_state))
        .route("/api/events", get(stream_events))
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
