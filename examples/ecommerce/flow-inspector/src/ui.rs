//! Axum HTTP + Server-Sent Events (SSE) backend for the **Chronos Flow Inspector UI**.

use std::convert::Infallible;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use axum::extract::{Path, State};
use axum::http::{StatusCode, header};
use axum::response::sse::{Event, KeepAlive, Sse};
use axum::response::{Html, IntoResponse};
use axum::routing::{get, post};
use axum::{Json, Router};
use chronos_core::prelude::*;
use chronos_grpc::prelude::*;
use chronos_proto::cloudevents::{
    ATTR_CORRELATION_ID, ATTR_SUBJECT, ATTR_TRACEPARENT, attr_str, decode_data,
};
use chronos_proto::v1::OutboxEnvelope;
use ecommerce_contracts::events::v1::OrderLifecycleIntegrationEvent;
use ecommerce_contracts::inventory::v1::{GetStockRequest, SeedStockRequest};
use ecommerce_contracts::order::v1::{
    GetOrderRequest, ListOrdersRequest, PlaceOrderRequest, RebuildReadModelRequest,
};
use ecommerce_contracts::telemetry::IngestFlowEvent;
use notification_svc::NotificationHandler;
use order_svc::projection::ORDER_SUMMARY_PROJECTION_NAME;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::sync::RwLock;
use tokio_stream::StreamExt as _;
use tokio_stream::wrappers::BroadcastStream;
use tonic::Request;
use uuid::Uuid;

use crate::cluster::EcommerceCluster;
use crate::telemetry::{FlowMessage, TelemetryHub};

const INDEX_HTML: &str = include_str!("../ui/index.html");
const TOKENS_CSS: &str = include_str!("../ui/styles/tokens.css");
const LAYOUT_CSS: &str = include_str!("../ui/styles/layout.css");
const COMPONENTS_CSS: &str = include_str!("../ui/styles/components.css");

const JS_MAIN: &str = include_str!("../ui/js/main.js");
const JS_STATE: &str = include_str!("../ui/js/state.js");
const JS_API: &str = include_str!("../ui/js/api.js");
const JS_INSPECTOR: &str = include_str!("../ui/js/inspector.js");
const JS_TOPOLOGY: &str = include_str!("../ui/js/topology.js");
const JS_SEQUENCE: &str = include_str!("../ui/js/sequence.js");
const JS_TABLES: &str = include_str!("../ui/js/tables.js");

/// Summary of a published CNCF `CloudEvents` v1.0 envelope shown in the UI.
#[derive(Debug, Clone, Serialize)]
pub struct CloudEventSummary {
    /// `CloudEvents` `id`.
    pub id: String,
    /// Target broker topic.
    pub topic: String,
    /// `CloudEvents` `source`.
    pub source: String,
    /// `CloudEvents` `type`.
    pub event_type: String,
    /// `CloudEvents` `subject`.
    pub subject: String,
    /// Broker partition key controlling ordering (empty = unordered / NULL Kafka key).
    pub partition_key: String,
    /// Correlated trace ID.
    pub correlation_id: String,
    /// Order status inside the payload.
    pub status: String,
    /// Detail string from the payload.
    pub detail: String,
    /// Full decoded `CloudEvent` + payload JSON for direct inspection.
    pub payload_json: Value,
    /// How many times `notification-svc` processed this event (should stay `1`!).
    pub processed_count: u32,
    /// How many duplicate deliveries were skipped by [`InboxStore`].
    pub duplicate_skips: u32,
}

struct NotificationRecord {
    message_id: String,
    correlation_id: String,
    traceparent: String,
    processed_count: u32,
    duplicate_skips: u32,
}

/// Tracks delivery & inbox-deduplication stats for `notification-svc` per `CloudEvent` `id`.
#[derive(Default)]
pub struct NotificationStats {
    entries: RwLock<Vec<NotificationRecord>>,
}

impl NotificationStats {
    /// Creates an empty stats tracker.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Increments the `processed` counter for `message_id` and remembers its trace context.
    pub async fn record_processed(
        &self,
        message_id: &str,
        correlation_id: &str,
        traceparent: &str,
    ) {
        let mut guard = self.entries.write().await;
        if let Some(entry) = guard.iter_mut().find(|e| e.message_id == message_id) {
            entry.processed_count += 1;
        } else {
            guard.push(NotificationRecord {
                message_id: message_id.to_owned(),
                correlation_id: correlation_id.to_owned(),
                traceparent: traceparent.to_owned(),
                processed_count: 1,
                duplicate_skips: 0,
            });
        }
    }

    /// Increments the `duplicate_skips` counter and returns remembered `(correlation_id, traceparent)`.
    pub async fn record_duplicate_skip(&self, message_id: &str) -> (String, String) {
        let mut guard = self.entries.write().await;
        if let Some(entry) = guard.iter_mut().find(|e| e.message_id == message_id) {
            entry.duplicate_skips += 1;
            return (entry.correlation_id.clone(), entry.traceparent.clone());
        }
        let fallback = format!(
            "inbox-{}",
            &message_id[message_id.len().saturating_sub(8)..]
        );
        guard.push(NotificationRecord {
            message_id: message_id.to_owned(),
            correlation_id: fallback.clone(),
            traceparent: String::new(),
            processed_count: 0,
            duplicate_skips: 1,
        });
        (fallback, String::new())
    }

    /// Returns `(processed_count, duplicate_skips)` for `message_id`.
    pub async fn counts_for(&self, message_id: &str) -> (u32, u32) {
        self.entries
            .read()
            .await
            .iter()
            .find(|e| e.message_id == message_id)
            .map_or((0, 0), |e| (e.processed_count, e.duplicate_skips))
    }
}

/// Shared thread-safe log of observed `CloudEvents` envelopes & summaries.
pub type ObservedEventLog = Arc<RwLock<Vec<(OutboxEnvelope, CloudEventSummary)>>>;

/// Thin decorator around the independent [`NotificationHandler`] from `notification-svc`
/// that records per-message processing counts (and optionally indexes consumed `CloudEvents`
/// in distributed Docker mode) for the Flow Inspector UI table.
pub struct TrackingNotificationHandler {
    inner: NotificationHandler,
    stats: Arc<NotificationStats>,
    observed_log: Option<ObservedEventLog>,
}

impl TrackingNotificationHandler {
    /// Wraps [`NotificationHandler`] with UI stats tracking.
    #[must_use]
    pub const fn new(inner: NotificationHandler, stats: Arc<NotificationStats>) -> Self {
        Self {
            inner,
            stats,
            observed_log: None,
        }
    }

    /// Also appends consumed `CloudEvents` into `observed_log` (used in distributed Docker mode
    /// where `order-svc` runs its own autonomous `OutboxRelay`).
    #[must_use]
    pub fn with_observed_log(mut self, log: ObservedEventLog) -> Self {
        self.observed_log = Some(log);
        self
    }
}

#[async_trait]
impl MessageHandler for TrackingNotificationHandler {
    async fn handle(&self, message: &IncomingMessage) -> Result<(), HandlerError> {
        let ce = &message.event;
        let corr = attr_str(ce, ATTR_CORRELATION_ID).unwrap_or_default();
        let traceparent = attr_str(ce, ATTR_TRACEPARENT).unwrap_or_default();
        // In standalone/in-process mode (`observed_log` is `None`), run `NotificationHandler`
        // directly so it emits the `kafka -> notification-svc` flow event locally.
        // In distributed Docker mode (`observed_log` is `Some`), the standalone `notification-svc`
        // container runs `NotificationHandler` and ships that hop via `/api/telemetry/ingest`.
        if self.observed_log.is_none() {
            self.inner.handle(message).await?;
        }
        self.stats.record_processed(&ce.id, corr, traceparent).await;

        if let Some(log) = &self.observed_log {
            let envelope = OutboxEnvelope {
                message_id: ce.id.clone(),
                topic: message.topic.clone(),
                partition_key: message.key.clone().unwrap_or_default(),
                event: Some(ce.clone()),
            };
            let summary = build_cloudevent_summary(&envelope, ce);
            let mut guard = log.write().await;
            if !guard.iter().any(|(e, _)| e.message_id == ce.id) {
                guard.push((envelope, summary));
            }
        }
        Ok(())
    }
}

/// Decorator around any [`InboxStore`] (`InMemoryInboxStore` or `PgInboxStore`) that
/// records a `kafka -> notification-svc` `DuplicateSkipped` hop whenever an already-processed
/// `message_id` is redelivered by Kafka/Redpanda.
pub struct ObservingInboxStore<I> {
    inner: Arc<I>,
    telemetry: Arc<TelemetryHub>,
    stats: Arc<NotificationStats>,
}

impl<I> ObservingInboxStore<I> {
    /// Wraps `inner` with duplicate-detection telemetry.
    #[must_use]
    pub fn new(inner: Arc<I>, telemetry: Arc<TelemetryHub>, stats: Arc<NotificationStats>) -> Self {
        Self {
            inner,
            telemetry,
            stats,
        }
    }
}

#[async_trait]
impl<I> InboxStore for ObservingInboxStore<I>
where
    I: InboxStore,
{
    async fn has_processed(
        &self,
        consumer_group: &str,
        message_id: &str,
    ) -> Result<bool, ChronosError> {
        let seen = self.inner.has_processed(consumer_group, message_id).await?;
        if seen {
            let (corr_id, traceparent) = self.stats.record_duplicate_skip(message_id).await;
            let short_id = &message_id[message_id.len().saturating_sub(8)..];
            self.telemetry.record(
                corr_id,
                traceparent,
                "kafka",
                "notification-svc",
                "Inbox",
                "compensate",
                format!("DuplicateSkipped: ce_id …{short_id} (Inbox dedup hit!)"),
                None,
                json!({
                    "consumer_group": consumer_group,
                    "ce_id": message_id,
                    "inbox_action": "DUPLICATE_SKIPPED",
                    "explanation": "message_id already exists in InboxStore — side effects prevented!",
                }),
            );
        }
        Ok(seen)
    }

    async fn mark_processed(
        &self,
        consumer_group: &str,
        message_id: &str,
    ) -> Result<bool, ChronosError> {
        self.inner.mark_processed(consumer_group, message_id).await
    }
}

/// Decorator around any [`BrokerPublisher`] (`InMemoryBroker` or `KafkaPublisher`) that
/// records every published `CloudEvent` for the Flow Inspector UI and supports simulating
/// duplicate Kafka redeliveries to demonstrate Inbox idempotency live.
pub struct ObservingPublisher<P, I> {
    inner: Arc<P>,
    telemetry: Arc<TelemetryHub>,
    stats: Arc<NotificationStats>,
    published: ObservedEventLog,
    in_process_consumer: Option<Arc<ConsumerProcessor<TrackingNotificationHandler, I, P>>>,
    synthetic_offset: AtomicU64,
}

impl<P, I> ObservingPublisher<P, I>
where
    P: BrokerPublisher + 'static,
    I: InboxStore + 'static,
{
    /// Wraps `inner` with telemetry and optional in-process consumer forwarding
    /// (used in standalone mode without Redpanda).
    #[must_use]
    pub fn new(
        inner: Arc<P>,
        telemetry: Arc<TelemetryHub>,
        stats: Arc<NotificationStats>,
        in_process_consumer: Option<Arc<ConsumerProcessor<TrackingNotificationHandler, I, P>>>,
    ) -> Self {
        Self {
            inner,
            telemetry,
            stats,
            published: Arc::new(RwLock::new(Vec::new())),
            in_process_consumer,
            synthetic_offset: AtomicU64::new(0),
        }
    }

    /// Returns a shared handle to the observed `CloudEvents` log (used in distributed mode).
    #[must_use]
    pub fn observed_log(&self) -> ObservedEventLog {
        Arc::clone(&self.published)
    }

    /// Returns all published `CloudEvents` enriched with live `notification-svc` Inbox stats.
    pub async fn published_summaries(&self) -> Vec<CloudEventSummary> {
        let snapshot: Vec<CloudEventSummary> = self
            .published
            .read()
            .await
            .iter()
            .map(|(_, s)| s.clone())
            .collect();
        let mut enriched = Vec::with_capacity(snapshot.len());
        for mut summary in snapshot {
            let (processed, skips) = self.stats.counts_for(&summary.id).await;
            summary.processed_count = processed;
            summary.duplicate_skips = skips;
            enriched.push(summary);
        }
        enriched
    }

    /// Looks up a previously published [`OutboxEnvelope`] by `message_id` for redelivery tests.
    pub async fn find_envelope(&self, message_id: &str) -> Option<OutboxEnvelope> {
        self.published
            .read()
            .await
            .iter()
            .find(|(env, _)| env.message_id == message_id)
            .map(|(env, _)| env.clone())
    }

    /// Re-publishes an existing [`OutboxEnvelope`] with the **exact same `CloudEvents` `id`**
    /// to simulate an at-least-once broker redelivery.
    pub async fn redeliver(&self, envelope: &OutboxEnvelope) -> Result<(), ChronosError> {
        self.inner.publish(envelope).await?;

        if let Some(ce) = &envelope.event {
            let corr = attr_str(ce, ATTR_CORRELATION_ID).unwrap_or_default();
            let traceparent = attr_str(ce, ATTR_TRACEPARENT).unwrap_or_default();
            let short_type = ce.r#type.rsplit('.').next().unwrap_or(&ce.r#type);

            self.telemetry.record(
                corr,
                traceparent,
                "write-db",
                "kafka",
                "CloudEvent",
                "compensate",
                format!("Redeliver duplicate {short_type} (same ce_id)"),
                None,
                json!({
                    "ce_id": ce.id,
                    "ce_type": ce.r#type,
                    "topic": envelope.topic,
                    "simulation": "at-least-once broker duplicate delivery",
                }),
            );

            if let Some(processor) = &self.in_process_consumer {
                let offset = i64::try_from(self.synthetic_offset.fetch_add(1, Ordering::Relaxed))
                    .unwrap_or(i64::MAX);
                let incoming = IncomingMessage {
                    topic: envelope.topic.clone(),
                    partition: 0,
                    offset,
                    key: (!envelope.partition_key.is_empty())
                        .then(|| envelope.partition_key.clone()),
                    event: ce.clone(),
                };
                let _ = processor.process(&incoming).await?;
            }
        }

        Ok(())
    }
}

#[async_trait]
impl<P, I> BrokerPublisher for ObservingPublisher<P, I>
where
    P: BrokerPublisher + 'static,
    I: InboxStore + 'static,
{
    async fn publish(&self, envelope: &OutboxEnvelope) -> Result<(), ChronosError> {
        self.inner.publish(envelope).await?;

        if let Some(ce) = &envelope.event {
            let summary = build_cloudevent_summary(envelope, ce);
            let traceparent = attr_str(ce, ATTR_TRACEPARENT)
                .unwrap_or_default()
                .to_owned();
            let short_type = ce.r#type.rsplit('.').next().unwrap_or(&ce.r#type);
            let kind = if summary.status == "CANCELLED" {
                "compensate"
            } else {
                "event"
            };

            self.telemetry.record(
                &summary.correlation_id,
                &traceparent,
                "write-db",
                "kafka",
                "CloudEvent",
                kind,
                if envelope.partition_key.is_empty() {
                    format!("Outbox -> {short_type} ({} · unordered)", envelope.topic)
                } else {
                    format!(
                        "Outbox -> {short_type} ({} · key={})",
                        envelope.topic, envelope.partition_key
                    )
                },
                None,
                summary.payload_json.clone(),
            );

            self.published
                .write()
                .await
                .push((envelope.clone(), summary));

            if let Some(processor) = &self.in_process_consumer {
                let offset = i64::try_from(self.synthetic_offset.fetch_add(1, Ordering::Relaxed))
                    .unwrap_or(i64::MAX);
                let incoming = IncomingMessage {
                    topic: envelope.topic.clone(),
                    partition: 0,
                    offset,
                    key: (!envelope.partition_key.is_empty())
                        .then(|| envelope.partition_key.clone()),
                    event: ce.clone(),
                };
                let _ = processor.process(&incoming).await?;
            }
        }

        Ok(())
    }

    async fn publish_dlq(&self, record: &DeadLetterRecord) -> Result<(), ChronosError> {
        self.inner.publish_dlq(record).await
    }
}

/// Shared state for the Axum Flow Inspector web server.
pub struct UiState<S, C, P, I> {
    /// Display mode badge.
    pub mode: String,
    /// Payment limit in cents configured on `payment-svc`.
    pub payment_limit_cents: u64,
    /// `true` when talking to separate Docker/TCP microservice containers rather than in-process servers.
    pub remote_services: bool,
    /// Running multi-service gRPC cluster.
    pub cluster: EcommerceCluster<S, C>,
    /// Flow telemetry hub fed by `TracingFlowLayer`.
    pub telemetry: Arc<TelemetryHub>,
    /// Observing publisher wrapping either `InMemoryBroker` or `KafkaPublisher`.
    pub publisher: Arc<ObservingPublisher<P, I>>,
    /// Outbox relay draining `order_store` into `publisher`.
    pub relay: OutboxRelay<S, ObservingPublisher<P, I>>,
    order_seq: AtomicU64,
}

impl<S, C, P, I> UiState<S, C, P, I>
where
    S: EventStore + 'static,
    C: CheckpointStore + 'static,
    P: BrokerPublisher + 'static,
    I: InboxStore + 'static,
{
    /// Creates a new [`UiState`].
    #[must_use]
    pub fn new(
        mode: impl Into<String>,
        payment_limit_cents: u64,
        remote_services: bool,
        cluster: EcommerceCluster<S, C>,
        telemetry: Arc<TelemetryHub>,
        publisher: Arc<ObservingPublisher<P, I>>,
    ) -> Self {
        let relay = OutboxRelay::new(Arc::clone(&cluster.order_store), Arc::clone(&publisher));
        Self {
            mode: mode.into(),
            payment_limit_cents,
            remote_services,
            cluster,
            telemetry,
            publisher,
            relay,
            order_seq: AtomicU64::new(1000),
        }
    }
}

#[derive(Debug, Serialize)]
struct StockSnapshot {
    sku: String,
    available: u32,
    reserved: u32,
}

#[derive(Debug, Serialize)]
struct OrderViewJson {
    order_id: String,
    customer_id: String,
    sku: String,
    quantity: u32,
    total_cents: u64,
    status: String,
    reservation_id: String,
    payment_id: String,
    cancel_reason: String,
}

#[derive(Debug, Serialize)]
struct ClusterStateResponse {
    mode: String,
    payment_limit_cents: u64,
    stock: StockSnapshot,
    orders: Vec<OrderViewJson>,
    cloudevents: Vec<CloudEventSummary>,
    messages: Vec<FlowMessage>,
}

#[derive(Debug, Deserialize)]
struct SeedPayload {
    #[serde(default = "default_sku")]
    sku: String,
    #[serde(default = "default_seed_qty")]
    quantity: u32,
}

fn default_sku() -> String {
    "RUST-BOOK".to_owned()
}

const fn default_seed_qty() -> u32 {
    5
}

#[derive(Debug, Deserialize)]
struct PlaceOrderPayload {
    #[serde(default)]
    order_id: Option<String>,
    #[serde(default)]
    idempotency_key: Option<String>,
    #[serde(default = "default_customer")]
    customer_id: String,
    #[serde(default = "default_sku")]
    sku: String,
    #[serde(default = "default_order_qty")]
    quantity: u32,
    total_cents: u64,
    #[serde(default)]
    label: Option<String>,
}

fn default_customer() -> String {
    "cust-alice".to_owned()
}

const fn default_order_qty() -> u32 {
    1
}

#[derive(Debug, Deserialize)]
struct QueryOrderPayload {
    order_id: String,
}

#[derive(Debug, Deserialize)]
struct RedeliverPayload {
    message_id: String,
}

/// Builds the Axum [`Router`] serving the Flow Inspector UI, SSE event stream, and action APIs.
pub fn build_router<S, C, P, I>(state: Arc<UiState<S, C, P, I>>) -> Router
where
    S: EventStore + 'static,
    C: CheckpointStore + 'static,
    P: BrokerPublisher + 'static,
    I: InboxStore + 'static,
{
    Router::new()
        .route("/", get(serve_index))
        .route("/styles/{file}", get(serve_style))
        .route("/js/{file}", get(serve_script))
        .route("/api/events", get(stream_events::<S, C, P, I>))
        .route("/api/state", get(get_state::<S, C, P, I>))
        .route(
            "/api/telemetry/ingest",
            post(action_ingest_telemetry::<S, C, P, I>),
        )
        .route("/api/actions/seed", post(action_seed::<S, C, P, I>))
        .route(
            "/api/actions/place-order",
            post(action_place_order::<S, C, P, I>),
        )
        .route(
            "/api/actions/query-order",
            post(action_query_order::<S, C, P, I>),
        )
        .route(
            "/api/actions/rebuild-read-model",
            post(action_rebuild_read_model::<S, C, P, I>),
        )
        .route(
            "/api/actions/redeliver",
            post(action_redeliver::<S, C, P, I>),
        )
        .route("/api/actions/clear", post(action_clear::<S, C, P, I>))
        .with_state(state)
}

async fn action_ingest_telemetry<S, C, P, I>(
    State(state): State<Arc<UiState<S, C, P, I>>>,
    Json(event): Json<IngestFlowEvent>,
) -> StatusCode {
    state.telemetry.record(
        event.correlation_id,
        event.traceparent,
        event.from,
        event.to,
        event.protocol,
        event.kind,
        event.summary,
        event.duration_ms,
        event.payload,
    );
    StatusCode::ACCEPTED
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
        "main.js" => JS_MAIN,
        "state.js" => JS_STATE,
        "api.js" => JS_API,
        "inspector.js" => JS_INSPECTOR,
        "topology.js" => JS_TOPOLOGY,
        "sequence.js" => JS_SEQUENCE,
        "tables.js" => JS_TABLES,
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

async fn stream_events<S, C, P, I>(
    State(state): State<Arc<UiState<S, C, P, I>>>,
) -> Sse<impl tokio_stream::Stream<Item = Result<Event, Infallible>>>
where
    S: EventStore + 'static,
    C: CheckpointStore + 'static,
    P: BrokerPublisher + 'static,
    I: InboxStore + 'static,
{
    let rx = state.telemetry.subscribe();
    let history = state.telemetry.history();

    let initial = tokio_stream::iter(history.into_iter().filter_map(|msg| {
        serde_json::to_string(&msg)
            .ok()
            .map(|data| Ok(Event::default().event("flow").data(data)))
    }));

    let live = BroadcastStream::new(rx).filter_map(|res| match res {
        Ok(msg) => serde_json::to_string(&msg)
            .ok()
            .map(|data| Ok(Event::default().event("flow").data(data))),
        Err(_) => None,
    });

    Sse::new(initial.chain(live)).keep_alive(
        KeepAlive::new()
            .interval(Duration::from_secs(15))
            .text("ping"),
    )
}

async fn get_state<S, C, P, I>(
    State(state): State<Arc<UiState<S, C, P, I>>>,
) -> Result<Json<ClusterStateResponse>, (StatusCode, String)>
where
    S: EventStore + 'static,
    C: CheckpointStore + 'static,
    P: BrokerPublisher + 'static,
    I: InboxStore + 'static,
{
    let mut inv_client = state.cluster.inventory_client.clone();
    let stock_resp = inv_client
        .get_stock(GetStockRequest {
            sku: "RUST-BOOK".to_owned(),
        })
        .await
        .map_err(|err| (StatusCode::INTERNAL_SERVER_ERROR, err.to_string()))?
        .into_inner();

    let mut order_client = state.cluster.order_client.clone();
    let views = order_client
        .list_orders(ListOrdersRequest {})
        .await
        .map_err(|err| (StatusCode::INTERNAL_SERVER_ERROR, err.message().to_owned()))?
        .into_inner()
        .orders;

    let orders = views
        .into_iter()
        .map(|v| OrderViewJson {
            order_id: v.order_id,
            customer_id: v.customer_id,
            sku: v.sku,
            quantity: v.quantity,
            total_cents: v.total_cents,
            status: v.status,
            reservation_id: v.reservation_id,
            payment_id: v.payment_id,
            cancel_reason: v.cancel_reason,
        })
        .collect();

    Ok(Json(ClusterStateResponse {
        mode: state.mode.clone(),
        payment_limit_cents: state.payment_limit_cents,
        stock: StockSnapshot {
            sku: stock_resp.sku,
            available: stock_resp.available,
            reserved: stock_resp.reserved,
        },
        orders,
        cloudevents: state.publisher.published_summaries().await,
        messages: state.telemetry.history(),
    }))
}

async fn action_seed<S, C, P, I>(
    State(state): State<Arc<UiState<S, C, P, I>>>,
    Json(payload): Json<SeedPayload>,
) -> Result<impl IntoResponse, (StatusCode, String)>
where
    S: EventStore + 'static,
    C: CheckpointStore + 'static,
    P: BrokerPublisher + 'static,
    I: InboxStore + 'static,
{
    let corr_id = format!("seed-{}", short_id());
    let traceparent = new_traceparent();
    let meta = Metadata::with_correlation_id(&corr_id).traceparent(&traceparent);
    let req = Request::new(SeedStockRequest {
        sku: payload.sku,
        quantity: payload.quantity,
    })
    .with_chronos_metadata(&meta)
    .map_err(|err| (StatusCode::BAD_REQUEST, err.to_string()))?;

    let mut inv_client = state.cluster.inventory_client.clone();
    let start = Instant::now();
    let resp = inv_client
        .seed_stock(req)
        .await
        .map_err(|err| (StatusCode::BAD_REQUEST, err.message().to_owned()))?
        .into_inner();

    if state.remote_services {
        let elapsed = u64::try_from(start.elapsed().as_millis()).unwrap_or(u64::MAX);
        state.telemetry.record(
            &corr_id,
            &traceparent,
            "client",
            "inventory-svc",
            "gRPC",
            "event",
            format!(
                "SeedStock ({} +{} -> {} avail)",
                resp.sku, payload.quantity, resp.available
            ),
            Some(elapsed),
            json!({
                "rpc": "InventoryService/SeedStock",
                "sku": resp.sku,
                "added": payload.quantity,
                "available": resp.available,
                "reserved": resp.reserved,
            }),
        );
    }

    Ok(Json(json!({
        "sku": resp.sku,
        "available": resp.available,
        "reserved": resp.reserved,
        "correlation_id": corr_id,
    })))
}

#[allow(clippy::too_many_lines)]
async fn action_place_order<S, C, P, I>(
    State(state): State<Arc<UiState<S, C, P, I>>>,
    Json(payload): Json<PlaceOrderPayload>,
) -> Result<impl IntoResponse, (StatusCode, String)>
where
    S: EventStore + 'static,
    C: CheckpointStore + 'static,
    P: BrokerPublisher + 'static,
    I: InboxStore + 'static,
{
    let seq = state.order_seq.fetch_add(1, Ordering::Relaxed) + 1;
    let order_id = payload.order_id.unwrap_or_else(|| format!("ord-{seq}"));
    let idem_key = payload
        .idempotency_key
        .unwrap_or_else(|| format!("place-order-{order_id}"));
    let prefix = payload.label.as_deref().unwrap_or("flow");
    let corr_id = format!("{prefix}-{order_id}");
    let traceparent = new_traceparent();
    let meta = Metadata::with_correlation_id(&corr_id)
        .traceparent(&traceparent)
        .idempotency_key(&idem_key);

    if state.remote_services {
        state.telemetry.record(
            &corr_id,
            &traceparent,
            "client",
            "order-svc",
            "gRPC",
            "request",
            format!(
                "PlaceOrder ({} x{}, ${}.{:02})",
                payload.sku,
                payload.quantity,
                payload.total_cents / 100,
                payload.total_cents % 100
            ),
            None,
            json!({
                "rpc": "OrderService/PlaceOrder",
                "order_id": order_id,
                "customer_id": payload.customer_id,
                "sku": payload.sku,
                "quantity": payload.quantity,
                "total_cents": payload.total_cents,
                "idempotency_key": idem_key,
            }),
        );
    }

    let req = Request::new(PlaceOrderRequest {
        order_id: order_id.clone(),
        customer_id: payload.customer_id,
        sku: payload.sku,
        quantity: payload.quantity,
        total_cents: payload.total_cents,
    })
    .with_chronos_metadata(&meta)
    .map_err(|err| (StatusCode::BAD_REQUEST, err.to_string()))?;

    let mut order_client = state.cluster.order_client.clone();
    let start = Instant::now();
    let resp = order_client
        .place_order(req)
        .await
        .map_err(|err| (StatusCode::BAD_REQUEST, err.message().to_owned()))?
        .into_inner();

    if state.remote_services {
        let elapsed = u64::try_from(start.elapsed().as_millis()).unwrap_or(u64::MAX);
        state.telemetry.record(
            &corr_id,
            &traceparent,
            "order-svc",
            "client",
            "gRPC",
            if resp.status == "CONFIRMED" {
                "response"
            } else {
                "compensate"
            },
            format!(
                "PlaceOrderResponse: {} ({} DB row)",
                resp.status, resp.write_db_event_count
            ),
            Some(elapsed),
            json!({
                "order_id": resp.order_id,
                "status": resp.status,
                "detail": resp.detail,
                "write_db_event_count": resp.write_db_event_count,
                "idempotency_key": idem_key,
            }),
        );
    }

    let relayed = if state.remote_services {
        // In distributed mode, `order-svc` runs its own autonomous OutboxRelay container.
        0
    } else {
        state
            .relay
            .drain()
            .await
            .map_err(|err| (StatusCode::INTERNAL_SERVER_ERROR, err.to_string()))?
    };

    Ok(Json(json!({
        "order_id": resp.order_id,
        "status": resp.status,
        "detail": resp.detail,
        "write_db_event_count": resp.write_db_event_count,
        "cloudevents_relayed": relayed,
        "correlation_id": corr_id,
        "idempotency_key": idem_key,
    })))
}

async fn action_query_order<S, C, P, I>(
    State(state): State<Arc<UiState<S, C, P, I>>>,
    Json(payload): Json<QueryOrderPayload>,
) -> Result<impl IntoResponse, (StatusCode, String)>
where
    S: EventStore + 'static,
    C: CheckpointStore + 'static,
    P: BrokerPublisher + 'static,
    I: InboxStore + 'static,
{
    let corr_id = format!("query-{}", payload.order_id);
    let traceparent = new_traceparent();
    let meta = Metadata::with_correlation_id(&corr_id).traceparent(&traceparent);

    let req = Request::new(GetOrderRequest {
        order_id: payload.order_id.clone(),
    })
    .with_chronos_metadata(&meta)
    .map_err(|err| (StatusCode::BAD_REQUEST, err.to_string()))?;

    let mut order_client = state.cluster.order_client.clone();
    let start = Instant::now();
    if state.remote_services {
        state.telemetry.record(
            &corr_id,
            &traceparent,
            "client",
            "order-svc",
            "gRPC",
            "request",
            format!("GetOrder ({})", payload.order_id),
            None,
            json!({
                "rpc": "OrderService/GetOrder",
                "order_id": payload.order_id,
            }),
        );
    }
    let view = order_client
        .get_order(req)
        .await
        .map_err(|err| (StatusCode::NOT_FOUND, err.message().to_owned()))?
        .into_inner();

    if state.remote_services {
        let elapsed = u64::try_from(start.elapsed().as_millis()).unwrap_or(u64::MAX);
        state.telemetry.record(
            &corr_id,
            &traceparent,
            "order-svc",
            "client",
            "gRPC",
            "response",
            format!(
                "OrderSummaryView ({}, ${}.{:02})",
                view.status,
                view.total_cents / 100,
                view.total_cents % 100
            ),
            Some(elapsed),
            json!({
                "order_id": view.order_id,
                "status": view.status,
                "customer_id": view.customer_id,
                "total_cents": view.total_cents,
            }),
        );
    }

    Ok(Json(json!({
        "order_id": view.order_id,
        "status": view.status,
        "customer_id": view.customer_id,
        "total_cents": view.total_cents,
        "correlation_id": corr_id,
    })))
}

async fn action_rebuild_read_model<S, C, P, I>(
    State(state): State<Arc<UiState<S, C, P, I>>>,
) -> Result<impl IntoResponse, (StatusCode, String)>
where
    S: EventStore + 'static,
    C: CheckpointStore + 'static,
    P: BrokerPublisher + 'static,
    I: InboxStore + 'static,
{
    let corr_id = format!("rebuild-{}", short_id());
    let traceparent = new_traceparent();
    let meta = Metadata::with_correlation_id(&corr_id).traceparent(&traceparent);

    let req = Request::new(RebuildReadModelRequest {})
        .with_chronos_metadata(&meta)
        .map_err(|err| (StatusCode::BAD_REQUEST, err.to_string()))?;

    let mut order_client = state.cluster.order_client.clone();
    let resp = order_client
        .rebuild_read_model(req)
        .await
        .map_err(|err| (StatusCode::INTERNAL_SERVER_ERROR, err.message().to_owned()))?
        .into_inner();

    if state.remote_services {
        state.telemetry.record(
            &corr_id,
            &traceparent,
            "write-db",
            "read-db",
            "Projection",
            "response",
            format!(
                "Rebuilt Read DB #2 from compacted log ({} events)",
                resp.replayed_events
            ),
            Some(resp.duration_ms),
            json!({
                "projection": ORDER_SUMMARY_PROJECTION_NAME,
                "events_replayed": resp.replayed_events,
                "duration_ms": resp.duration_ms,
                "note": "Triggered via OrderService/RebuildReadModel gRPC (zero direct DB access from UI!)",
            }),
        );
    }

    Ok(Json(json!({
        "replayed": resp.replayed_events,
        "duration_ms": resp.duration_ms,
        "correlation_id": corr_id,
    })))
}

async fn action_redeliver<S, C, P, I>(
    State(state): State<Arc<UiState<S, C, P, I>>>,
    Json(payload): Json<RedeliverPayload>,
) -> Result<impl IntoResponse, (StatusCode, String)>
where
    S: EventStore + 'static,
    C: CheckpointStore + 'static,
    P: BrokerPublisher + 'static,
    I: InboxStore + 'static,
{
    let envelope = state
        .publisher
        .find_envelope(&payload.message_id)
        .await
        .ok_or_else(|| {
            (
                StatusCode::NOT_FOUND,
                format!("outbox message `{}` not found", payload.message_id),
            )
        })?;

    let corr_id = envelope
        .event
        .as_ref()
        .and_then(|ce| attr_str(ce, ATTR_CORRELATION_ID))
        .unwrap_or_default()
        .to_owned();

    state
        .publisher
        .redeliver(&envelope)
        .await
        .map_err(|err| (StatusCode::INTERNAL_SERVER_ERROR, err.to_string()))?;

    Ok(Json(json!({
        "redelivered": payload.message_id,
        "correlation_id": corr_id,
    })))
}

async fn action_clear<S, C, P, I>(
    State(state): State<Arc<UiState<S, C, P, I>>>,
) -> impl IntoResponse
where
    S: EventStore + 'static,
    C: CheckpointStore + 'static,
    P: BrokerPublisher + 'static,
    I: InboxStore + 'static,
{
    state.telemetry.clear();
    Json(json!({ "cleared": true }))
}

fn short_id() -> String {
    let id = Uuid::now_v7().simple().to_string();
    id[id.len().saturating_sub(6)..].to_owned()
}

fn new_traceparent() -> String {
    let trace = Uuid::now_v7().simple().to_string();
    let span = Uuid::now_v7().simple().to_string();
    format!("00-{trace}-{}-01", &span[..16])
}

fn build_cloudevent_summary(
    envelope: &OutboxEnvelope,
    ce: &chronos_proto::cloudevents::v1::CloudEvent,
) -> CloudEventSummary {
    let corr = attr_str(ce, ATTR_CORRELATION_ID)
        .unwrap_or_default()
        .to_owned();
    let traceparent = attr_str(ce, ATTR_TRACEPARENT)
        .unwrap_or_default()
        .to_owned();
    let subject = attr_str(ce, ATTR_SUBJECT).unwrap_or_default().to_owned();
    let decoded = decode_data::<OrderLifecycleIntegrationEvent>(ce).ok();
    let (status, detail, total_cents) = decoded.map_or_else(
        || (String::new(), String::new(), 0),
        |p| (p.status, p.detail, p.total_cents),
    );

    let payload_json = json!({
        "specversion": ce.spec_version,
        "id": ce.id,
        "source": ce.source,
        "type": ce.r#type,
        "subject": subject,
        "topic": envelope.topic,
        "partition_key": envelope.partition_key,
        "correlationid": corr,
        "traceparent": traceparent,
        "data": {
            "order_id": subject,
            "status": status,
            "total_cents": total_cents,
            "detail": detail,
        }
    });

    CloudEventSummary {
        id: ce.id.clone(),
        topic: envelope.topic.clone(),
        source: ce.source.clone(),
        event_type: ce.r#type.clone(),
        subject,
        partition_key: envelope.partition_key.clone(),
        correlation_id: corr,
        status,
        detail,
        payload_json,
        processed_count: 0,
        duplicate_skips: 0,
    }
}
