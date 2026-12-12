# Standalone Flow Inspector

The **Chronos Flow Inspector** (`tools/chronos-inspector`) is a domain-agnostic observability and debugging server built with Axum and Server-Sent Events (SSE). It renders live service topologies, sequence diagrams, OTLP distributed traces, and auto-discovered Kafka/Redpanda `CloudEvents v1.0` topics in a single web UI.

## Running the Flow Inspector

### Via Docker Compose

The Flow Inspector is included in the root `docker-compose.yml`:

```bash
docker compose up -d --wait
# Open http://localhost:3000
```

### Via Cargo

```bash
CHRONOS_INSPECTOR_BIND=0.0.0.0:3000 \
CHRONOS_KAFKA_BROKERS=localhost:19092 \
  cargo run -p chronos-inspector
```

## Environment Variables

| Variable | Default | Description |
| :--- | :--- | :--- |
| `CHRONOS_INSPECTOR_BIND` | `0.0.0.0:3000` | HTTP/SSE bind address for the Flow Inspector server. |
| `CHRONOS_KAFKA_BROKERS` | *(disabled)* | Optional comma-separated Kafka/Redpanda broker list for dynamic topic discovery and generic `CloudEvents v1.0` observation. |
| `CHRONOS_INSPECTOR_TOPICS` | *(auto-discover)* | Optional comma-separated topic allowlist. When omitted, all non-internal Kafka topics are discovered automatically. |

## HTTP & Telemetry Endpoints

| Method & Path | Purpose |
| :--- | :--- |
| `GET /` | Serves the live Flow Inspector web UI (topology graph, sequence viewer, event tables). |
| `GET /api/state` | Returns the current JSON snapshot of discovered nodes, edges, traces, and CloudEvents. |
| `GET /api/events` | Server-Sent Events (SSE) stream pushing live updates to connected browsers. |
| `POST /api/telemetry/ingest` | Ingests structured Chronos flow events directly from services (`FLOW_INSPECTOR_URL=http://127.0.0.1:3000`). |
| `POST /v1/traces` | OpenTelemetry Protocol (OTLP/HTTP JSON) trace ingestion endpoint for visualizing W3C `traceparent` spans. |
| `GET /api/kafka/topics/{topic}/messages` | Browses messages of a Kafka topic directly. |
| `GET /api/kafka/groups/{group}/lag` | Per-partition consumer group lag. |
| `POST /api/kafka/topics/{topic}/publish` | Publishes a test message to a topic. |
| `POST /api/kafka/dlq/replay` | Replays Dead Letter Queue messages. |
| `POST /api/actions/clear` | Clears in-memory inspector state for a fresh test run. |
