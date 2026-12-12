# Chronos

[![CI](https://github.com/stavris8894/chronos/actions/workflows/ci.yml/badge.svg)](https://github.com/stavris8894/chronos/actions/workflows/ci.yml)
[![Crates.io](https://img.shields.io/crates/v/chronos-core.svg)](https://crates.io/crates/chronos-core)
[![Docs.rs](https://docs.rs/chronos-core/badge.svg)](https://docs.rs/chronos-core)
[![License: MIT OR Apache-2.0](https://img.shields.io/badge/license-MIT%20OR%20Apache--2.0-blue.svg)](LICENSE-MIT)

An **Event-Driven Architecture (EDA)**, **CQRS**, **Event Sourcing**, and **Stateful Saga** framework for Rust microservices — built with **Protocol Buffers** (`prost` + `tonic`) and **CNCF CloudEvents v1.0** as the unified wire and storage contract across gRPC, Kafka, and PostgreSQL.

## Key Features

- **Protobuf Everywhere + CNCF CloudEvents v1.0**: Internal domain events, aggregate snapshots, and gRPC APIs use Protocol Buffers; external broker events are wrapped in standard `io.cloudevents.v1.CloudEvent` Protobuf envelopes with W3C `traceparent`, `correlationid`, `causationid`, and `partitionkey` attributes.
- **Event Replay & Safe Projection-Guarded Compaction**: Replay aggregates from immutable event streams, take non-destructive snapshots (`SnapshotEvery(N)`), or collapse terminal-state streams down to **1 checkpoint message** (`CompactOnTerminal`) — guarded by `CheckpointStore::min_checkpoint()` so Read Models never miss unread events.
- **Dual-Mode CQRS Read Models**:
  - **Dedicated Read DB #2**: Materialize rebuildable projections and checkpoints into a separate PostgreSQL database updated in near-real-time via `LISTEN/NOTIFY` with a polling fallback.
  - **Zero-Extra-DB Mode**: Project into `InMemoryReadStore` (warmed on startup from the Write DB) or load aggregates on demand via `CommandHandler::load()`.
- **End-to-End Idempotency**: Atomic write-side `idempotency_key` deduplication (`chronos_idempotency`), per-row `last_global_sequence` replay guards on projections (`upsert_at` / `apply_at`), consumer `InboxStore` deduplication (`chronos_inbox`), and deterministic per-step Saga keys.
- **Configurable External Message Ordering**: Per-command, per-event, or handler-default `OrderingKey` (`Unordered`, `AggregateId`, or `Custom(String)`) mapped to Kafka partition keys (`NULL` key for unordered round-robin distribution; deterministic hashing for ordered streams) and CloudEvents `partitionkey`.
- **Transactional Outbox Relay & Consumer Pipeline**: Atomic ACID writes of internal events + external CloudEvents outbox -> background `OutboxRelay` -> Kafka/Redpanda (`rdkafka`) -> `KafkaConsumerWorker` with manual offset commits, exponential backoff retries, and Dead Letter Queue (DLQ) routing.
- **Production Operations (v0.2)**: zero-migration **Event Upcasting** (`EventUpcaster` / `UpcasterChain` / `UpcastingEventStore`), multi-projection `ProjectionManager` with `ProjectionLag` reporting, crash-resilient `SagaRecoveryWorker`, leader-elected `PgMaintenanceWorker` retention pruning, and reusable `HealthRegistry` health checks (`HealthStatus`, `ProjectionLagHealthCheck`).
- **gRPC Trace Propagation & Event-Sourced Sagas**: `tonic` server/client interceptors with `tokio::task_local!` metadata propagation + `chronos-saga` orchestrating forward steps with per-step timeouts, reverse-order compensating rollbacks, and crash recovery (`resume()` / `execute_or_resume()`).

---

## Architecture Overview

```mermaid
flowchart LR
    Client["gRPC Client"] -->|"tonic gRPC + traceparent + x-idempotency-key"| Handler["CommandHandler&lt;A&gt;"]

    subgraph WriteDB["Service Write DB (PostgreSQL)"]
        Events["chronos_events (Protobuf)"]
        Snaps["chronos_snapshots"]
        Idem["chronos_idempotency"]
        Outbox["chronos_outbox (CloudEvents v1.0)"]
        Inbox["chronos_inbox"]
    end

    Handler -->|"1 ACID Tx + pg_notify"| WriteDB

    Events -->|"LISTEN/NOTIFY + fallback poll"| Proj["ProjectionRunner / PgProjectionWorker"]
    Proj --> ReadDB["Read Model\n(Dedicated Read DB #2\nOR InMemoryReadStore)"]
    Client -->|"Fast CQRS Query"| ReadDB

    Outbox -->|"OutboxRelay"| Kafka["Kafka / Redpanda\n(CloudEvents v1.0 + ce_* headers)"]
    Kafka -->|"KafkaConsumerWorker\n(Inbox dedup + Retry + DLQ)"| OtherSvc["Downstream Services\n& Saga Orchestrator"]
```

---

## Workspace Crates

| Crate | Purpose |
| :--- | :--- |
| [`chronos-proto`](crates/chronos-proto) | Shared Protobuf envelopes (`EventEnvelope`, `SnapshotRecord`, `OutboxEnvelope`, `EventMetadata`, `IdempotencyRecord`) & official CNCF `io.cloudevents.v1.CloudEvent` |
| [`chronos-core`](crates/chronos-core) | Core traits (`Aggregate`, `DomainEvent`, `IntegrationEvent`, `EventStore`, `Projection`, `CheckpointStore`, `BrokerPublisher`, `InboxStore`, `MessageHandler`), `CommandHandler`, `ProjectionRunner`, `OutboxRelay`, `ConsumerProcessor`, upcasting (`UpcasterChain`), `ProjectionManager`, health checks (`HealthRegistry`), and full in-memory test engine |
| [`chronos-store-pg`](crates/chronos-store-pg) | PostgreSQL Write DB (`PgEventStore`, `PgInboxStore`) + Dedicated Read DB #2 (`PgCheckpointStore`, `PgProtoReadStore`, `PgProjectionWorker` with `LISTEN/NOTIFY`) + `PgMaintenanceWorker` retention pruning |
| [`chronos-broker-kafka`](crates/chronos-broker-kafka) | Kafka / Redpanda transport (`KafkaPublisher`, `KafkaConsumerWorker` via `rdkafka`) with CloudEvents v1.0 headers, manual offset commits, poison-pill protection & DLQ |
| [`chronos-grpc`](crates/chronos-grpc) | `tonic` server/client interceptors, `tokio::task_local!` metadata propagation (`correlation_id`, `causation_id`, `traceparent`, `x-idempotency-key`), and `ChronosError` -> `tonic::Status` conversions |
| [`chronos-saga`](crates/chronos-saga) | Event-sourced stateful Saga orchestrator (`SagaStep`, `SagaDefinition`, `SagaRunner`) with per-step timeouts, reverse-order compensation & crash `resume()` + `SagaRecoveryWorker` watchdog |

---

## Prerequisites & Setup

### 1. System Dependencies

- **Rust**: `1.100+` (Edition 2024)
- **Protocol Buffers compiler (`protoc`) + well-known types** (`google/protobuf/any.proto`, `timestamp.proto`):
  - **macOS**: `brew install protobuf`
  - **Debian / Ubuntu**: `sudo apt-get install -y protobuf-compiler libprotobuf-dev`
- **C/C++ build toolchain & `cmake`** (required by `rdkafka` for building `librdkafka` when using `chronos-broker-kafka`)
- **Docker & Docker Compose** (optional — only needed for live PostgreSQL / Redpanda / Jaeger infrastructure)

### 2. Add Chronos to Your `Cargo.toml`

Pick only the crates your service needs:

```toml
[dependencies]
chronos-proto = "0.2"
chronos-core = "0.2"
chronos-store-pg = "0.2"       # PostgreSQL Write & Read DBs
chronos-broker-kafka = "0.2"   # Kafka / Redpanda CloudEvents
chronos-grpc = "0.2"           # tonic interceptors & status mapping
chronos-saga = "0.2"           # Stateful Saga orchestrator

prost = "0.14"
sqlx = { version = "0.9", features = ["runtime-tokio", "tls-rustls-ring", "postgres"] }
tokio = { version = "1", features = ["macros", "rt-multi-thread"] }
```

### 3. Start Local Infrastructure (Optional)

The root `docker-compose.yml` provides **PostgreSQL 17**, **Redpanda** (Kafka-compatible, 6 default partitions), **Jaeger** (OTLP + UI), and the standalone **Chronos Flow Inspector** (domain-agnostic live topology, dynamic Kafka topic/CloudEvents discovery, and OTLP trace visualizer):

```bash
docker compose up -d --wait
```

- **Chronos Flow Inspector UI**: http://localhost:3000 (`POST /api/telemetry/ingest` & OTLP `POST /v1/traces` + auto-discovered Kafka topics)
- **PostgreSQL**: `postgres://chronos:chronos_dev_password@localhost:5432/chronos_write` (and `chronos_read`)
- **Redpanda (Kafka)**: `localhost:19092`
- **Jaeger UI**: http://localhost:16686

---

## How to Use Chronos

### 1. Define Your Domain & Integration Events (`prost`)

Keep **internal domain events** private to your service crate, and publish **external integration events** via shared public contracts wrapped automatically in `CloudEvents v1.0`:

```rust
use chronos_core::prelude::*;

// Internal domain event (generated by prost from your service's private .proto)
impl DomainEvent for OrderDomainEvent {
    fn event_type(&self) -> &'static str {
        "order.v1.OrderDomainEvent"
    }
}

// External integration event (generated by prost from your shared contracts .proto)
impl IntegrationEvent for OrderConfirmed {
    fn topic(&self) -> &'static str {
        "orders.events.v1"
    }

    fn event_type(&self) -> &'static str {
        "com.example.orders.confirmed.v1"
    }

    fn source(&self) -> &'static str {
        "urn:service:order-svc"
    }

    // Optional: override default ordering key (defaults to OrderingKey::AggregateId)
    fn ordering_key(&self) -> OrderingKey {
        OrderingKey::Custom(self.customer_id.clone())
    }
}
```

### 2. Implement `Aggregate` & Handle Commands

`Aggregate::handle` is pure business logic — it validates commands against replayed state and returns a `CommandOutcome` containing internal events and optional external integration events:

```rust
use chronos_core::prelude::*;

impl Aggregate for OrderAggregate {
    type Command = OrderCommand;
    type Event = OrderDomainEvent;
    type ExternalEvent = OrderConfirmed;
    type State = OrderState; // Prost Message used for snapshots & compaction
    type Error = OrderError;

    const AGGREGATE_TYPE: &'static str = "order";

    fn handle(&self, cmd: Self::Command) -> Result<CommandOutcome<Self::Event, Self::ExternalEvent>, Self::Error> {
        match cmd {
            OrderCommand::Confirm { order_id, customer_id } => {
                let internal = OrderDomainEvent::confirmed(&order_id, &customer_id);
                let external = OrderConfirmed { order_id, customer_id };
                Ok(CommandOutcome::with_events(vec![internal])
                    .with_external_event(external))
                    // Override ordering per command if needed:
                    // .unordered()                      -> NULL Kafka key (max parallelism)
                    // .with_ordering(OrderingKey::Custom("tenant-1".into()))
            }
        }
    }

    fn apply(&mut self, event: &Self::Event) { /* mutate in-memory state */ }
    fn to_state(&self) -> Self::State { /* serialize snapshot/checkpoint */ }
    fn from_state(state: Self::State) -> Self { /* restore from snapshot/checkpoint */ }
    fn is_terminal(&self) -> bool { self.status == Status::Confirmed }
}
```

### 3. Run Commands with PostgreSQL, Idempotency & Safe Compaction

```rust
use std::sync::Arc;
use chronos_core::prelude::*;
use chronos_store_pg::prelude::*;
use sqlx::postgres::PgPoolOptions;

let write_pool = PgPoolOptions::new().max_connections(10).connect(&write_db_url).await?;
let store = Arc::new(PgEventStore::new(write_pool));
store.init_schema().await?;

let handler = CommandHandler::<OrderAggregate, _>::new(Arc::clone(&store))
    .with_compaction_policy(CompactionPolicy::CompactOnTerminal)
    .with_checkpoint_guard(Arc::clone(&checkpoints)); // prevents compacting unread events

let meta = Metadata::new()
    .with_correlation_id("req-123")
    .with_idempotency_key("confirm-order-42");

// Atomically appends domain events + CloudEvents outbox + idempotency record in 1 ACID tx.
// Replaying the same `idempotency_key` returns `result.deduplicated == true` without re-executing!
let result = handler.execute("order-42", cmd, &meta).await?;
```

> **Unit Testing**: Swap `PgEventStore` with `InMemoryEventStore::new()` — identical trait, zero database required.

### 4. Build CQRS Read Models (`Projection` + `PgProjectionWorker`)

Run projections into a **Dedicated Read DB #2** with `LISTEN/NOTIFY` push updates and automatic `last_global_sequence` replay guards:

```rust
use chronos_core::prelude::*;
use chronos_store_pg::prelude::*;

let read_pool = PgPoolOptions::new().max_connections(10).connect(&read_db_url).await?;
let checkpoints = Arc::new(PgCheckpointStore::new(read_pool.clone()));
checkpoints.init_schema().await?;

let read_store = PgProtoReadStore::<OrderSummaryView>::new(read_pool, "order_summary");

// Inside your `Projection::apply(&self, event: &EventEnvelope)`:
// `read_store.upsert_at(&key, &view, event.global_sequence).await?;`
// Automatically skips stale/duplicate replays where `global_sequence <= last_global_sequence`.

let runner = Arc::new(ProjectionRunner::new(
    Arc::clone(&store),
    Arc::clone(&checkpoints),
    Arc::new(OrderSummaryProjection::new(read_store)),
));

// Live tailing via PostgreSQL LISTEN/NOTIFY (with polling fallback).
// Add `.with_leader_election("order_projections")` so multiple identical pods
// never perform duplicate projection work against a shared Read DB #2!
let worker = PgProjectionWorker::with_config(
    write_pool,
    runner,
    PgProjectionWorkerConfig::default().with_leader_election("order_projections"),
);
tokio::spawn(async move { let _ = worker.run(shutdown_rx).await; });

// Need to rebuild from scratch? Drop read views + reset checkpoint and replay:
// runner.rebuild().await?;
```

> **Zero-Extra-DB Mode**: Use `InMemoryReadStore` + `InMemoryCheckpointStore` instead of a second PostgreSQL database and call `runner.catch_up().await?` on startup.

### 5. Relay Outbox to Kafka & Consume CloudEvents with Inbox Deduplication

**Publisher (`OutboxRelay` -> Kafka/Redpanda):**

```rust
use chronos_broker_kafka::prelude::*;
use chronos_core::prelude::*;

let publisher = Arc::new(KafkaPublisher::new(
    &KafkaPublisherConfig::new("localhost:19092").client_id("order-svc-outbox"),
)?);
let relay = Arc::new(OutboxRelay::new(Arc::clone(&store), publisher));
// Wrap in `PgLeaderElection` when running multiple identical pods (e.g., Kubernetes):
// only 1 leader pod relays outbox rows at a time, with automatic failover on crash.
let election = PgLeaderElection::new(write_pool, "order-svc:outbox-relay");
tokio::spawn(async move {
    let _ = election
        .run_as_leader(shutdown_rx, |rx| {
            let relay = Arc::clone(&relay);
            async move { relay.run(rx).await }
        })
        .await;
});
```

**Consumer (`KafkaConsumerWorker` + `PgInboxStore` + Retry + DLQ):**

```rust
use chronos_broker_kafka::prelude::*;
use chronos_core::prelude::*;
use chronos_store_pg::prelude::*;

let inbox = Arc::new(PgInboxStore::new(service_pool));
let dlq_publisher = Arc::new(KafkaPublisher::new(&KafkaPublisherConfig::new("localhost:19092"))?);

let processor = Arc::new(ConsumerProcessor::new(
    "my-consumer-group",
    Arc::new(MyCloudEventHandler),
    inbox,
    Arc::clone(&dlq_publisher),
    RetryPolicy::default(),
));

let worker = KafkaConsumerWorker::new(
    &KafkaConsumerConfig::new("localhost:19092", "my-consumer-group", vec!["orders.events.v1".into()])
        .workers(3)                                 // 3 in-process StreamConsumers (safe per-partition ordering)
        .start_offset(StartOffset::CommittedOrLatest), // default; or CommittedOrEarliest / Earliest / Latest
    processor,
    dlq_publisher,
    ".dlq", // poison pills, Permanent errors & exhausted retries route to `orders.events.v1.dlq`
)?;
worker.run(shutdown_rx).await?;
```

> **Retention / Cleanup**: Periodically prune old published outbox rows, idempotency records, and inbox entries in production using `store.prune_published_outbox(Duration::from_secs(86_400 * 7))`, `store.prune_idempotency_records(...)`, and `inbox.prune_processed(...)`.

### 6. Propagate Trace & Idempotency Metadata Over gRPC (`chronos-grpc`)

Attach `ServerMetadataInterceptor` on incoming `tonic` servers and `ClientMetadataInterceptor` on outgoing clients so `correlation_id`, `causation_id`, W3C `traceparent`, and `x-idempotency-key` flow automatically across service hops:

```rust
use chronos_grpc::prelude::*;

// Server side: extract incoming metadata & run handler inside a task-local scope
let meta = request.chronos_metadata();
with_metadata_scope(meta, async move {
    // Any outgoing gRPC call using ClientMetadataInterceptor automatically inherits traceparent!
    let res = downstream_client.reserve_stock(req).await?;
    Ok(res)
}).await
```

### 7. Orchestrate Event-Sourced Sagas (`chronos-saga`)

Define forward actions and reverse-order compensations with per-step timeouts and crash recovery:

```rust
use std::time::Duration;
use chronos_saga::prelude::*;

let definition = SagaDefinition::<CheckoutState>::new("checkout_saga")
    .step(
        SagaStep::new("reserve_inventory")
            .timeout(Duration::from_secs(5))
            .execute(|state, meta| Box::pin(async move { /* call inventory-svc */ Ok(()) }))
            .compensate(|state, meta| Box::pin(async move { /* call ReleaseStock */ Ok(()) })),
    )
    .step(
        SagaStep::new("charge_payment")
            .timeout(Duration::from_secs(5))
            .execute(|state, meta| Box::pin(async move { /* call payment-svc */ Ok(()) }))
            .compensate(|state, meta| Box::pin(async move { /* call RefundPayment */ Ok(()) })),
    );

let runner = SagaRunner::new(Arc::clone(&store), Arc::new(definition));
// Safe on retries & crashes: starts a new saga or resumes an existing one by ID
let outcome = runner.execute_or_resume("saga-order-42", initial_state, &meta).await?;
```

---

## Testing, Linting & Benchmarks

```bash
# 1. Unit & in-memory integration tests (no Docker required)
cargo test --workspace

# 2. Formatting & strict Clippy (pedantic, zero warnings allowed)
cargo fmt --all -- --check
cargo clippy --workspace --all-targets -- -D warnings

# 3. Live integration tests against PostgreSQL & Redpanda
docker compose up -d --wait
cargo test -p chronos-store-pg -- --ignored
cargo test -p chronos-saga -- --ignored
cargo test -p chronos-broker-kafka -- --ignored

# 4. Criterion micro-benchmarks (HTML reports in target/criterion/report/index.html)
cargo bench --bench proto_encoding --bench engine_benchmarks
```

### Benchmarks (Apple Silicon, Release Mode)

| Benchmark | Median Time | Notes |
| :--- | ---: | :--- |
| `chronos_proto/event_envelope_encode` | **123 ns** | `prost` wire encoding (~8.1M ops/sec) |
| `chronos_proto/event_envelope_decode` | **424 ns** | `prost` wire decoding (~2.4M ops/sec) |
| `chronos_proto/cloudevent_build_and_encode` | **886 ns** | CNCF CloudEvents v1.0 + `proto_data` + trace attributes |
| `chronos_proto/cloudevent_decode_with_payload` | **1.03 µs** | CloudEvent envelope + typed Protobuf payload decode |
| `command_handler/execute_with_cloudevent_outbox` | **3.26 µs** | ~307K cmds/sec (load + validate + event + CloudEvent outbox) |
| `aggregate_load/full_replay_events/100` | **13.39 µs** | Full replay of 100 Protobuf events |
| `aggregate_load/full_replay_events/500` | **68.09 µs** | Full replay of 500 Protobuf events |
| `aggregate_load/full_replay_events/1000` | **139.92 µs** | Full replay of 1,000 Protobuf events |
| `aggregate_load/compacted_1_message_after_1000_events` | **191 ns** | **~733× faster** than replaying 1,000 events |
| `projection_rebuild/100_aggregates_1000_raw_events` | **186.25 µs** | ~537K aggregates/sec |
| `projection_rebuild/100_aggregates_compacted_to_100_messages` | **17.01 µs** | **~10.9× faster** (~5.88M aggregates/sec) |

---

## Documentation

- [Configuration Reference](docs/CONFIGURATION.md) — Every config struct, policy enum, default value, and available option across all crates.
- [Architecture Guide](docs/ARCHITECTURE.md) — Data flow, internal vs. external events, safe compaction, and dual-mode read models.
- [Roadmap](docs/ROADMAP.md) — Completed milestones across all 5 phases.
