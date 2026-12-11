# Chronos

An **Event-Driven Architecture (EDA)**, **CQRS**, **Event Sourcing**, and **Stateful Saga** framework for Rust microservices—built with **Protocol Buffers** (`prost` + `tonic`) and **CNCF CloudEvents v1.0** as the unified wire and storage contract across gRPC, Kafka, and PostgreSQL.

## Key Features

- **Protobuf Everywhere + CNCF CloudEvents v1.0**: Internal domain events, aggregate snapshots, and gRPC services use Protocol Buffers; external broker events are wrapped in standard `io.cloudevents.v1.CloudEvent` Protobuf envelopes with W3C `traceparent`, `correlationid`, and `causationid`.
- **Event Replay + Safe Projection-Guarded Compaction**: Replay aggregates from immutable event streams, take non-destructive snapshots (`SnapshotEvery(N)`), or collapse terminal-state streams down to **1 single checkpoint message** (`CompactOnTerminal`)—guarded by `CheckpointStore::min_checkpoint()` so Read Models never lose unread events.
- **Dual-Mode Read Models (CQRS)**:
  - **Dedicated Read DB #2**: Materialize automatic, rebuildable projections and checkpoints into a separate PostgreSQL database (`chronos_read`) updated in near-real-time via `LISTEN/NOTIFY` with a polling fallback.
  - **Zero-Extra-DB Mode**: Project into `InMemoryReadStore` (warmed on startup from the Write DB) or load aggregates on demand via `CommandHandler::load()`.
- **Transactional Outbox Relay & Inbox Idempotency**: Atomic ACID writes of internal events + external CloudEvents outbox -> background `OutboxRelay` -> Kafka/Redpanda (`rdkafka`) -> `KafkaConsumerWorker` with manual offset commits, `InboxStore` deduplication, exponential backoff retries, and Dead Letter Queue (DLQ) routing.
- **gRPC Trace Propagation & Event-Sourced Sagas**: `tonic` server/client interceptors with `tokio::task_local!` trace propagation + `chronos-saga` orchestrating forward steps with per-step timeouts, reverse-order compensating rollbacks, and crash recovery (`resume()`).

---

## Architecture Overview

```mermaid
flowchart LR
    Client["gRPC Client"] -->|"tonic gRPC + traceparent"| OrderSvc["CommandHandler&lt;A&gt;"]

    subgraph WriteDB["Write DB #1 (PostgreSQL chronos_write)"]
        Events["chronos_events (Protobuf)"]
        Snaps["chronos_snapshots"]
        Outbox["chronos_outbox (CloudEvents v1.0)"]
        Inbox["chronos_inbox"]
    end

    OrderSvc -->|"1 ACID Tx + pg_notify"| WriteDB

    Events -->|"LISTEN/NOTIFY + fallback poll"| Proj["ProjectionRunner"]
    Proj --> ReadDB["Read Model\n(Dedicated DB #2 chronos_read\nOR InMemoryReadStore)"]
    Client -->|"Fast CQRS Query"| ReadDB

    Outbox -->|"OutboxRelay"| Kafka["Kafka / Redpanda\n(CloudEvents v1.0 + ce_* headers)"]
    Kafka -->|"ConsumerProcessor\n(Inbox dedup + Retry + DLQ)"| OtherSvc["Downstream Services\n& Saga Orchestrator"]
```

### E-Commerce Checkout Saga Rollback Flow (`examples/ecommerce-saga`)

```mermaid
sequenceDiagram
    participant Client
    participant OrderSvc as order-svc (CQRS + Saga)
    participant InvSvc as inventory-svc (gRPC)
    participant PaySvc as payment-svc (gRPC)
    participant Kafka as Redpanda (CloudEvents)

    Client->>OrderSvc: PlaceOrder ($999.00, x-correlation-id)
    OrderSvc->>InvSvc: ReserveStock (gRPC + traceparent)
    InvSvc-->>OrderSvc: Reserved (stock 4 -> 3)
    OrderSvc->>PaySvc: ChargePayment ($999.00 > $500 limit)
    PaySvc-->>OrderSvc: FailedPrecondition (Card Declined)
    Note over OrderSvc: SagaRunner reverses completed steps
    OrderSvc->>InvSvc: Compensate: ReleaseStock (stock 3 -> 4)
    OrderSvc->>OrderSvc: CancelOrder + Compact to 1 checkpoint row
    OrderSvc->>Kafka: OutboxRelay -> OrderCancelled (CloudEvent v1.0)
    OrderSvc-->>Client: status = CANCELLED (inventory restored)
```

---

## Workspace Layout

| Crate | Purpose |
| :--- | :--- |
| [`chronos-proto`](crates/chronos-proto) | Shared Protobuf envelopes (`EventEnvelope`, `SnapshotRecord`, `OutboxEnvelope`, `EventMetadata`) & official CNCF `io.cloudevents.v1.CloudEvent` |
| [`chronos-core`](crates/chronos-core) | Core traits (`Aggregate`, `DomainEvent`, `IntegrationEvent`, `EventStore`, `Projection`, `CheckpointStore`, `BrokerPublisher`, `InboxStore`, `MessageHandler`), `CommandHandler`, `ProjectionRunner`, `OutboxRelay`, `ConsumerProcessor`, and in-memory engine |
| [`chronos-store-pg`](crates/chronos-store-pg) | PostgreSQL Write DB #1 (`PgEventStore`, `PgInboxStore`) + Dedicated Read DB #2 (`PgCheckpointStore`, `PgProtoReadStore`, `PgProjectionWorker` with `LISTEN/NOTIFY`) |
| [`chronos-broker-kafka`](crates/chronos-broker-kafka) | Kafka / Redpanda transport (`KafkaPublisher`, `KafkaConsumerWorker` via `rdkafka`) with CloudEvents v1.0 headers, manual offset commit, poison-pill protection & DLQ |
| [`chronos-grpc`](crates/chronos-grpc) | `tonic` server/client interceptors, `tokio::task_local!` metadata propagation, and `ChronosError` -> `tonic::Status` conversions |
| [`chronos-saga`](crates/chronos-saga) | Event-sourced stateful Saga orchestrator (`SagaStep`, `SagaDefinition`, `SagaRunner`) with per-step timeouts, reverse-order compensation & crash `resume()` |
| [`examples/ecommerce-saga`](examples/ecommerce-saga) | Runnable 3-microservice gRPC + Kafka + CQRS + Saga rollback showcase (`order-svc`, `inventory-svc`, `payment-svc`) |

## Documentation

- [Architecture Guide](docs/ARCHITECTURE.md) — Data flow, internal vs. external events, safe compaction, and dual-mode read models.
- [Roadmap](docs/ROADMAP.md) — Completed milestones across all 5 phases.

---

## Quick Start

```bash
# 1. Run all unit & in-memory integration tests (including 3-service gRPC Saga E2E)
cargo test --workspace
cargo clippy --workspace --all-targets -- -D warnings

# 2. Run the 3-microservice E-Commerce Saga demo (standalone, no Docker required)
cargo run -p ecommerce-saga

# 3. Run against live PostgreSQL (Write DB + Read DB #2), Redpanda/Kafka & Jaeger UI
docker compose up -d --wait
cargo run -p ecommerce-saga -- --live
cargo test -p chronos-store-pg -- --ignored
cargo test -p chronos-saga -- --ignored
cargo test -p chronos-broker-kafka -- --ignored

# 4. Run Criterion micro-benchmarks (HTML reports in target/criterion/report/index.html)
cargo bench --bench proto_encoding --bench engine_benchmarks
```

---

## Benchmarks (Apple Silicon, Release Mode)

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
