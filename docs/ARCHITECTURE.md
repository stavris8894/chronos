# Chronos Architecture

Chronos is a modular **Event-Driven Architecture (EDA)**, **CQRS**, **Event Sourcing**, and **Saga** framework for Rust microservices, designed around **Protocol Buffers** as the single wire and storage contract.

---

## 1. End-to-End Microservice Data Flow

```text
  gRPC Command (Protobuf) ──► ┌──────────────────────────┐
                              │  CommandHandler<A>       │
                              │  1. load (snapshot+log)  │
                              │  2. A::handle(&self,cmd) │
                              └────────────┬─────────────┘
                                           │ Internal + External Protobuf Events
                                           ▼
                   ┌──────────────────────────────────────────────┐
                   │        WRITE DB (PostgreSQL, 1 ACID Tx)      │
                   │  • events   (Protobuf BYTEA + version + seq) │
                   │  • snapshots (Protobuf BYTEA + is_terminal)  │
                   │  • outbox   (External Protobuf for Kafka)    │
                   └──────────┬───────────────────────┬───────────┘
                              │                       │
        (1) Internal stream   │                       │ (2) Outbox Relay Worker
            tail + checkpoint │                       │     (at-least-once)
                              ▼                       ▼
                 ┌────────────────────┐     ┌────────────────────┐
                 │  ProjectionRunner  │     │  Kafka / Redpanda  │
                 │  (Auto-calculated) │     │  (External Events) │
                 └─────────┬──────────┘     └─────────┬──────────┘
                           │                          │
                           ▼                          ▼
                 ┌────────────────────┐     ┌────────────────────┐
                 │  READ MODEL        │     │  Other Services &  │
                 │  • Dedicated DB #2 │     │  Saga Orchestrator │
                 │  • OR In-Memory    │     │  (gRPC + Kafka)    │
                 └────────────────────┘     └────────────────────┘
                           ▲
  gRPC Query (Protobuf) ───┘  (or direct on-demand CommandHandler::load())
```

---

## 2. Core Design Principles

### 2.1 Protobuf Everywhere (`chronos-proto`)
One schema toolchain (`prost` + `tonic`) powers:
- **Write DB Event Store**: Internal domain events stored as `EventEnvelope` (`payload: bytes`, `event_type`, `schema_version`, `is_compacted`, `EventMetadata`).
- **Snapshots & Compaction**: Aggregate state serialized as `SnapshotRecord` / compacted `EventEnvelope`.
- **External Messaging**: Integration events wrapped in CNCF **CloudEvents v1.0** (`io.cloudevents.v1.CloudEvent` inside `OutboxEnvelope` with `topic`, `partition_key`, `source`, `type`, `subject`, `time`, `traceparent`, `correlationid`, `causationid`, and `proto_data`) and published to Kafka.
- **Service-to-Service RPC**: Synchronous commands and queries over `tonic` gRPC.

### 2.2 Internal Domain Events vs. External Integration Events & Message Ordering
- **Internal (`DomainEvent`)**: Fine-grained state transitions private to one microservice. They drive aggregate replay and automatic projections.
- **External (`IntegrationEvent`)**: Explicit, versioned contracts for other microservices. Written into the **Transactional Outbox** in the **same database transaction** as internal events—eliminating the dual-write problem between DB and Kafka.
- **Configurable Ordering (`OrderingKey`)**: Each service decides whether an external event needs strict FIFO ordering and *which ID* defines the ordering boundary (precedence: `CommandOutcome::with_ordering` / `.unordered()` > `IntegrationEvent::ordering_key` > `CommandHandler::with_default_ordering`):
  - `OrderingKey::Unordered` — publishes with a `NULL` Kafka key (no `partitionkey` attribute) so messages distribute evenly across all partitions for maximum throughput.
  - `OrderingKey::AggregateId` (default) — guarantees strict FIFO ordering per emitting aggregate instance.
  - `OrderingKey::Custom(id)` — guarantees strict FIFO ordering by any service-chosen domain ID (e.g., `customer_id` or `tenant_id`), mirrored onto the CNCF `CloudEvents` `partitionkey` extension (`ce_partitionkey` Kafka header).

### 2.3 Event Replay, Snapshots & Safe Terminal Compaction
Loading an aggregate replays events from the latest snapshot or compacted checkpoint forward. Chronos supports two optimization strategies:
1. **Non-Destructive Snapshots (`SnapshotEvery(N)`)**: Periodically saves a Protobuf `SnapshotRecord` at version `N` while preserving full event history.
2. **Terminal / Explicit Stream Compaction (`CompactOnTerminal` / `compact()`)**:
   - When an aggregate reaches a final state (`aggregate.is_terminal() == true`), Chronos collapses events `1..=N` into **one single compacted checkpoint message** (`is_compacted = true`) at `global_sequence = max_seq`.
   - **Projection Safety Guard**: Before pruning old events, Chronos queries `CheckpointStore::min_checkpoint()`. If any registered projection has not yet processed up to `max_seq`, compaction is safely deferred (saving a non-destructive snapshot in the meantime) so no Read Model loses events.
   - **Full Rebuild Compatibility**: Because 1 compacted `EventEnvelope` remains in the global log with `is_compacted = true`, already-caught-up projections skip it, while newly added or rebuilt projections receive it via `Projection::handle_compacted_state` and reconstruct the final read view in 1 step.

### 2.4 Dual-Mode Read Models (CQRS)
Projections implement one trait (`Projection`) and run in either mode without changing domain code:
- **Dedicated Read DB Mode (DB #2)**: Projections materialize query-optimized views and checkpoints into a separate database (e.g., PostgreSQL #2, MongoDB, or Redis). Supports full wipe-and-replay via `ProjectionRunner::rebuild()`.
- **Zero-Extra-DB Mode**:
  - **In-Memory Projections**: Materialize views into `InMemoryReadStore` and warm up automatically from the Write DB on startup.
  - **On-Demand Replay**: Load any aggregate directly by ID via `CommandHandler::load()` (reads 1 compacted/snapshot message + any trailing events).

### 2.5 Optimistic Concurrency & End-to-End Idempotency
Chronos enforces idempotency across all four architectural layers:
- **Write Side (Command / Event Ingestion)**: Every `EventStore::append()` enforces `ExpectedVersion` (`NoStream`, `Exact(v)`, or `Any`) AND supports an optional `idempotency_key` (`Metadata::idempotency_key`, propagated over gRPC via `x-idempotency-key`). Checked and persisted atomically in `chronos_idempotency` (Protobuf `IdempotencyRecord`) inside the same ACID transaction as `chronos_events` + `chronos_outbox`, so sequential, concurrent, or post-compaction retries return the original `AppendResult` (`deduplicated = true`) without appending duplicate events or outbox rows.
- **Consumer Side (Kafka → Service)**: Kafka consumers track processed `CloudEvents` `message_id`s in `chronos_inbox` (`InboxStore` / `PgInboxStore`) for idempotent at-least-once processing, with exponential backoff retries and Dead Letter Queue (DLQ) routing.
- **Read Model Projections (Write DB → Read DB #2)**: In addition to `chronos_checkpoints`, `PgProtoReadStore` and `InMemoryReadStore` track per-row `last_global_sequence` watermarks (`apply_at` / `upsert_at` returning `ReadApplyOutcome::SkippedDuplicate`) so crash-recovery replays never double-count.
- **Saga & Domain Layer**: `SagaRunner` automatically derives deterministic per-step idempotency keys (`saga:{saga_id}:step:{name}` and `saga:{saga_id}:comp:{name}`) and offers `execute_or_resume()` for idempotent workflow retries, while service aggregates keep domain transitions naturally safe.

### 2.6 Sagas & Distributed Tracing
- **Correlation Propagation**: `EventMetadata` carries `correlation_id`, `causation_id`, and W3C `traceparent` across gRPC interceptors, Write DB events, Outbox messages, and Kafka headers.
- **Stateful Sagas**: Modeled as event-sourced state machines persisted in the Write DB, orchestrating multi-service steps (via gRPC or Kafka) with automatic compensating actions on failure or timeout.

### 2.7 Schema Evolution & Operations (v0.2)
- **Event Upcasting**: `EventUpcaster`s are registered in an `UpcasterChain` (`v1 -> v2 -> v3`, with cycle/self-loop detection and passthrough of compacted checkpoints). `UpcastingEventStore<S>` wraps any `EventStore`; `CommandHandler` and `ProjectionRunner` accept `.with_upcasters(...)`. Stored events are never rewritten.
- **Multi-Projection Management**: `ProjectionManager` runs many projections with graceful shutdown and targeted `rebuild`; `ProjectionRunner::lag_report` returns `ProjectionLag` using the O(1) `EventStore::head_global_sequence()`.
- **Crash Recovery**: `SagaRecoveryWorker` scans any `EventStore` for orphaned `Running` / `Compensating` Sagas and resumes them via `SagaRunner::resume`.
- **Retention**: `PgMaintenanceWorker` (leader-elected) prunes expired `chronos_outbox`, `chronos_idempotency`, and `chronos_inbox` rows.
- **Health Checks**: `HealthRegistry` aggregates `HealthCheck`s into a `HealthReport` (`Healthy` / `Degraded` / `Unhealthy`); `ProjectionLagHealthCheck` is built in.

---

## 3. Workspace Crate Map

| Crate | Status | Responsibility |
| :--- | :--- | :--- |
| `chronos-proto` | Implemented | Shared `.proto` contracts (`EventEnvelope`, `SnapshotRecord`, `OutboxEnvelope`, `IdempotencyRecord`, `EventMetadata`, plus CNCF `io.cloudevents.v1.CloudEvent`) & `prost` helpers |
| `chronos-core` | Implemented | Core traits (`Aggregate`, `DomainEvent`, `IntegrationEvent`, `EventStore`, `Projection`, `CheckpointStore`, `BrokerPublisher`, `InboxStore`, `MessageHandler`), `CommandHandler`, `ProjectionRunner`, `OutboxRelay`, `ConsumerProcessor`, upcasting, `ProjectionManager`, health checks, and in-memory engine |
| `chronos-store-pg` | Implemented | PostgreSQL Write DB (`PgEventStore`, `PgInboxStore`: canonical `schema/write.sql` + `init_schema`/`reset_schema`, ACID event+CloudEvents outbox append, snapshots, safe compaction, `pg_notify`) + Dedicated Read DB #2 (`PgCheckpointStore`, `PgProtoReadStore`, `PgProjectionWorker` with `LISTEN/NOTIFY` + polling fallback) + `PgMaintenanceWorker` retention pruning |
| `chronos-read-store` | Optional / Future | Additional Read DB #2 adapters (e.g., MongoDB / Redis) |
| `chronos-broker-kafka` | Implemented | Kafka / Redpanda transport (`KafkaPublisher` & `KafkaConsumerWorker` via `rdkafka`) with CloudEvents v1.0 Protobuf + `ce_*` headers, manual offset commits, Inbox deduplication, exponential backoff retries & DLQ routing |
| `chronos-grpc` | Implemented | `tonic` gRPC server/client interceptors, task-local `Metadata` & W3C `traceparent` propagation, and `ChronosError` -> `tonic::Status` conversions |
| `chronos-saga` | Implemented | Event-sourced stateful Saga orchestrator (`SagaStep`, `SagaDefinition`, `SagaRunner`) with per-step timeouts, reverse-order compensations, crash recovery (`resume`), and `SagaRecoveryWorker` |
| `examples/ecommerce/contracts` | Implemented | Shared **public** wire contracts only (gRPC APIs + Kafka `CloudEvents` payloads); private domain events & snapshots stay inside each service |
| `examples/ecommerce/services/*` | Implemented | 4 independent microservice crates & binaries (`inventory-svc`, `payment-svc`, `order-svc`, `notification-svc`) with clean `domain` / `grpc` / `projection` / `saga` boundaries |
| `examples/ecommerce/flow-inspector` | Implemented | Local dev cluster composer, decoupled `TracingFlowLayer`, and interactive Flow Inspector Web UI (`--ui` / `--live`) |
