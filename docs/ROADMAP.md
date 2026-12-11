# Chronos Roadmap

## Phase 1 — Core Engine & Protobuf Foundation (Completed)
- [x] Cargo workspace setup (Rust 2024 edition, strict `clippy::pedantic`, zero `unsafe`)
- [x] `chronos-proto`: Protobuf schemas (`EventEnvelope`, `SnapshotRecord`, `OutboxEnvelope`, `EventMetadata`, and CNCF `io.cloudevents.v1.CloudEvent`) compiled via `build.rs` + `prost`
- [x] `chronos-core`:
  - [x] `Aggregate`, `DomainEvent`, `IntegrationEvent`, `CommandOutcome`, `Metadata`
  - [x] `EventStore` trait (atomic events + outbox append, optimistic concurrency, snapshots, safe compaction)
  - [x] `Projection`, `CheckpointStore`, `ProjectionRunner` (`sync_once`, `catch_up`, `rebuild`)
  - [x] `CommandHandler` with `CompactionPolicy` & projection-guarded terminal compaction
  - [x] `InMemoryEventStore`, `InMemoryCheckpointStore`, `InMemoryReadStore` (Zero-Extra-DB mode)
  - [x] End-to-end integration tests (`order_lifecycle.rs`)

## Phase 2 — Real Databases (Write DB + Dedicated Read DB #2) (Completed)
- [x] `docker-compose.yml` for local dev (PostgreSQL Write DB #1, PostgreSQL Read DB #2, Redpanda/Kafka)
- [x] `chronos-store-pg`:
  - [x] Canonical pre-1.0 SQL schemas (`schema/write.sql` & `schema/read.sql`) with `init_schema()` and drop/recreate `reset_schema()`
  - [x] ACID transaction for `append()` (internal events + CloudEvents v1.0 outbox + row-level stream lock + deadlock-free global sequence ordering)
  - [x] Safe SQL compaction (`compact_stream`) & `PgProjectionWorker` (`LISTEN/NOTIFY` with polling fallback)
  - [x] Dedicated Read DB #2 adapters (`PgCheckpointStore` + `PgProtoReadStore<V>`)
  - [x] Live 2-DB PostgreSQL integration test suite (`tests/pg_cqrs_lifecycle.rs`)

## Phase 3 — Kafka Broker, Outbox Relay & Inbox Idempotency (Completed)
- [x] `chronos-core::broker`:
  - [x] `BrokerPublisher`, `InboxStore`, `MessageHandler`, `IncomingMessage`, `DeadLetterRecord`, `RetryPolicy`, `ConsumerProcessor`, and `OutboxRelay`
  - [x] `InMemoryBroker` & `InMemoryInboxStore` + deterministic offline integration tests (`tests/outbox_inbox_dlq.rs`)
- [x] `chronos-store-pg`: `PgInboxStore` & `chronos_inbox` table for durable PostgreSQL consumer deduplication
- [x] `chronos-broker-kafka`:
  - [x] `KafkaPublisher` (`rdkafka::FutureProducer` with `enable.idempotence = true`, `acks = all`, CloudEvents v1.0 Protobuf structured mode + mirrored `ce_*` & `traceparent` headers)
  - [x] `KafkaConsumerWorker` (`rdkafka::StreamConsumer` with manual offset commit, poison-pill protection, Inbox dedup, exponential backoff retries & DLQ routing)
  - [x] Live Redpanda / Kafka end-to-end test (`tests/kafka_outbox_inbox_dlq.rs`)

## Phase 4 — gRPC Interop & Stateful Saga Engine (Completed)
- [x] `chronos-grpc`:
  - [x] `tonic` server/client interceptors (`ServerMetadataInterceptor`, `ClientMetadataInterceptor`) + task-local `with_metadata_scope` propagating `correlation_id`, `causation_id`, `traceparent`, and `x-chronos-*` headers
  - [x] Helper conversions between `ChronosError` and `tonic::Status` (`IntoGrpcStatus`, `ResultGrpcExt::map_grpc_err`)
- [x] `chronos-saga`:
  - [x] Event-sourced persisted `SagaStep`, `SagaDefinition`, and `SagaRunner` backed by any `EventStore` (`InMemoryEventStore` or `PgEventStore`)
  - [x] Forward steps with per-step timeouts, reverse-order compensating rollback actions, and crash recovery (`SagaRunner::resume`)

## Phase 5 — Portfolio Showcase Demo & Polish (Completed)
- [x] `examples/ecommerce`: Production multi-service workspace layout (`contracts/` for public gRPC + Kafka `CloudEvents` schemas, 4 independent service crates & binaries under `services/` — `inventory-svc`, `payment-svc`, `order-svc`, `notification-svc` — each with private `proto/internal.proto`, plus decoupled `flow-inspector/` Web UI via `TracingFlowLayer`)
- [x] End-to-end Write-Side Command Idempotency (`chronos_idempotency`, `x-idempotency-key` in `chronos-grpc`, deterministic Saga step keys & `execute_or_resume` in `chronos-saga`, per-row `last_global_sequence` replay guard in `PgProtoReadStore` & `InMemoryReadStore`)
- [x] Configurable External Message Ordering (`OrderingKey::Unordered`, `AggregateId`, `Custom(id)` with per-command/event/handler precedence, CNCF `CloudEvents` `partitionkey` extension, and `NULL` Kafka keys for unordered distribution)
- [x] OpenTelemetry + Jaeger all-in-one (`jaeger:1.64.0`) added to `docker-compose.yml`
- [x] GitHub Actions CI (`.github/workflows/ci.yml`: `cargo fmt --check`, `cargo clippy`, `cargo test`, plus live PostgreSQL service integration job)
- [x] Criterion benchmarks & Mermaid architecture/sequence diagrams in `README.md`
