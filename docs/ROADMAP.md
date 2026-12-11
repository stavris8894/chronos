# Chronos Roadmap

## Phase 1 — Core Engine & Protobuf Foundation (Completed)
- [x] Cargo workspace setup (Rust 2024 edition, strict `clippy::pedantic`, zero `unsafe`)
- [x] `chronos-proto`: Protobuf schemas (`EventEnvelope`, `SnapshotRecord`, `OutboxEnvelope`, `EventMetadata`) compiled via `build.rs` + `prost`
- [x] `chronos-core`:
  - [x] `Aggregate`, `DomainEvent`, `IntegrationEvent`, `CommandOutcome`, `Metadata`
  - [x] `EventStore` trait (atomic events + outbox append, optimistic concurrency, snapshots, safe compaction)
  - [x] `Projection`, `CheckpointStore`, `ProjectionRunner` (`sync_once`, `catch_up`, `rebuild`)
  - [x] `CommandHandler` with `CompactionPolicy` & projection-guarded terminal compaction
  - [x] `InMemoryEventStore`, `InMemoryCheckpointStore`, `InMemoryReadStore` (Zero-Extra-DB mode)
  - [x] End-to-end integration tests (`order_lifecycle.rs`)

## Phase 2 — Real Databases (Write DB + Dedicated Read DB #2) (Next)
- [ ] `docker-compose.yml` for local dev (PostgreSQL Write DB, Read DB #2, Redpanda/Kafka)
- [ ] `chronos-store-pg`:
  - [ ] SQL migrations (`events`, `snapshots`, `outbox` tables with unique version constraints)
  - [ ] ACID transaction for `append()` (internal events + outbox)
  - [ ] Safe SQL compaction (`compact_stream`) & `LISTEN/NOTIFY` or polling tail for projections
  - [ ] Integration tests against live PostgreSQL
- [ ] Read DB #2 adapter (`CheckpointStore` + projection helper for dedicated Read DB mode — PostgreSQL #2 / MongoDB / Redis)

## Phase 3 — Kafka Broker, Outbox Relay & Inbox Idempotency
- [ ] `chronos-broker-kafka`:
  - [ ] `BrokerPublisher` / `BrokerConsumer` traits
  - [ ] Background Outbox Relay worker (`pending_outbox` -> Kafka -> `mark_outbox_published`)
  - [ ] Inbox deduplication store (idempotent consumer handling)
  - [ ] Retry with exponential backoff + Dead Letter Queue (DLQ) topic routing

## Phase 4 — gRPC Interop & Stateful Saga Engine
- [ ] `chronos-grpc`:
  - [ ] `tonic` client/server interceptors propagating `correlation_id`, `causation_id`, and `traceparent`
  - [ ] Helper conversions between `ChronosError` and `tonic::Status`
- [ ] `chronos-saga`:
  - [ ] Persisted `Saga` trait & `SagaRunner`
  - [ ] Forward steps (gRPC command / Kafka event) + compensating rollback actions on failure/timeout

## Phase 5 — Portfolio Showcase Demo & Polish
- [ ] `examples/ecommerce-saga`: 3 microservices (`order-svc`, `inventory-svc`, `payment-svc`) communicating via gRPC + Kafka, demonstrating CQRS (2 DBs + in-memory mode), terminal compaction, and Saga rollback
- [ ] OpenTelemetry + Jaeger tracing visualization in `docker-compose.yml`
- [ ] GitHub Actions CI (`cargo fmt --check`, `cargo clippy`, `cargo test`)
- [ ] Benchmarks & architecture diagrams in `README.md`
