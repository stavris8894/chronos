# Chronos

An Event-Driven Architecture (EDA), CQRS, Event Sourcing, and Saga framework for Rust microservices—built with **Protobuf** as the unified contract across gRPC, Kafka, and the Event Store.

## Key Features

- **Protobuf-First Event Sourcing**: Internal domain events, snapshots, and external integration events are encoded as Protobuf messages (`prost`).
- **Event Replay + Safe Compaction**: Replay aggregates from immutable event streams, take non-destructive snapshots, or compact terminal-state aggregates down to **1 single checkpoint message**—guarded by minimum projection checkpoints so read models never miss an event.
- **Dual-Mode Read Models (CQRS)**:
  - **Dedicated Read DB**: Materialize automatic, replayable projections into a second database (e.g. PostgreSQL #2, MongoDB, or Redis) with checkpointing.
  - **Zero-Extra-DB Mode**: Keep projections in-memory (warmed on startup from compacted/replayed events) or load aggregates on demand.
- **Internal vs. External Event Boundary**: Keeps domain internals decoupled from Kafka integration contracts using the **Transactional Outbox** pattern.
- **Sagas & gRPC**: Stateful Saga orchestration with compensating actions, plus `tonic` gRPC tracing/correlation interceptors.

## Documentation

- [Architecture Guide](docs/ARCHITECTURE.md) — Data flow, internal vs. external events, safe compaction, and dual-mode read models.
- [Roadmap](docs/ROADMAP.md) — Current progress and upcoming milestones.

## Workspace Layout

```text
chronos/
├── .agents/rules/       # Workspace architecture & Rust guidelines
├── docs/                # Architecture documentation & roadmap
├── docker/              # PostgreSQL multi-DB init scripts
├── docker-compose.yml   # Local Postgres (chronos_write + chronos_read) & Redpanda
├── crates/
│   ├── chronos-proto/       # Shared Protobuf & CNCF CloudEvents v1.0 schemas
│   ├── chronos-core/        # Core traits, CommandHandler, ProjectionRunner, OutboxRelay & ConsumerProcessor
│   ├── chronos-store-pg/    # PostgreSQL Write DB #1 (EventStore + Inbox) & Read DB #2 + LISTEN/NOTIFY worker
│   ├── chronos-broker-kafka/# Kafka / Redpanda CloudEvents producer, consumer group worker & DLQ transport
│   ├── chronos-grpc/        # tonic gRPC interceptors, task-local trace propagation & error-to-Status mapping
│   └── chronos-saga/        # Event-sourced stateful Saga orchestrator with timeouts, compensation & resume
└── (upcoming)
    └── examples/ecommerce-saga/
```

## Quick Start

```bash
# Unit & in-memory tests + strict pedantic lints
cargo test --workspace
cargo clippy --workspace --all-targets -- -D warnings

# Live PostgreSQL (Write DB + Read DB), Saga & Redpanda/Kafka integration tests
docker compose up -d
cargo test -p chronos-store-pg -- --ignored
cargo test -p chronos-saga -- --ignored
cargo test -p chronos-broker-kafka -- --ignored

# Criterion micro-benchmarks (Protobuf, CloudEvents v1.0, Replay vs. Compaction)
cargo bench --bench proto_encoding --bench engine_benchmarks
```

## Benchmarks (Apple Silicon, Release Mode)

| Benchmark | Median Time | Notes |
| :--- | ---: | :--- |
| `chronos_proto/event_envelope_encode` | **123 ns** | `prost` wire encoding |
| `chronos_proto/event_envelope_decode` | **424 ns** | `prost` wire decoding |
| `chronos_proto/cloudevent_build_and_encode` | **886 ns** | CNCF CloudEvents v1.0 + `proto_data` + trace attributes |
| `chronos_proto/cloudevent_decode_with_payload` | **1.03 µs** | CloudEvent envelope + typed Protobuf payload decode |
| `command_handler/execute_with_cloudevent_outbox` | **3.26 µs** | ~307K cmds/sec (load + validate + event + CloudEvent outbox) |
| `aggregate_load/full_replay_events/100` | **13.39 µs** | Full replay of 100 Protobuf events |
| `aggregate_load/full_replay_events/500` | **68.09 µs** | Full replay of 500 Protobuf events |
| `aggregate_load/full_replay_events/1000` | **139.92 µs** | Full replay of 1,000 Protobuf events |
| `aggregate_load/compacted_1_message_after_1000_events` | **191 ns** | **~733× faster** than replaying 1,000 events |
| `projection_rebuild/100_aggregates_1000_raw_events` | **186.25 µs** | ~537K aggregates/sec |
| `projection_rebuild/100_aggregates_compacted_to_100_messages` | **17.01 µs** | **~10.9× faster** (~5.88M aggregates/sec) |
