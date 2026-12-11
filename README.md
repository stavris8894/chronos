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
├── crates/
│   ├── chronos-proto/   # Shared Protobuf envelope, snapshot & outbox schemas
│   └── chronos-core/    # Core traits, CommandHandler, ProjectionRunner & in-memory engine
└── (upcoming)
    ├── chronos-store-pg/
    ├── chronos-broker-kafka/
    ├── chronos-grpc/
    ├── chronos-saga/
    └── examples/ecommerce-saga/
```

## Quick Start

```bash
cargo test --workspace
cargo clippy --workspace --all-targets -- -D warnings
```
