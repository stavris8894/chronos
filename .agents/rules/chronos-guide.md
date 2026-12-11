# Chronos Project & Rust Mentorship Rules

## 1. Collaboration & Teaching Style
- The author is learning Rust while building **Chronos** as an open-source GitHub portfolio project.
- **Always follow modern, idiomatic Rust best practices** (Rust 2024 edition, `rustc >= 1.89`, Cargo workspace).
- **Explain *what* we are adding and *why* it is designed that way in Rust** (ownership, traits, `Result<T, E>`, `Arc`/`RwLock`, `async_trait`, crate boundaries, etc.) at every step.
- Work in clean, well-tested, incremental steps rather than dumping huge batches of code without explanation.

## 2. Architecture Invariants (Keep Consistent Across All Crates)
- **Protobuf Everywhere**: Internal domain events, aggregate snapshots/compacted states, external Kafka integration events, and gRPC contracts all use Protocol Buffers (`prost` / `tonic`). Shared envelopes live in `chronos-proto`.
- **Internal vs. External Event Boundary**:
  - `DomainEvent`: internal facts stored in the service's Write DB (driving aggregate replay & projections).
  - `IntegrationEvent`: explicit external contracts wrapped in **CNCF CloudEvents v1.0** (`io.cloudevents.v1.CloudEvent` Protobuf format), queued atomically in the **Transactional Outbox**, and published to Kafka/MQ.
- **Event Replay + Safe Compaction**:
  - Aggregates reconstruct state by replaying internal Protobuf events (starting from the latest snapshot or compacted checkpoint).
  - Terminal-state aggregates (`aggregate.is_terminal() == true`) or explicit `compact()` calls collapse historical events `<= version` into **1 single compacted Protobuf checkpoint message** (`is_compacted = true`).
  - **Safety guard**: Non-forced compaction must check `CheckpointStore::min_checkpoint()` so no registered Read-DB projection ever loses unread events. If projections lag, fall back to a non-destructive snapshot.
- **Dual-Mode Read Models (CQRS)**:
  - **Dedicated Read DB Mode**: Projections materialize views & checkpoints into a second database (e.g., PostgreSQL #2, MongoDB, or Redis) with full `rebuild()` support from sequence `0`.
  - **Zero-Extra-DB Mode**: Projections materialize into `InMemoryReadStore` (warmed on startup from the Write DB) or callers query aggregates on demand via `CommandHandler::load()`.
- **Microservices Interop & Sagas**:
  - Synchronous commands/queries use **gRPC (`tonic`)** with `correlation_id`, `causation_id`, and W3C `traceparent` propagation.
  - Stateful **Sagas** orchestrate multi-service flows across gRPC + Kafka with persisted steps and compensating actions.

## 3. Rust Code Hygiene
- Keep `[workspace.lints]` green with **0 warnings**: run `cargo test --workspace && cargo clippy --workspace --all-targets -- -D warnings` after every change.
- `#![forbid(unsafe_code)]` workspace-wide.
- No `.unwrap()` or `.expect()` in library code (except provably infallible invariants like encoding into a growable `Vec<u8>`, documented with a comment). Use `thiserror` error enums and `?`.
- **Pre-1.0 Database Schema Policy**: Until Chronos publishes a stable `1.0` release, evolve canonical SQL schema files (`schema/write.sql`, `schema/read.sql`) in-place and drop/recreate tables (`reset_schema()`) rather than maintaining incremental migration scripts.
- Keep `docs/ARCHITECTURE.md` and `docs/ROADMAP.md` updated whenever a phase or crate is added.
- Start with clean Rust traits; defer proc-macros (`chronos-macros`) until the core API stabilizes.
