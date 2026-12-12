# Changelog

All notable changes to **Chronos** are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [0.2.0] - 2026-12-12

Production-readiness release adding zero-migration Event Upcasting, multi-projection coordination & lag reporting, crash-resilient Saga recovery, automated PostgreSQL retention maintenance, reusable health checks, and a redesigned **Chronos Inspector** debug suite.

### Added
- **`chronos-core`**:
  - **Event Upcasting (`chronos_core::upcast`)**: `EventUpcaster`, `UpcasterChain` (`v1 -> v2 -> v3` chaining with cycle/self-loop detection and compacted-checkpoint passthrough), `upgrade_envelope`, and `UpcastingEventStore<S>`, plus `.with_upcasters(...)` on `CommandHandler` and `ProjectionRunner`.
  - **Multi-Projection Management & Lag Reporting (`chronos_core::projection`)**: `EventStore::head_global_sequence()`, `ProjectionLag`, `ProjectionRunner::sync_projection` / `rebuild_all` / `lag_report`, and `ProjectionManager` (`ProjectionManagerConfig`, `run` / `spawn`, graceful shutdown, targeted `rebuild`).
  - **Reusable Health Checks (`chronos_core::health`)**: `HealthStatus` (`Healthy`, `Degraded`, `Unhealthy`), `ComponentHealth`, `HealthReport`, `HealthCheck`, `HealthRegistry`, and `ProjectionLagHealthCheck`.
- **`chronos-saga`**:
  - **`SagaRecoveryWorker` (`chronos_saga::recovery`)**: Background crash-recovery watchdog (`SagaRecoveryConfig`, `SagaRecoverySweep`) that scans any `EventStore` for orphaned `Running`/`Compensating` Sagas and resumes them via `SagaRunner::resume`.
- **`chronos-store-pg`**:
  - **`PgMaintenanceWorker` (`chronos_store_pg::maintenance`)**: Leader-elected background retention worker (`PgMaintenanceConfig`, `PgMaintenanceReport`) pruning expired `chronos_outbox`, `chronos_idempotency`, and `chronos_inbox` rows.
  - O(1) `PgEventStore::head_global_sequence()`.
- **Tooling, Docs & Examples**:
  - **Chronos Inspector**: Redesigned app-shell UX with left workspace sidebar, slide-over `<dialog>` detail drawer, direct Kafka **Topics & Messages** browser (`GET /api/kafka/topics/{topic}/messages`), **Consumer Group Per-Partition Lag** (`GET /api/kafka/groups/{group}/lag`), **Publish Test Message** (`POST /api/kafka/topics/{topic}/publish`), **DLQ Replay** (`POST /api/kafka/dlq/replay`), and clickable topology node filtering.
  - **E-Commerce Example**: Interactive CLI frontend client (`ecommerce-demo -- interactive`), `NotificationService` gRPC query API (`:50054`), and `PgMaintenanceWorker` in `order-svc`.
  - **GitHub Pages Docs**: `mdBook` + `mdbook-mermaid` single-source-of-truth site (`website/`) automatically including `docs/CONFIGURATION.md`.
  - **Automated Release Pipeline**: `.github/workflows/release.yml` now triggers automatically on `Cargo.toml` version bumps merged to `main`, publishing all 6 crates and creating the git tag + GitHub Release.

## [0.1.0] - 2026-12-11

Initial public release of the **Chronos** workspace (`chronos-proto`, `chronos-core`, `chronos-store-pg`, `chronos-broker-kafka`, `chronos-grpc`, `chronos-saga`).

### Added
- **`chronos-proto`**: Protobuf envelopes (`EventEnvelope`, `SnapshotRecord`, `OutboxEnvelope`, `EventMetadata`, `IdempotencyRecord`) and official CNCF `io.cloudevents.v1.CloudEvent` helpers with W3C `traceparent`, `correlationid`, `causationid`, and `partitionkey`.
- **`chronos-core`**: Event Sourcing, CQRS, and Messaging traits (`Aggregate`, `DomainEvent`, `IntegrationEvent`, `EventStore`, `Projection`, `CheckpointStore`, `BrokerPublisher`, `InboxStore`, `MessageHandler`), `CommandHandler` with write-side idempotency & projection-guarded compaction (`SnapshotEvery`, `CompactOnTerminal`), configurable `OrderingKey` (`Unordered`, `AggregateId`, `Custom`), `ProjectionRunner`, `OutboxRelay`, `ConsumerProcessor` with exponential backoff & DLQ, and full in-memory test engine.
- **`chronos-store-pg`**: PostgreSQL Write DB (`PgEventStore`, `PgInboxStore`, `chronos_idempotency`, transactional outbox, `LISTEN/NOTIFY`), Dedicated Read DB #2 (`PgCheckpointStore`, `PgProtoReadStore` with `last_global_sequence` replay guards, `PgProjectionWorker`), multi-pod PostgreSQL advisory-lock leader election (`PgLeaderElection`), and retention pruning helpers (`prune_published_outbox`, `prune_idempotency_records`, `prune_processed`).
- **`chronos-broker-kafka`**: Kafka / Redpanda producer & consumer worker (`KafkaPublisher`, `KafkaConsumerWorker`) with CloudEvents v1.0 `ce_*` headers, partition-key ordering, configurable `StartOffset` (`CommittedOrLatest` default, `CommittedOrEarliest`, `Earliest`, `Latest`), in-process multi-worker pools (`workers(N)`), manual offset commits, inbox deduplication, retries, and DLQ routing.
- **`chronos-grpc`**: `tonic` server/client metadata interceptors, `tokio::task_local!` context propagation (`correlation_id`, `causation_id`, `traceparent`, `x-idempotency-key`), and `ChronosError` -> `tonic::Status` conversions.
- **`chronos-saga`**: Event-sourced stateful Saga orchestrator (`SagaDefinition`, `SagaStep`, `SagaRunner`) with per-step timeouts, deterministic step idempotency keys, reverse-order compensating rollbacks, and crash recovery (`resume()` / `execute_or_resume()`).
- **Tooling & Docs**: Standalone domain-agnostic **Chronos Flow Inspector** (`tools/chronos-inspector`) with dynamic Kafka topic / CloudEvents discovery and OTLP trace visualization, plus complete [Configuration Reference](docs/CONFIGURATION.md).
