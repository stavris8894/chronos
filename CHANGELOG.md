# Changelog

All notable changes to **Chronos** are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [0.1.0] - 2026-12-11

Initial public release of the **Chronos** workspace (`chronos-proto`, `chronos-core`, `chronos-store-pg`, `chronos-broker-kafka`, `chronos-grpc`, `chronos-saga`).

### Added
- **`chronos-proto`**: Protobuf envelopes (`EventEnvelope`, `SnapshotRecord`, `OutboxEnvelope`, `EventMetadata`, `IdempotencyRecord`) and official CNCF `io.cloudevents.v1.CloudEvent` helpers with W3C `traceparent`, `correlationid`, `causationid`, and `partitionkey`.
- **`chronos-core`**: Event Sourcing, CQRS, and Messaging traits (`Aggregate`, `DomainEvent`, `IntegrationEvent`, `EventStore`, `Projection`, `CheckpointStore`, `BrokerPublisher`, `InboxStore`, `MessageHandler`), `CommandHandler` with write-side idempotency & projection-guarded compaction (`SnapshotEvery`, `CompactOnTerminal`), configurable `OrderingKey` (`Unordered`, `AggregateId`, `Custom`), `ProjectionRunner`, `OutboxRelay`, `ConsumerProcessor` with exponential backoff & DLQ, and full in-memory test engine.
- **`chronos-store-pg`**: PostgreSQL Write DB (`PgEventStore`, `PgInboxStore`, `chronos_idempotency`, transactional outbox, `LISTEN/NOTIFY`) and Dedicated Read DB #2 (`PgCheckpointStore`, `PgProtoReadStore` with `last_global_sequence` replay guards, `PgProjectionWorker`).
- **`chronos-broker-kafka`**: Kafka / Redpanda producer & consumer worker (`KafkaPublisher`, `KafkaConsumerWorker`) with CloudEvents v1.0 `ce_*` headers, partition-key ordering, manual offset commits, inbox deduplication, retries, and DLQ routing.
- **`chronos-grpc`**: `tonic` server/client metadata interceptors, `tokio::task_local!` context propagation (`correlation_id`, `causation_id`, `traceparent`, `x-idempotency-key`), and `ChronosError` -> `tonic::Status` conversions.
- **`chronos-saga`**: Event-sourced stateful Saga orchestrator (`SagaDefinition`, `SagaStep`, `SagaRunner`) with per-step timeouts, deterministic step idempotency keys, reverse-order compensating rollbacks, and crash recovery (`resume()` / `execute_or_resume()`).
