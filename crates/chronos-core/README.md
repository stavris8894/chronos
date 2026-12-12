# chronos-core

[![Crates.io](https://img.shields.io/crates/v/chronos-core.svg)](https://crates.io/crates/chronos-core)
[![Docs.rs](https://docs.rs/chronos-core/badge.svg)](https://docs.rs/chronos-core)
[![License: MIT OR Apache-2.0](https://img.shields.io/badge/license-MIT%20OR%20Apache--2.0-blue.svg)](https://github.com/stavris8894/chronos/blob/main/LICENSE-MIT)

Core traits and engine of [Chronos](https://github.com/stavris8894/chronos) — an **Event Sourcing**, **CQRS**, and **Event-Driven Architecture** framework for Rust microservices.

`chronos-core` is storage- and broker-agnostic. It ships a complete **in-memory engine**, so you can build and test your domain without PostgreSQL or Kafka, then swap in [`chronos-store-pg`](https://crates.io/crates/chronos-store-pg) and [`chronos-broker-kafka`](https://crates.io/crates/chronos-broker-kafka) for production.

## Features

| Module | Highlights |
| :--- | :--- |
| `aggregate`, `event` | `Aggregate`, `CommandOutcome`, `DomainEvent`, `IntegrationEvent`, `Metadata`, configurable `OrderingKey` (`Unordered`, `AggregateId`, `Custom`) |
| `handler` | `CommandHandler` with optimistic concurrency, write-side idempotency, and `CompactionPolicy` (`SnapshotEvery(N)`, projection-guarded `CompactOnTerminal`) |
| `store` | `EventStore` trait (atomic events + transactional outbox append, snapshots, compaction, `head_global_sequence`) |
| `projection` | `Projection`, `CheckpointStore`, `ProjectionRunner`, multi-projection `ProjectionManager`, and `ProjectionLag` reporting |
| `upcast` | Zero-migration schema evolution: `EventUpcaster`, `UpcasterChain`, `UpcastingEventStore` |
| `broker` | `BrokerPublisher`, `InboxStore`, `MessageHandler`, `OutboxRelay`, `ConsumerProcessor` with exponential backoff `RetryPolicy` and DLQ routing |
| `health` | `HealthRegistry`, `HealthCheck`, `HealthReport`, `HealthStatus`, `ProjectionLagHealthCheck` |
| `memory` | `InMemoryEventStore`, `InMemoryCheckpointStore`, `InMemoryReadStore`, `InMemoryBroker`, `InMemoryInboxStore` |

Everything commonly needed is re-exported from `chronos_core::prelude`.

## Installation

```toml
[dependencies]
chronos-core = "0.2"
chronos-proto = "0.2"
```

## Getting started

The [bank account quickstart](https://github.com/stavris8894/chronos/tree/main/examples/bank-account) shows a complete aggregate, command handler, and projection using the in-memory engine. The [configuration reference](https://stavris8894.github.io/chronos/guide/configuration.html) documents every builder option.

## License

Licensed under either of [Apache License, Version 2.0](https://github.com/stavris8894/chronos/blob/main/LICENSE-APACHE) or [MIT license](https://github.com/stavris8894/chronos/blob/main/LICENSE-MIT) at your option.
