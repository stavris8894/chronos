# chronos-store-pg

[![Crates.io](https://img.shields.io/crates/v/chronos-store-pg.svg)](https://crates.io/crates/chronos-store-pg)
[![Docs.rs](https://docs.rs/chronos-store-pg/badge.svg)](https://docs.rs/chronos-store-pg)
[![License: MIT OR Apache-2.0](https://img.shields.io/badge/license-MIT%20OR%20Apache--2.0-blue.svg)](https://github.com/stavris8894/chronos/blob/main/LICENSE-MIT)

PostgreSQL adapters for [Chronos](https://github.com/stavris8894/chronos), built on `sqlx`: a **Write DB** event store with a transactional outbox, and a **Dedicated Read DB #2** for CQRS projections.

## Features

**Write DB**
- `PgEventStore` — implements `chronos_core::store::EventStore` with ACID event + CloudEvents outbox writes, optimistic concurrency via row-level stream locks, Protobuf snapshots, safe compaction, and `LISTEN/NOTIFY` signaling.
- `PgInboxStore` — durable consumer deduplication (`chronos_inbox`).
- Write-side idempotency (`chronos_idempotency`).

**Dedicated Read DB #2**
- `PgCheckpointStore` — durable projection checkpoints.
- `PgProtoReadStore<V>` — Protobuf read views with per-row `last_global_sequence` replay guards.
- `PgProjectionWorker` — near-real-time projection tailing via `LISTEN/NOTIFY` with a polling fallback.

**Operations**
- `PgLeaderElection` — PostgreSQL advisory-lock leader election so only one replica runs a background worker.
- `PgMaintenanceWorker` — leader-elected retention pruning of `chronos_outbox`, `chronos_idempotency`, and `chronos_inbox`.

## Schema

The canonical SQL lives in [`schema/write.sql`](https://github.com/stavris8894/chronos/blob/main/crates/chronos-store-pg/schema/write.sql) and [`schema/read.sql`](https://github.com/stavris8894/chronos/blob/main/crates/chronos-store-pg/schema/read.sql) (also exported as `WRITE_SCHEMA_SQL` / `READ_SCHEMA_SQL`). `PgEventStore::init_schema()` creates the Write DB tables.

> **Pre-1.0:** schema changes between minor versions may require `reset_schema()` or a manual migration — check the [CHANGELOG](https://github.com/stavris8894/chronos/blob/main/CHANGELOG.md) before upgrading.

## Installation

```toml
[dependencies]
chronos-core = "0.2"
chronos-store-pg = "0.2"
sqlx = { version = "0.9", features = ["runtime-tokio", "tls-rustls-ring", "postgres"] }
```

## Learn more

- [Configuration reference](https://stavris8894.github.io/chronos/guide/configuration.html) (`PgEventStoreConfig`, `PgProjectionWorkerConfig`, `PgLeaderElectionConfig`, `PgMaintenanceConfig`)
- [E-commerce showcase](https://github.com/stavris8894/chronos/tree/main/examples/ecommerce) using PostgreSQL across four services

## License

Licensed under either of [Apache License, Version 2.0](https://github.com/stavris8894/chronos/blob/main/LICENSE-APACHE) or [MIT license](https://github.com/stavris8894/chronos/blob/main/LICENSE-MIT) at your option.
