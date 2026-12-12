<div class="chronos-hero">

# Chronos

<p class="chronos-tagline">
An <strong>Event-Driven Architecture (EDA)</strong>, <strong>CQRS</strong>, <strong>Event Sourcing</strong>, and <strong>Stateful Saga</strong> framework for Rust microservices — built with <strong>Protocol Buffers</strong> (<code>prost</code> + <code>tonic</code>) and <strong>CNCF CloudEvents v1.0</strong> across gRPC, Kafka, and PostgreSQL.
</p>

<div class="chronos-badges">
  <a href="https://github.com/stavris8894/chronos/actions/workflows/ci.yml"><img src="https://github.com/stavris8894/chronos/actions/workflows/ci.yml/badge.svg" alt="CI"></a>
  <a href="https://crates.io/crates/chronos-core"><img src="https://img.shields.io/crates/v/chronos-core.svg" alt="Crates.io"></a>
  <a href="https://docs.rs/chronos-core"><img src="https://docs.rs/chronos-core/badge.svg" alt="Docs.rs"></a>
  <a href="https://github.com/stavris8894/chronos/blob/main/LICENSE-MIT"><img src="https://img.shields.io/badge/license-MIT%20OR%20Apache--2.0-blue.svg" alt="License: MIT OR Apache-2.0"></a>
</div>

<div class="chronos-cta">
  <a class="chronos-btn chronos-btn-primary" href="getting-started/quickstart-bank-account.html">2-Minute Quickstart</a>
  <a class="chronos-btn chronos-btn-secondary" href="guide/architecture.html">Architecture Guide</a>
  <a class="chronos-btn chronos-btn-secondary" href="guide/configuration.html">Configuration Reference</a>
  <a class="chronos-btn chronos-btn-secondary" href="https://github.com/stavris8894/chronos">GitHub Repository</a>
</div>

</div>

## Quick Install

Pick only the crates your service needs in `Cargo.toml` (Rust `1.100+`, Edition 2024):

```toml
[dependencies]
chronos-proto = "0.2"
chronos-core = "0.2"
chronos-store-pg = "0.2"       # PostgreSQL Write DB & Dedicated Read DB #2
chronos-broker-kafka = "0.2"   # Kafka / Redpanda CloudEvents v1.0 transport
chronos-grpc = "0.2"           # tonic trace & idempotency interceptors
chronos-saga = "0.2"           # Event-sourced stateful Saga orchestrator
```

See [Installation & Setup](getting-started/installation.md) for system prerequisites (`protoc`, `cmake`) and local Docker Compose infrastructure.

---

## Key Capabilities

<div class="chronos-grid">
  <div class="chronos-card">
    <h3>Protobuf + CloudEvents v1.0</h3>
    <p>Internal domain events, snapshots, and gRPC APIs use Protocol Buffers; external broker messages are wrapped in standard <code>io.cloudevents.v1.CloudEvent</code> envelopes with W3C <code>traceparent</code>, <code>correlationid</code>, <code>causationid</code>, and <code>partitionkey</code>.</p>
  </div>
  <div class="chronos-card">
    <h3>Event Sourcing &amp; Safe Compaction</h3>
    <p>Replay aggregates from immutable streams, snapshot non-destructively (<code>SnapshotEvery(N)</code>), or collapse terminal streams to <strong>1 checkpoint row</strong> (<code>CompactOnTerminal</code>) guarded by <code>CheckpointStore::min_checkpoint()</code>.</p>
  </div>
  <div class="chronos-card">
    <h3>Dual-Mode CQRS Read Models</h3>
    <p>Materialize rebuildable projections into a <strong>Dedicated Read DB #2</strong> via PostgreSQL <code>LISTEN/NOTIFY</code>, or run in <strong>Zero-Extra-DB Mode</strong> with <code>InMemoryReadStore</code> warmed from the Write DB on startup.</p>
  </div>
  <div class="chronos-card">
    <h3>End-to-End Idempotency</h3>
    <p>Atomic write-side <code>idempotency_key</code> deduplication, per-row <code>last_global_sequence</code> replay guards on projections, consumer <code>InboxStore</code> deduplication, and deterministic per-step Saga keys.</p>
  </div>
  <div class="chronos-card">
    <h3>Multi-Pod PgLeaderElection</h3>
    <p>PostgreSQL advisory-lock leader election ensures only one replica runs <code>OutboxRelay</code> or <code>PgProjectionWorker</code> at a time, with automatic failover when a pod restarts.</p>
  </div>
  <div class="chronos-card">
    <h3>Event Upcasting</h3>
    <p>Evolve event schemas without migrations: <code>UpcasterChain</code> upgrades <code>v1 → v2 → v3</code> on read via <code>UpcastingEventStore</code>, with cycle detection and compacted-checkpoint passthrough.</p>
  </div>
  <div class="chronos-card">
    <h3>Operations &amp; Health</h3>
    <p><code>ProjectionManager</code> with lag reporting, <code>SagaRecoveryWorker</code> crash recovery, <code>PgMaintenanceWorker</code> retention pruning, and <code>HealthRegistry</code> health checks.</p>
  </div>
  <div class="chronos-card">
    <h3>Stateful Sagas &amp; Rollbacks</h3>
    <p><code>chronos-saga</code> orchestrates forward steps with per-step timeouts, reverse-order compensating rollbacks, and crash recovery via <code>execute_or_resume()</code>.</p>
  </div>
</div>

---

## Architecture at a Glance

```mermaid
flowchart LR
    Client["gRPC Client"] -->|"tonic gRPC + traceparent + x-idempotency-key"| Handler["CommandHandler&lt;A&gt;"]

    subgraph WriteDB["Service Write DB (PostgreSQL)"]
        Events["chronos_events (Protobuf)"]
        Snaps["chronos_snapshots"]
        Idem["chronos_idempotency"]
        Outbox["chronos_outbox (CloudEvents v1.0)"]
        Inbox["chronos_inbox"]
    end

    Handler -->|"1 ACID Tx + pg_notify"| WriteDB

    Events -->|"LISTEN/NOTIFY + fallback poll"| Proj["ProjectionRunner / PgProjectionWorker"]
    Proj --> ReadDB["Read Model\n(Dedicated Read DB #2\nOR InMemoryReadStore)"]
    Client -->|"Fast CQRS Query"| ReadDB

    Outbox -->|"OutboxRelay"| Kafka["Kafka / Redpanda\n(CloudEvents v1.0 + ce_* headers)"]
    Kafka -->|"KafkaConsumerWorker\n(Inbox dedup + Retry + DLQ)"| OtherSvc["Downstream Services\n& Saga Orchestrator"]
```

Dive deeper in the [Architecture Guide](guide/architecture.md).

---

## Benchmark Highlights

Measured with Criterion on Apple Silicon (release mode):

<div class="chronos-metrics">
  <div class="chronos-metric">
    <span class="chronos-metric-value">123 ns</span>
    <span class="chronos-metric-label"><code>EventEnvelope</code> encode (~8.1M ops/s)</span>
  </div>
  <div class="chronos-metric">
    <span class="chronos-metric-value">3.26 µs</span>
    <span class="chronos-metric-label">Full command + CloudEvent outbox (~307K/s)</span>
  </div>
  <div class="chronos-metric">
    <span class="chronos-metric-value">~733×</span>
    <span class="chronos-metric-label">Faster load after compaction (191 ns vs 139.9 µs)</span>
  </div>
  <div class="chronos-metric">
    <span class="chronos-metric-value">~10.9×</span>
    <span class="chronos-metric-label">Faster projection rebuild (5.88M aggregates/s)</span>
  </div>
</div>

---

## Workspace Crates

| Crate | Crates.io | Docs.rs | Purpose |
| :--- | :---: | :---: | :--- |
| **`chronos-proto`** | [crates.io](https://crates.io/crates/chronos-proto) | [docs.rs](https://docs.rs/chronos-proto) | Shared Protobuf envelopes (`EventEnvelope`, `SnapshotRecord`, `OutboxEnvelope`, `EventMetadata`, `IdempotencyRecord`) & CNCF `io.cloudevents.v1.CloudEvent` |
| **`chronos-core`** | [crates.io](https://crates.io/crates/chronos-core) | [docs.rs](https://docs.rs/chronos-core) | Core traits (`Aggregate`, `DomainEvent`, `IntegrationEvent`, `EventStore`, `Projection`, `CheckpointStore`, `BrokerPublisher`, `InboxStore`), `CommandHandler`, `ProjectionRunner`, `OutboxRelay`, `ConsumerProcessor`, and in-memory test engine |
| **`chronos-store-pg`** | [crates.io](https://crates.io/crates/chronos-store-pg) | [docs.rs](https://docs.rs/chronos-store-pg) | PostgreSQL Write DB (`PgEventStore`, `PgInboxStore`, `PgLeaderElection`) & Dedicated Read DB #2 (`PgCheckpointStore`, `PgProtoReadStore`, `PgProjectionWorker` with `LISTEN/NOTIFY`) |
| **`chronos-broker-kafka`** | [crates.io](https://crates.io/crates/chronos-broker-kafka) | [docs.rs](https://docs.rs/chronos-broker-kafka) | Kafka / Redpanda transport (`KafkaPublisher`, `KafkaConsumerWorker` via `rdkafka`) with CloudEvents v1.0 headers, manual offset commits, poison-pill protection & DLQ |
| **`chronos-grpc`** | [crates.io](https://crates.io/crates/chronos-grpc) | [docs.rs](https://docs.rs/chronos-grpc) | `tonic` server/client interceptors, `tokio::task_local!` metadata propagation (`correlation_id`, `causation_id`, `traceparent`, `x-idempotency-key`), and `ChronosError` -> `tonic::Status` conversions |
| **`chronos-saga`** | [crates.io](https://crates.io/crates/chronos-saga) | [docs.rs](https://docs.rs/chronos-saga) | Event-sourced stateful Saga orchestrator (`SagaStep`, `SagaDefinition`, `SagaRunner`) with per-step timeouts, reverse-order compensation & crash `resume()` |

---

## Where to Go Next

- **[Quickstart: Bank Account](getting-started/quickstart-bank-account.md)** — Run a complete Event-Sourced + CQRS Axum REST service in 2 minutes with zero Docker.
- **[Microservices Showcase: E-Commerce](getting-started/ecommerce-showcase.md)** — Explore a 4-microservice checkout system with Sagas, rollbacks, Database-per-Service, and Redpanda CloudEvents.
- **[Standalone Flow Inspector](guide/flow-inspector.md)** — Visualize live service topology, OTLP traces, and auto-discovered Kafka CloudEvents topics.
- **[Configuration Reference](guide/configuration.md)** — Every config struct, policy enum, default value, and option across all crates.
- **[Architecture Guide](guide/architecture.md)** — Deep dive into internal vs. external events, projection-guarded compaction, and dual-mode read models.
- **[Changelog](project/changelog.md)** & **[Roadmap](project/roadmap.md)** — Release history and completed milestones.
