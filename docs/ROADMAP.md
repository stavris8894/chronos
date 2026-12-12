# Chronos Roadmap

> This roadmap is a living plan. Milestones and scope may change based on feedback —
> open an issue or discussion on [GitHub](https://github.com/stavris8894/chronos) to propose or vote on items.
>
> **Scope principle:** Chronos is a library. It ships building blocks (traits, workers, health checks) plus docs and examples.
> Framework and deployment wiring is left to the application, except for integrations with dependencies Chronos already uses (`tonic`, `sqlx`, `rdkafka`).

## Completed

| Release | Highlights |
| :--- | :--- |
| **v0.1.0** | Protobuf + CNCF CloudEvents v1.0 foundation (`chronos-proto`), core Event Sourcing / CQRS engine with projection-guarded compaction (`chronos-core`), PostgreSQL Write DB + Dedicated Read DB #2 with `LISTEN/NOTIFY` and leader election (`chronos-store-pg`), transactional outbox → Kafka/Redpanda with inbox dedup, retries & DLQ (`chronos-broker-kafka`), `tonic` trace/idempotency interceptors (`chronos-grpc`), event-sourced Saga orchestrator (`chronos-saga`), Flow Inspector, e-commerce showcase, CI & benchmarks. |
| **v0.2.0** | Event Upcasting (`UpcasterChain`, `UpcastingEventStore`), `ProjectionManager` with lag reporting, `SagaRecoveryWorker`, `PgMaintenanceWorker` retention, reusable health checks (`HealthRegistry`), redesigned Inspector (topic browser, consumer lag, publish, DLQ replay), mdBook docs site, automated releases. |

See the [CHANGELOG](https://github.com/stavris8894/chronos/blob/main/CHANGELOG.md) for full details.

---

## v0.3 — Observability & Developer Experience
- [ ] **Metrics**: exporter-agnostic metrics via the `metrics` facade (users plug in Prometheus, OpenTelemetry, etc.) for command latency, append conflicts, outbox backlog, projection lag, consumer retries & DLQ counts (today only W3C `traceparent` propagation exists; no metrics are emitted)
- [ ] **Built-in health checks** (only `ProjectionLagHealthCheck` ships today): `PgHealthCheck`, `KafkaHealthCheck`, `OutboxBacklogHealthCheck`
- [ ] **Health check integration**: optional `serde` feature on `HealthReport` / `ComponentHealth` / `HealthStatus` (framework-agnostic JSON) and `grpc.health.v1` support in `chronos-grpc` via `tonic-health`, plus a docs snippet for HTTP frameworks
- [ ] **Derive macros** (`chronos-macros`): `#[derive(DomainEvent)]`, `#[derive(IntegrationEvent)]` to remove boilerplate
- [ ] **Aggregate test DSL**: Given / When / Then helpers (`given(events).when(cmd).then_expect(events)`)
- [ ] **Onboarding polish**: refresh `examples/bank-account` and its quickstart page as the canonical starting point

## v0.4 — Schema Evolution & Sagas 2.0
- [ ] **Snapshot upcasting** / automatic snapshot invalidation on schema version change
- [ ] **Contract checks**: Buf breaking-change detection in CI for public `.proto` contracts
- [ ] **Durable timers**: persisted scheduled commands / saga deadlines that survive restarts
- [ ] **Process managers / choreography**: event-driven sagas reacting to integration events (complementing the orchestrator)

## v0.5 — Adapters & Scale
- [ ] **Read store adapters**: Redis and MongoDB `ReadStore` implementations (`chronos-read-store`)
- [ ] **Alternative broker**: NATS JetStream `BrokerPublisher` / consumer worker
- [ ] **Partitioned `chronos_events`** (PostgreSQL declarative partitioning) & cold-storage archival of compacted streams
- [ ] **Multi-tenancy**: tenant-scoped streams, outbox & projections (today `tenant_id` can only travel in metadata headers / `OrderingKey::Custom`)
- [ ] **GDPR crypto-shredding**: per-subject encryption keys for personal data in events

## v1.0 — Stability
- [ ] Public API review & stabilization across all 6 crates
- [ ] `cargo-semver-checks` in CI and documented MSRV policy
- [ ] Complete `docs.rs` examples for every public API (per-crate READMEs added in v0.2.x)
- [ ] Production usage guide (docs only): running multiple replicas with `PgLeaderElection`, schema init & upgrades between versions, retention tuning, and an operational checklist
- [ ] Security review of SQL, consumer and gRPC surfaces
