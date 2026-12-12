# chronos-saga

[![Crates.io](https://img.shields.io/crates/v/chronos-saga.svg)](https://crates.io/crates/chronos-saga)
[![Docs.rs](https://docs.rs/chronos-saga/badge.svg)](https://docs.rs/chronos-saga)
[![License: MIT OR Apache-2.0](https://img.shields.io/badge/license-MIT%20OR%20Apache--2.0-blue.svg)](https://github.com/stavris8894/chronos/blob/main/LICENSE-MIT)

Event-sourced, stateful **Saga orchestrator** for [Chronos](https://github.com/stavris8894/chronos) microservices.

Sagas coordinate multi-step distributed workflows (across gRPC and Kafka) by persisting every step transition and Protobuf context snapshot into any Chronos `EventStore` — `InMemoryEventStore` for tests or `PgEventStore` in production.

## Features

- **`SagaDefinition` / `SagaStep`** — forward actions with per-step timeouts and compensating rollback actions.
- **`SagaRunner`** — `execute`, `execute_or_resume`, `resume`, and `load_state`. On failure or timeout, completed steps are compensated in reverse order.
- **Idempotency** — deterministic per-step idempotency keys so retried steps are safe to re-send.
- **`SagaRecoveryWorker`** — background watchdog (`SagaRecoveryConfig`, `SagaRecoverySweep`) that finds orphaned `Running` / `Compensating` sagas after a crash and resumes them.
- **State inspection** — `SagaState`, `SagaStatus`, `SagaOutcome`.

## Installation

```toml
[dependencies]
chronos-core = "0.2"
chronos-saga = "0.2"
```

## Learn more

- [Configuration reference](https://stavris8894.github.io/chronos/guide/configuration.html) (`SagaStep` options, `SagaRecoveryConfig`)
- [E-commerce showcase](https://github.com/stavris8894/chronos/tree/main/examples/ecommerce) — the order saga reserves inventory, charges payment, and compensates on failure

## License

Licensed under either of [Apache License, Version 2.0](https://github.com/stavris8894/chronos/blob/main/LICENSE-APACHE) or [MIT license](https://github.com/stavris8894/chronos/blob/main/LICENSE-MIT) at your option.
