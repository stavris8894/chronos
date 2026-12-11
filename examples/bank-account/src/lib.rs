//! Minimal **Chronos Quickstart** — Single-service Event Sourcing + Zero-Extra-DB
//! CQRS (`InMemoryReadStore`) + `SnapshotEvery(5)` + Write-Side Idempotency + Axum REST API.

/// Generated Protobuf contracts for the Bank Account aggregate and read view.
#[allow(missing_docs, clippy::all, clippy::pedantic)]
pub mod proto {
    include!(concat!(env!("OUT_DIR"), "/bank.v1.rs"));
}

pub mod domain;
pub mod projection;
