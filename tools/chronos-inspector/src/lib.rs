//! Standalone, domain-agnostic **Chronos Flow Inspector**.
//!
//! Dynamically discovers:
//! - Kafka / Redpanda topics, partition counts, and live CNCF `CloudEvents` v1.0 streams
//! - Distributed service-to-service flows via `POST /api/telemetry/ingest`
//! - OpenTelemetry OTLP/HTTP JSON traces via `POST /v1/traces`
//!
//! Renders a live, dynamically laid-out microservice topology, sequence diagram,
//! trace explorer, and `CloudEvents` inspector with zero domain coupling.

pub mod kafka;
pub mod otlp;
pub mod server;
pub mod state;
