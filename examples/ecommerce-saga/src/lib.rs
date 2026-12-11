//! Chronos E-Commerce Saga Portfolio Showcase.
//!
//! Demonstrates all 6 Chronos crates working together across 3 real `tonic` gRPC
//! microservices (`inventory-svc`, `payment-svc`, `order-svc`):
//! - Protobuf-first Event Sourcing & CNCF `CloudEvents` v1.0 Transactional Outbox
//! - Dual-Mode CQRS (Dedicated PostgreSQL Read DB #2 OR Zero-Extra-DB In-Memory)
//! - Safe projection-guarded terminal stream compaction (collapsing history to 1 row)
//! - `tonic` gRPC tracing/correlation propagation (`ServerMetadataInterceptor` + `ClientMetadataInterceptor`)
//! - Event-sourced stateful Saga orchestration with reverse-order rollback on payment decline

/// Generated `ecommerce.v1` Protobuf messages and `tonic` gRPC clients/servers.
pub mod pb {
    #![allow(missing_docs, clippy::all, clippy::pedantic)]
    tonic::include_proto!("ecommerce.v1");
}

pub mod cluster;
pub mod inventory;
pub mod order;
pub mod payment;
pub mod saga;
