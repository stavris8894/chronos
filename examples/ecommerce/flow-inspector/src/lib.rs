//! **Chronos E-Commerce Flow Inspector** — local dev cluster composer,
//! `TracingFlowLayer`, and Axum + SSE Flow Inspector Web UI wrapping the 4
//! independent microservices (`inventory-svc`, `payment-svc`, `order-svc`,
//! `notification-svc`).

pub mod cluster;
pub mod telemetry;
pub mod ui;
