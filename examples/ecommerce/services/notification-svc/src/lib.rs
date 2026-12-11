//! `notification-svc`: Independent Kafka `CloudEvents` v1.0 consumer microservice.
//!
//! Subscribes to `ecommerce.orders.v1` and deduplicates at-least-once deliveries
//! via Chronos's Transactional Inbox (`InboxStore` / `PgInboxStore`).

pub mod handler;

pub use handler::NotificationHandler;
