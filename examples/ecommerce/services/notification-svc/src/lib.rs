//! Standalone **Notification Service** (`notification-svc`) — Kafka `CloudEvents`
//! consumer + `NotificationService` gRPC Query API backed by `notification_db`.

pub mod grpc;
pub mod handler;
pub mod store;

pub use grpc::{NotificationGrpcService, build_grpc_server};
pub use handler::NotificationHandler;
pub use store::{InMemoryNotificationStore, NotificationStore, PgNotificationStore};
