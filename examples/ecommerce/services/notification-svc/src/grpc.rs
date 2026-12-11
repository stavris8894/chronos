//! `tonic` gRPC Query server for `notification-svc` (`ListNotifications`).

use std::sync::Arc;
use std::time::Instant;

use chronos_grpc::prelude::*;
use ecommerce_contracts::notification::v1::notification_service_server::{
    NotificationService, NotificationServiceServer,
};
use ecommerce_contracts::notification::v1::{ListNotificationsRequest, ListNotificationsResponse};
use tonic::{Request, Response, Status};
use tracing::info;

use crate::store::NotificationStore;

/// gRPC implementation of [`NotificationService`].
#[derive(Clone)]
pub struct NotificationGrpcService {
    store: Arc<dyn NotificationStore>,
}

impl std::fmt::Debug for NotificationGrpcService {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("NotificationGrpcService")
            .finish_non_exhaustive()
    }
}

impl NotificationGrpcService {
    /// Creates a new [`NotificationGrpcService`] backed by `store`.
    #[must_use]
    pub fn new(store: Arc<dyn NotificationStore>) -> Self {
        Self { store }
    }
}

#[tonic::async_trait]
impl NotificationService for NotificationGrpcService {
    async fn list_notifications(
        &self,
        request: Request<ListNotificationsRequest>,
    ) -> Result<Response<ListNotificationsResponse>, Status> {
        let meta = request.chronos_metadata();
        let req = request.into_inner();
        let started = Instant::now();

        let filter = if req.customer_id.is_empty() {
            None
        } else {
            Some(req.customer_id.as_str())
        };
        let notifications = self.store.list(filter).await.map_grpc_err()?;

        info!(
            target: "chronos.flow",
            correlation_id = %meta.correlation_id,
            traceparent = %meta.traceparent,
            from = "client",
            to = "notification-svc",
            protocol = "gRPC",
            kind = "response",
            summary = %format!("ListNotifications -> {} sent", notifications.len()),
            duration_ms = u64::try_from(started.elapsed().as_millis()).unwrap_or(0),
            customer_filter = %req.customer_id,
            count = notifications.len(),
            "served ListNotifications query"
        );

        Ok(Response::new(ListNotificationsResponse { notifications }))
    }
}

/// Builds the intercepted [`NotificationServiceServer`] ready to mount on `tonic::transport::Server`.
#[must_use]
pub fn build_grpc_server(
    store: Arc<dyn NotificationStore>,
) -> tonic::service::interceptor::InterceptedService<
    NotificationServiceServer<NotificationGrpcService>,
    ServerMetadataInterceptor,
> {
    NotificationServiceServer::with_interceptor(
        NotificationGrpcService::new(store),
        ServerMetadataInterceptor,
    )
}
