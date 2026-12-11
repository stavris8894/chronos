//! `tonic` server & client interceptors and task-local [`Metadata`] propagation.

use std::future::Future;

use chronos_core::event::Metadata;
use tonic::service::Interceptor;
use tonic::{Request, Status};
use tracing::debug;

use crate::metadata::{extract_or_new_metadata, inject_metadata_if_absent};
use crate::status::chronos_error_to_status;

tokio::task_local! {
    static CURRENT_METADATA: Metadata;
}

/// Runs `future` inside a task-local scope carrying `metadata`.
///
/// Any outgoing gRPC client equipped with [`ClientMetadataInterceptor::from_task_local()`]
/// invoked inside `future` automatically propagates `correlation_id`, `causation_id`,
/// `traceparent`, and custom headers without threading `Metadata` manually.
pub async fn with_metadata_scope<F, T>(metadata: Metadata, future: F) -> T
where
    F: Future<Output = T>,
{
    CURRENT_METADATA.scope(metadata, future).await
}

/// Returns a clone of the active task-local [`Metadata`], if currently inside
/// [`with_metadata_scope`].
#[must_use]
pub fn current_metadata() -> Option<Metadata> {
    CURRENT_METADATA.try_with(Clone::clone).ok()
}

/// Server-side `tonic` [`Interceptor`] that extracts `x-correlation-id`,
/// `x-causation-id`, `traceparent`, and `x-chronos-*` headers from incoming RPCs,
/// mints a fresh `UUIDv7` `correlation_id` if absent, and attaches [`Metadata`]
/// to `request.extensions()`.
#[derive(Debug, Default, Clone, Copy)]
pub struct ServerMetadataInterceptor;

impl ServerMetadataInterceptor {
    /// Creates a new [`ServerMetadataInterceptor`].
    #[must_use]
    pub const fn new() -> Self {
        Self
    }
}

impl Interceptor for ServerMetadataInterceptor {
    fn call(&mut self, mut request: Request<()>) -> Result<Request<()>, Status> {
        let meta = extract_or_new_metadata(request.metadata());
        debug!(
            correlation_id = meta.correlation_id,
            causation_id = meta.causation_id,
            traceparent = meta.traceparent,
            "extracted Chronos metadata on incoming gRPC request"
        );
        request.extensions_mut().insert(meta);
        Ok(request)
    }
}

/// Client-side `tonic` [`Interceptor`] that injects Chronos [`Metadata`] onto
/// every outgoing gRPC request.
#[derive(Debug, Clone)]
pub struct ClientMetadataInterceptor {
    fixed: Option<Metadata>,
}

impl ClientMetadataInterceptor {
    /// Propagates whatever [`Metadata`] is active in the current
    /// [`with_metadata_scope`] task-local context.
    #[must_use]
    pub const fn from_task_local() -> Self {
        Self { fixed: None }
    }

    /// Always injects a fixed [`Metadata`] instance on outgoing RPCs.
    #[must_use]
    pub const fn with_static(metadata: Metadata) -> Self {
        Self {
            fixed: Some(metadata),
        }
    }
}

impl Interceptor for ClientMetadataInterceptor {
    fn call(&mut self, mut request: Request<()>) -> Result<Request<()>, Status> {
        let meta_opt = self.fixed.clone().or_else(current_metadata);
        if let Some(meta) = meta_opt {
            inject_metadata_if_absent(&meta, request.metadata_mut())
                .map_err(|err| chronos_error_to_status(&err))?;
        }
        Ok(request)
    }
}
