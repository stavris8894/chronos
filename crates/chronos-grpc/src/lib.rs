//! `tonic` gRPC interoperability helpers for **Chronos** microservices:
//! - Server & client interceptors propagating `correlation_id`, `causation_id`,
//!   W3C `traceparent`, and custom `x-chronos-*` headers
//! - Task-local [`with_metadata_scope`] for transparent downstream trace propagation
//! - Idiomatic [`chronos_core::error::ChronosError`] -> [`tonic::Status`] error conversions

pub mod interceptor;
pub mod metadata;
pub mod status;

pub use interceptor::{
    ClientMetadataInterceptor, ServerMetadataInterceptor, current_metadata, with_metadata_scope,
};
pub use metadata::{
    ChronosRequestExt, HEADER_CAUSATION_ID, HEADER_CORRELATION_ID, HEADER_CUSTOM_PREFIX,
    HEADER_IDEMPOTENCY_KEY, HEADER_TRACEPARENT, extract_metadata, extract_or_new_metadata,
    inject_metadata, inject_metadata_if_absent,
};
pub use status::{IntoGrpcStatus, ResultGrpcExt, chronos_error_to_status};

/// Convenient re-exports for Chronos gRPC services and clients.
pub mod prelude {
    pub use crate::interceptor::{
        ClientMetadataInterceptor, ServerMetadataInterceptor, current_metadata, with_metadata_scope,
    };
    pub use crate::metadata::{
        ChronosRequestExt, HEADER_CAUSATION_ID, HEADER_CORRELATION_ID, HEADER_CUSTOM_PREFIX,
        HEADER_IDEMPOTENCY_KEY, HEADER_TRACEPARENT, extract_metadata, extract_or_new_metadata,
        inject_metadata, inject_metadata_if_absent,
    };
    pub use crate::status::{IntoGrpcStatus, ResultGrpcExt, chronos_error_to_status};
}
