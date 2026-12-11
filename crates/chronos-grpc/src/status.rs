//! Conversions between [`chronos_core::error::ChronosError`] and [`tonic::Status`].
//!
//! Because neither `ChronosError` nor `tonic::Status` is defined in `chronos-grpc`
//! (Rust's orphan rule prevents `impl From<ChronosError> for Status` here), we provide
//! [`chronos_error_to_status`], [`IntoGrpcStatus`], and [`ResultGrpcExt::map_grpc_err`].

use chronos_core::error::ChronosError;
use tonic::Status;

/// Maps a [`ChronosError`] into an idiomatic gRPC [`Status`] code.
#[must_use]
pub fn chronos_error_to_status(err: &ChronosError) -> Status {
    match err {
        ChronosError::NotFound { .. } => Status::not_found(err.to_string()),
        ChronosError::ConcurrencyConflict { .. } => Status::aborted(err.to_string()),
        ChronosError::Domain(_) | ChronosError::CompactionBlocked { .. } => {
            Status::failed_precondition(err.to_string())
        }
        ChronosError::Proto(_) | ChronosError::Configuration(_) => {
            Status::invalid_argument(err.to_string())
        }
        ChronosError::Store(_) | ChronosError::Broker(_) => Status::unavailable(err.to_string()),
    }
}

/// Extension trait converting [`ChronosError`] directly into [`tonic::Status`].
pub trait IntoGrpcStatus {
    /// Converts `self` into a gRPC [`Status`].
    fn into_status(self) -> Status;
}

impl IntoGrpcStatus for ChronosError {
    fn into_status(self) -> Status {
        chronos_error_to_status(&self)
    }
}

/// Extension trait for `Result<T, ChronosError>` inside `tonic` service handlers.
pub trait ResultGrpcExt<T> {
    /// Maps a [`ChronosError`] into [`tonic::Status`], enabling concise `?` propagation.
    fn map_grpc_err(self) -> Result<T, Status>;
}

impl<T> ResultGrpcExt<T> for Result<T, ChronosError> {
    fn map_grpc_err(self) -> Result<T, Status> {
        self.map_err(|err| chronos_error_to_status(&err))
    }
}
