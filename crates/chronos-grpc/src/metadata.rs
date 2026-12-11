//! Bidirectional mapping between [`chronos_core::event::Metadata`] and `tonic`
//! gRPC [`MetadataMap`] headers.

use chronos_core::error::ChronosError;
use chronos_core::event::Metadata;
use tonic::Request;
use tonic::metadata::{AsciiMetadataKey, MetadataMap, MetadataValue};
use uuid::Uuid;

/// Standard gRPC header carrying Chronos `correlation_id`.
pub const HEADER_CORRELATION_ID: &str = "x-correlation-id";
/// Standard gRPC header carrying Chronos `causation_id`.
pub const HEADER_CAUSATION_ID: &str = "x-causation-id";
/// Standard W3C Trace Context header (`traceparent`).
pub const HEADER_TRACEPARENT: &str = "traceparent";
/// Standard gRPC header carrying Chronos write-side `idempotency_key`.
pub const HEADER_IDEMPOTENCY_KEY: &str = "x-idempotency-key";
/// Prefix used to propagate custom application headers (`Metadata.headers`) over gRPC.
pub const HEADER_CUSTOM_PREFIX: &str = "x-chronos-";

/// Extracts Chronos [`Metadata`] from incoming `tonic` gRPC headers without generating
/// a fallback `correlation_id`.
#[must_use]
pub fn extract_metadata(headers: &MetadataMap) -> Metadata {
    let mut meta = Metadata::default();

    if let Some(val) = get_ascii_header(headers, HEADER_CORRELATION_ID) {
        meta.correlation_id = val;
    }
    if let Some(val) = get_ascii_header(headers, HEADER_CAUSATION_ID) {
        meta.causation_id = val;
    }
    if let Some(val) = get_ascii_header(headers, HEADER_TRACEPARENT) {
        meta.traceparent = val;
    }
    if let Some(val) = get_ascii_header(headers, HEADER_IDEMPOTENCY_KEY)
        && !val.is_empty()
    {
        meta.idempotency_key = Some(val);
    }

    for key_and_val in headers.iter() {
        if let tonic::metadata::KeyAndValueRef::Ascii(key, value) = key_and_val
            && let Some(stripped) = key.as_str().strip_prefix(HEADER_CUSTOM_PREFIX)
            && let Ok(val_str) = value.to_str()
        {
            meta.headers.insert(stripped.to_owned(), val_str.to_owned());
        }
    }

    meta
}

/// Extracts Chronos [`Metadata`] from incoming `tonic` headers, automatically
/// assigning a fresh `UUIDv7` `correlation_id` if the caller did not supply one.
#[must_use]
pub fn extract_or_new_metadata(headers: &MetadataMap) -> Metadata {
    let mut meta = extract_metadata(headers);
    if meta.correlation_id.is_empty() {
        meta.correlation_id = Uuid::now_v7().to_string();
    }
    meta
}

/// Injects Chronos [`Metadata`] into outgoing `tonic` gRPC request headers.
pub fn inject_metadata(meta: &Metadata, headers: &mut MetadataMap) -> Result<(), ChronosError> {
    if !meta.correlation_id.is_empty() {
        insert_ascii_header(headers, HEADER_CORRELATION_ID, &meta.correlation_id)?;
    }
    if !meta.causation_id.is_empty() {
        insert_ascii_header(headers, HEADER_CAUSATION_ID, &meta.causation_id)?;
    }
    if !meta.traceparent.is_empty() {
        insert_ascii_header(headers, HEADER_TRACEPARENT, &meta.traceparent)?;
    }
    if let Some(ref key) = meta.idempotency_key
        && !key.is_empty()
    {
        insert_ascii_header(headers, HEADER_IDEMPOTENCY_KEY, key)?;
    }

    for (key, value) in &meta.headers {
        let header_name = format!("{HEADER_CUSTOM_PREFIX}{}", normalize_grpc_header_key(key));
        if header_name.len() > HEADER_CUSTOM_PREFIX.len() {
            insert_ascii_header(headers, &header_name, value)?;
        }
    }

    Ok(())
}

/// Injects Chronos [`Metadata`] into outgoing `tonic` gRPC request headers without
/// overwriting headers that the caller already explicitly attached to `headers`
/// (e.g., a step-specific `x-idempotency-key`).
pub fn inject_metadata_if_absent(
    meta: &Metadata,
    headers: &mut MetadataMap,
) -> Result<(), ChronosError> {
    if !meta.correlation_id.is_empty() && !headers.contains_key(HEADER_CORRELATION_ID) {
        insert_ascii_header(headers, HEADER_CORRELATION_ID, &meta.correlation_id)?;
    }
    if !meta.causation_id.is_empty() && !headers.contains_key(HEADER_CAUSATION_ID) {
        insert_ascii_header(headers, HEADER_CAUSATION_ID, &meta.causation_id)?;
    }
    if !meta.traceparent.is_empty() && !headers.contains_key(HEADER_TRACEPARENT) {
        insert_ascii_header(headers, HEADER_TRACEPARENT, &meta.traceparent)?;
    }
    if let Some(ref key) = meta.idempotency_key
        && !key.is_empty()
        && !headers.contains_key(HEADER_IDEMPOTENCY_KEY)
    {
        insert_ascii_header(headers, HEADER_IDEMPOTENCY_KEY, key)?;
    }

    for (key, value) in &meta.headers {
        let header_name = format!("{HEADER_CUSTOM_PREFIX}{}", normalize_grpc_header_key(key));
        if header_name.len() > HEADER_CUSTOM_PREFIX.len() && !headers.contains_key(&header_name) {
            insert_ascii_header(headers, &header_name, value)?;
        }
    }

    Ok(())
}

/// Extension trait adding ergonomic Chronos [`Metadata`] accessors to `tonic::Request<T>`.
pub trait ChronosRequestExt: Sized {
    /// Extracts Chronos [`Metadata`] from the request (preferring the value stored
    /// by [`crate::ServerMetadataInterceptor`] in `extensions()`, falling back to headers).
    fn chronos_metadata(&self) -> Metadata;

    /// Injects Chronos [`Metadata`] into an outgoing gRPC client request (builder style).
    fn with_chronos_metadata(self, meta: &Metadata) -> Result<Self, ChronosError>;
}

impl<T> ChronosRequestExt for Request<T> {
    fn chronos_metadata(&self) -> Metadata {
        if let Some(meta) = self.extensions().get::<Metadata>() {
            return meta.clone();
        }
        extract_metadata(self.metadata())
    }

    fn with_chronos_metadata(mut self, meta: &Metadata) -> Result<Self, ChronosError> {
        inject_metadata(meta, self.metadata_mut())?;
        Ok(self)
    }
}

fn get_ascii_header(headers: &MetadataMap, name: &str) -> Option<String> {
    headers
        .get(name)
        .and_then(|val| val.to_str().ok())
        .map(str::to_owned)
}

fn insert_ascii_header(
    headers: &mut MetadataMap,
    name: &str,
    value: &str,
) -> Result<(), ChronosError> {
    let key: AsciiMetadataKey = name
        .parse()
        .map_err(|err| ChronosError::Domain(format!("invalid gRPC header name `{name}`: {err}")))?;
    let val: MetadataValue<tonic::metadata::Ascii> = value.parse().map_err(|err| {
        ChronosError::Domain(format!(
            "invalid ASCII gRPC header value for `{name}`: {err}"
        ))
    })?;
    headers.insert(key, val);
    Ok(())
}

fn normalize_grpc_header_key(key: &str) -> String {
    key.chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || c == '-' || c == '_' {
                c.to_ascii_lowercase()
            } else {
                '-'
            }
        })
        .collect()
}
