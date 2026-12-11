//! Safe conversions between PostgreSQL SQL types (`i64`, `TIMESTAMPTZ`, `BYTEA`)
//! and Chronos / Protobuf domain types (`u64`, `prost_types::Timestamp`, `EventMetadata`).

use chrono::{DateTime, Utc};
use chronos_core::error::ChronosError;
use chronos_proto::v1::EventMetadata;
use chronos_proto::{decode_proto, encode_proto};

/// Converts a `u64` into a PostgreSQL `BIGINT` (`i64`), returning an explicit
/// [`ChronosError::Store`] if the value exceeds `i64::MAX`.
pub(crate) fn to_pg_i64(value: u64, field: &str) -> Result<i64, ChronosError> {
    i64::try_from(value).map_err(|_| {
        ChronosError::Store(format!("{field} ({value}) exceeds PostgreSQL BIGINT range"))
    })
}

/// Converts a PostgreSQL `BIGINT` (`i64`) into a `u64`, rejecting negative values.
pub(crate) fn from_pg_i64(value: i64, field: &str) -> Result<u64, ChronosError> {
    u64::try_from(value)
        .map_err(|_| ChronosError::Store(format!("{field} ({value}) must be non-negative")))
}

/// Converts a `u32` into a PostgreSQL `INTEGER` (`i32`).
pub(crate) fn to_pg_i32(value: u32, field: &str) -> Result<i32, ChronosError> {
    i32::try_from(value).map_err(|_| {
        ChronosError::Store(format!(
            "{field} ({value}) exceeds PostgreSQL INTEGER range"
        ))
    })
}

/// Converts a PostgreSQL `INTEGER` (`i32`) into a `u32`.
pub(crate) fn from_pg_i32(value: i32, field: &str) -> Result<u32, ChronosError> {
    u32::try_from(value)
        .map_err(|_| ChronosError::Store(format!("{field} ({value}) must be non-negative")))
}

/// Clamps a Rust `usize` query limit safely into PostgreSQL `BIGINT` (`i64`).
pub(crate) fn limit_to_pg_i64(limit: usize) -> i64 {
    i64::try_from(limit).unwrap_or(i64::MAX)
}

/// Converts a `chrono::DateTime<Utc>` into a Protobuf `Timestamp`.
pub(crate) fn datetime_to_proto(dt: DateTime<Utc>) -> prost_types::Timestamp {
    prost_types::Timestamp {
        seconds: dt.timestamp(),
        nanos: i32::try_from(dt.timestamp_subsec_nanos()).unwrap_or(0),
    }
}

/// Converts an optional Protobuf `Timestamp` into a `chrono::DateTime<Utc>`,
/// falling back to `Utc::now()` when missing or out of range.
pub(crate) fn proto_to_datetime(ts: Option<prost_types::Timestamp>) -> DateTime<Utc> {
    ts.and_then(|t| {
        let nanos = u32::try_from(t.nanos).ok()?;
        DateTime::from_timestamp(t.seconds, nanos)
    })
    .unwrap_or_else(Utc::now)
}

/// Serializes [`EventMetadata`] into Protobuf bytes for `BYTEA` storage.
pub(crate) fn encode_metadata(meta: &EventMetadata) -> Vec<u8> {
    encode_proto(meta).to_vec()
}

/// Deserializes optional `BYTEA` metadata back into [`EventMetadata`].
pub(crate) fn decode_metadata(bytes: Option<&[u8]>) -> Result<Option<EventMetadata>, ChronosError> {
    match bytes {
        Some(raw) if !raw.is_empty() => Ok(Some(decode_proto(raw)?)),
        _ => Ok(None),
    }
}

/// Returns a closure mapping `sqlx::Error` into [`ChronosError::Store`] with context.
pub(crate) fn map_sqlx_err(context: &str) -> impl FnOnce(sqlx::Error) -> ChronosError + '_ {
    move |err| ChronosError::Store(format!("{context}: {err}"))
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use super::*;

    #[test]
    fn i64_and_i32_conversions_roundtrip_and_reject_out_of_range() {
        assert_eq!(to_pg_i64(42, "version").expect("valid u64"), 42);
        assert!(to_pg_i64(u64::MAX, "version").is_err());

        assert_eq!(from_pg_i64(42, "version").expect("valid i64"), 42);
        assert!(from_pg_i64(-1, "version").is_err());

        assert_eq!(to_pg_i32(7, "schema").expect("valid u32"), 7);
        assert!(to_pg_i32(u32::MAX, "schema").is_err());

        assert_eq!(from_pg_i32(7, "schema").expect("valid i32"), 7);
        assert!(from_pg_i32(-5, "schema").is_err());
    }

    #[test]
    fn timestamp_roundtrip_preserves_seconds_and_nanos() {
        let dt = DateTime::from_timestamp(1_735_689_600, 123_456_789).expect("valid timestamp");
        let proto = datetime_to_proto(dt);
        assert_eq!(proto.seconds, 1_735_689_600);
        assert_eq!(proto.nanos, 123_456_789);

        let back = proto_to_datetime(Some(proto));
        assert_eq!(back, dt);
    }

    #[test]
    fn metadata_protobuf_roundtrip() {
        let mut headers = HashMap::new();
        headers.insert("tenant_id".to_owned(), "acme".to_owned());

        let meta = EventMetadata {
            correlation_id: "corr-1".to_owned(),
            causation_id: "cause-1".to_owned(),
            traceparent: "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01".to_owned(),
            headers,
            idempotency_key: "idem-1".to_owned(),
        };

        let encoded = encode_metadata(&meta);
        let decoded = decode_metadata(Some(&encoded))
            .expect("decode succeeds")
            .expect("some metadata");
        assert_eq!(decoded, meta);

        assert!(
            decode_metadata(None)
                .expect("none metadata succeeds")
                .is_none()
        );
        assert!(
            decode_metadata(Some(&[]))
                .expect("empty metadata succeeds")
                .is_none()
        );
    }
}
