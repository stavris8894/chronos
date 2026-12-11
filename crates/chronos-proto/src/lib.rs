//! Shared Protobuf wire types and encoding helpers for Chronos.
//!
//! All internal domain events, aggregate snapshots, and external integration
//! outbox messages are serialized with Protocol Buffers (`prost`), keeping one
//! consistent schema toolchain across gRPC, Kafka, and the Event Store.

use bytes::Bytes;
use prost::Message;
use thiserror::Error;

/// Generated `chronos.v1` Protobuf messages.
pub mod v1 {
    #![allow(missing_docs, clippy::all, clippy::pedantic)]
    include!(concat!(env!("OUT_DIR"), "/chronos.v1.rs"));
}

/// Errors produced while encoding or decoding Protobuf payloads.
#[derive(Debug, Error)]
pub enum ProtoError {
    /// Failed to decode bytes into the target Protobuf message type.
    #[error("failed to decode protobuf message `{type_name}`: {source}")]
    Decode {
        /// The expected Protobuf message type name.
        type_name: &'static str,
        /// Underlying `prost` decode error.
        #[source]
        source: prost::DecodeError,
    },
}

/// Encodes any `prost::Message` into immutable [`Bytes`].
#[must_use]
pub fn encode_proto<M: Message>(msg: &M) -> Bytes {
    let mut buf = Vec::with_capacity(msg.encoded_len());
    // Encoding into a `Vec<u8>` is infallible in `prost` because `Vec` grows as needed.
    msg.encode(&mut buf)
        .expect("encoding protobuf into Vec<u8> cannot fail");
    Bytes::from(buf)
}

/// Decodes raw bytes into a strongly-typed `prost::Message`.
pub fn decode_proto<M: Message + Default>(bytes: &[u8]) -> Result<M, ProtoError> {
    M::decode(bytes).map_err(|source| ProtoError::Decode {
        type_name: std::any::type_name::<M>(),
        source,
    })
}

/// Helper to build a `prost_types::Timestamp` from the current UTC wall-clock time.
#[must_use]
pub fn now_timestamp() -> prost_types::Timestamp {
    let duration = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default();
    prost_types::Timestamp {
        seconds: i64::try_from(duration.as_secs()).unwrap_or(i64::MAX),
        nanos: i32::try_from(duration.subsec_nanos()).unwrap_or(0),
    }
}
