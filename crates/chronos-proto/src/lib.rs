//! Shared Protobuf wire types and encoding helpers for Chronos.
//!
//! All internal domain events, aggregate snapshots, and external integration
//! outbox messages are serialized with Protocol Buffers (`prost`), keeping one
//! consistent schema toolchain across gRPC, Kafka, and the Event Store.
//!
//! External integration events are wrapped in the official CNCF **`CloudEvents` v1.0**
//! Protobuf format (`io.cloudevents.v1.CloudEvent`).

use std::collections::HashMap;

use bytes::Bytes;
use prost::Message;
pub use prost_types::Timestamp;
use thiserror::Error;

/// Internal module tree mirroring the Protobuf package hierarchy so cross-package
/// `prost` imports (`chronos.v1` -> `io.cloudevents.v1`) resolve cleanly.
mod generated {
    #![allow(missing_docs, clippy::all, clippy::pedantic)]

    pub mod io {
        pub mod cloudevents {
            pub mod v1 {
                include!(concat!(env!("OUT_DIR"), "/io.cloudevents.v1.rs"));
            }
        }
    }

    pub mod chronos {
        pub mod v1 {
            include!(concat!(env!("OUT_DIR"), "/chronos.v1.rs"));
        }
    }
}

/// Generated `chronos.v1` Protobuf messages.
pub use generated::chronos::v1;

/// Generated CNCF `io.cloudevents.v1` Protobuf messages and ergonomic helpers.
pub mod cloudevents {
    use std::collections::HashMap;

    use prost::Message;

    use crate::v1::EventMetadata;
    use crate::{ProtoError, decode_proto};

    /// Generated `io.cloudevents.v1` Protobuf types.
    pub use crate::generated::io::cloudevents::v1;

    use self::v1::CloudEvent;
    use self::v1::cloud_event::{
        self, CloudEventAttributeValue, cloud_event_attribute_value::Attr,
    };

    /// `CloudEvents` specification version emitted by Chronos.
    pub const SPEC_VERSION: &str = "1.0";
    /// Standard `CloudEvents` `datacontenttype` for Protobuf payloads.
    pub const PROTOBUF_CONTENT_TYPE: &str = "application/protobuf";

    /// Standard `CloudEvents` optional context attribute names.
    pub const ATTR_DATACONTENTTYPE: &str = "datacontenttype";
    /// Standard `CloudEvents` schema URI attribute name.
    pub const ATTR_DATASCHEMA: &str = "dataschema";
    /// Standard `CloudEvents` subject attribute name.
    pub const ATTR_SUBJECT: &str = "subject";
    /// Standard `CloudEvents` timestamp attribute name.
    pub const ATTR_TIME: &str = "time";

    /// Extension attribute carrying Chronos `correlation_id`.
    pub const ATTR_CORRELATION_ID: &str = "correlationid";
    /// Extension attribute carrying Chronos `causation_id`.
    pub const ATTR_CAUSATION_ID: &str = "causationid";
    /// Official `CloudEvents` Distributed Tracing extension attribute (`traceparent`).
    pub const ATTR_TRACEPARENT: &str = "traceparent";
    /// Official `CloudEvents` Partitioning extension attribute (`partitionkey`).
    pub const ATTR_PARTITION_KEY: &str = "partitionkey";
    /// Extension attribute carrying Chronos write-side `idempotency_key`.
    pub const ATTR_IDEMPOTENCY_KEY: &str = "idempotencykey";

    /// Ergonomic builder for constructing CNCF `CloudEvents` v1.0 Protobuf envelopes.
    #[derive(Debug, Clone)]
    pub struct CloudEventBuilder {
        id: String,
        source: String,
        event_type: String,
        attributes: HashMap<String, CloudEventAttributeValue>,
        data: Option<cloud_event::Data>,
    }

    impl CloudEventBuilder {
        /// Starts building a `CloudEvent` v1.0 with its required context attributes.
        #[must_use]
        pub fn new(
            id: impl Into<String>,
            source: impl Into<String>,
            event_type: impl Into<String>,
        ) -> Self {
            Self {
                id: id.into(),
                source: source.into(),
                event_type: event_type.into(),
                attributes: HashMap::new(),
                data: None,
            }
        }

        /// Sets the optional `CloudEvents` `subject` attribute (e.g., `aggregate_id`).
        #[must_use]
        pub fn subject(mut self, subject: impl Into<String>) -> Self {
            let value = subject.into();
            if !value.is_empty() {
                self.insert_string(ATTR_SUBJECT, value);
            }
            self
        }

        /// Sets the optional CNCF `CloudEvents` Partitioning extension attribute
        /// (`partitionkey`) specifying the message's ordering key.
        ///
        /// Omitted when empty (signaling unordered / load-balanced delivery).
        #[must_use]
        pub fn partition_key(mut self, key: impl Into<String>) -> Self {
            let value = key.into();
            if !value.is_empty() {
                self.insert_string(ATTR_PARTITION_KEY, value);
            }
            self
        }

        /// Sets the optional `CloudEvents` `time` attribute.
        #[must_use]
        pub fn time(mut self, timestamp: prost_types::Timestamp) -> Self {
            self.attributes.insert(
                ATTR_TIME.to_owned(),
                CloudEventAttributeValue {
                    attr: Some(Attr::CeTimestamp(timestamp)),
                },
            );
            self
        }

        /// Sets the optional `CloudEvents` `dataschema` URI attribute.
        #[must_use]
        pub fn data_schema(mut self, uri: impl Into<String>) -> Self {
            let value = uri.into();
            if !value.is_empty() {
                self.attributes.insert(
                    ATTR_DATASCHEMA.to_owned(),
                    CloudEventAttributeValue {
                        attr: Some(Attr::CeUri(value)),
                    },
                );
            }
            self
        }

        /// Copies Chronos [`EventMetadata`] (`correlation_id`, `causation_id`,
        /// `traceparent`, and custom headers) into `CloudEvents` extension attributes.
        ///
        /// Custom header keys are normalized to lowercase alphanumeric characters per
        /// the `CloudEvents` v1.0 attribute naming specification.
        #[must_use]
        pub fn metadata(mut self, meta: &EventMetadata) -> Self {
            if !meta.correlation_id.is_empty() {
                self.insert_string(ATTR_CORRELATION_ID, meta.correlation_id.clone());
            }
            if !meta.causation_id.is_empty() {
                self.insert_string(ATTR_CAUSATION_ID, meta.causation_id.clone());
            }
            if !meta.traceparent.is_empty() {
                self.insert_string(ATTR_TRACEPARENT, meta.traceparent.clone());
            }
            if !meta.idempotency_key.is_empty() {
                self.insert_string(ATTR_IDEMPOTENCY_KEY, meta.idempotency_key.clone());
            }
            for (key, value) in &meta.headers {
                let normalized = normalize_extension_key(key);
                if !normalized.is_empty() && !self.attributes.contains_key(&normalized) {
                    self.insert_string(&normalized, value.clone());
                }
            }
            self
        }

        /// Attaches raw Protobuf-encoded payload bytes wrapped in `google.protobuf.Any`
        /// (`proto_data`) and sets `datacontenttype = "application/protobuf"`.
        #[must_use]
        pub fn proto_payload(mut self, payload: Vec<u8>) -> Self {
            self.insert_string(ATTR_DATACONTENTTYPE, PROTOBUF_CONTENT_TYPE.to_owned());
            let type_url = format!("type.googleapis.com/{}", self.event_type);
            self.data = Some(cloud_event::Data::ProtoData(prost_types::Any {
                type_url,
                value: payload,
            }));
            self
        }

        /// Finalizes and returns the [`CloudEvent`].
        #[must_use]
        pub fn build(self) -> CloudEvent {
            CloudEvent {
                id: self.id,
                source: self.source,
                spec_version: SPEC_VERSION.to_owned(),
                r#type: self.event_type,
                attributes: self.attributes,
                data: self.data,
            }
        }

        fn insert_string(&mut self, name: &str, value: String) {
            self.attributes.insert(
                name.to_owned(),
                CloudEventAttributeValue {
                    attr: Some(Attr::CeString(value)),
                },
            );
        }
    }

    /// Reads a string, URI, or URI-reference attribute from a [`CloudEvent`].
    #[must_use]
    pub fn attr_str<'a>(event: &'a CloudEvent, name: &str) -> Option<&'a str> {
        match event.attributes.get(name)?.attr.as_ref()? {
            Attr::CeString(s) | Attr::CeUri(s) | Attr::CeUriRef(s) => Some(s.as_str()),
            _ => None,
        }
    }

    /// Reads a timestamp attribute (such as `"time"`) from a [`CloudEvent`].
    #[must_use]
    pub fn attr_timestamp(event: &CloudEvent, name: &str) -> Option<prost_types::Timestamp> {
        match event.attributes.get(name)?.attr.as_ref()? {
            Attr::CeTimestamp(ts) => Some(*ts),
            _ => None,
        }
    }

    /// Decodes a strongly-typed Protobuf message from a [`CloudEvent`]'s `proto_data`
    /// (`google.protobuf.Any`) or `binary_data` field.
    pub fn decode_data<M: Message + Default>(event: &CloudEvent) -> Result<M, ProtoError> {
        match event.data.as_ref() {
            Some(cloud_event::Data::ProtoData(any)) => decode_proto(&any.value),
            Some(cloud_event::Data::BinaryData(bytes)) => decode_proto(bytes),
            Some(cloud_event::Data::TextData(_)) | None => Err(ProtoError::InvalidCloudEventData {
                event_id: event.id.clone(),
                expected_type: std::any::type_name::<M>(),
            }),
        }
    }

    /// Normalizes a header key into a `CloudEvents` v1.0-compliant attribute name
    /// (lowercase ASCII letters and digits only).
    #[must_use]
    pub fn normalize_extension_key(key: &str) -> String {
        key.chars()
            .filter(char::is_ascii_alphanumeric)
            .map(|c| c.to_ascii_lowercase())
            .collect()
    }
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

    /// `CloudEvent` did not contain binary or Protobuf `Any` payload data.
    #[error("cloudevent `{event_id}` does not contain protobuf/binary data for `{expected_type}`")]
    InvalidCloudEventData {
        /// `CloudEvent` `id`.
        event_id: String,
        /// Expected Rust Protobuf type name.
        expected_type: &'static str,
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

/// Convenience helper for building a map of string headers.
#[must_use]
pub fn empty_headers() -> HashMap<String, String> {
    HashMap::new()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cloudevents::{
        ATTR_CAUSATION_ID, ATTR_CORRELATION_ID, ATTR_DATACONTENTTYPE, ATTR_DATASCHEMA,
        ATTR_SUBJECT, ATTR_TIME, ATTR_TRACEPARENT, CloudEventBuilder, PROTOBUF_CONTENT_TYPE,
        SPEC_VERSION, attr_str, attr_timestamp, decode_data,
    };
    use crate::v1::EventMetadata;

    #[derive(Clone, PartialEq, prost::Message)]
    struct SampleIntegrationEvent {
        #[prost(string, tag = "1")]
        order_id: String,
        #[prost(uint64, tag = "2")]
        total_cents: u64,
    }

    #[test]
    fn cloud_event_builder_and_protobuf_roundtrip() {
        let mut headers = HashMap::new();
        headers.insert("tenant_id".to_owned(), "acme".to_owned());

        let meta = EventMetadata {
            correlation_id: "corr-42".to_owned(),
            causation_id: "cmd-7".to_owned(),
            traceparent: "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01".to_owned(),
            headers,
            idempotency_key: "idem-42".to_owned(),
        };

        let payload = SampleIntegrationEvent {
            order_id: "ord-123".to_owned(),
            total_cents: 4500,
        };
        let ts = now_timestamp();

        let ce = CloudEventBuilder::new(
            "evt-1",
            "/services/order-svc",
            "ecommerce.integration.v1.OrderCompleted",
        )
        .subject("ord-123")
        .time(ts)
        .data_schema("https://schemas.chronos.dev/ecommerce/order-completed/v1")
        .metadata(&meta)
        .proto_payload(encode_proto(&payload).to_vec())
        .build();

        // Round-trip the entire CloudEvent through Protobuf wire bytes.
        let wire = encode_proto(&ce);
        let decoded_ce: cloudevents::v1::CloudEvent =
            decode_proto(&wire).expect("decode CloudEvent");

        assert_eq!(decoded_ce.id, "evt-1");
        assert_eq!(decoded_ce.source, "/services/order-svc");
        assert_eq!(decoded_ce.spec_version, SPEC_VERSION);
        assert_eq!(decoded_ce.r#type, "ecommerce.integration.v1.OrderCompleted");
        assert_eq!(
            attr_str(&decoded_ce, ATTR_DATACONTENTTYPE),
            Some(PROTOBUF_CONTENT_TYPE)
        );
        assert_eq!(attr_str(&decoded_ce, ATTR_SUBJECT), Some("ord-123"));
        assert_eq!(
            attr_str(&decoded_ce, ATTR_DATASCHEMA),
            Some("https://schemas.chronos.dev/ecommerce/order-completed/v1")
        );
        assert_eq!(attr_str(&decoded_ce, ATTR_CORRELATION_ID), Some("corr-42"));
        assert_eq!(attr_str(&decoded_ce, ATTR_CAUSATION_ID), Some("cmd-7"));
        assert_eq!(
            attr_str(&decoded_ce, ATTR_TRACEPARENT),
            Some("00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01")
        );
        assert_eq!(attr_str(&decoded_ce, "tenantid"), Some("acme"));
        assert_eq!(attr_timestamp(&decoded_ce, ATTR_TIME), Some(ts));

        let decoded_payload: SampleIntegrationEvent =
            decode_data(&decoded_ce).expect("decode CloudEvent proto_data");
        assert_eq!(decoded_payload, payload);
    }

    #[test]
    fn decode_data_supports_binary_and_rejects_text_or_missing() {
        let payload = SampleIntegrationEvent {
            order_id: "ord-bin".to_owned(),
            total_cents: 999,
        };
        let mut ce = CloudEventBuilder::new("evt-bin", "/svc", "test.v1.Evt").build();
        ce.data = Some(cloudevents::v1::cloud_event::Data::BinaryData(
            encode_proto(&payload).to_vec(),
        ));
        let decoded: SampleIntegrationEvent =
            decode_data(&ce).expect("binary_data decodes cleanly");
        assert_eq!(decoded, payload);

        ce.data = Some(cloudevents::v1::cloud_event::Data::TextData(
            "{\"hello\":1}".to_owned(),
        ));
        assert!(matches!(
            decode_data::<SampleIntegrationEvent>(&ce),
            Err(ProtoError::InvalidCloudEventData { .. })
        ));

        ce.data = None;
        assert!(matches!(
            decode_data::<SampleIntegrationEvent>(&ce),
            Err(ProtoError::InvalidCloudEventData { .. })
        ));
    }

    #[test]
    fn decode_proto_returns_typed_error_on_corrupt_bytes() {
        let bad_bytes = [
            0xFF_u8, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF,
        ];
        let err = decode_proto::<SampleIntegrationEvent>(&bad_bytes)
            .expect_err("corrupt wire bytes must fail decoding");
        assert!(matches!(err, ProtoError::Decode { .. }));
    }

    #[test]
    fn normalize_extension_key_strips_non_alphanumeric_and_lowercases() {
        use crate::cloudevents::normalize_extension_key;

        assert_eq!(normalize_extension_key("Tenant_ID"), "tenantid");
        assert_eq!(normalize_extension_key("X-Request-Id-2"), "xrequestid2");
        assert_eq!(normalize_extension_key("___---"), "");
    }
}
