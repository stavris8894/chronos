//! Kafka / Redpanda transport for **Chronos** external integration events.
//!
//! - [`KafkaPublisher`]: Implements [`chronos_core::broker::BrokerPublisher`] using
//!   `rdkafka`'s `FutureProducer`, serializing outgoing messages in CNCF
//!   `CloudEvents` v1.0 Protobuf structured mode with mirrored `ce_*` and
//!   `traceparent` Kafka headers.
//! - [`KafkaConsumerWorker`]: Wraps `rdkafka`'s `StreamConsumer` with manual offset
//!   commits (`enable.auto.commit = false`), decoding incoming `CloudEvents`,
//!   deduplicating through [`chronos_core::broker::InboxStore`], retrying transient
//!   errors with exponential backoff, and routing poison-pill / failed messages to
//!   Dead Letter Queue (DLQ) topics.

pub mod consumer;
pub mod headers;
pub mod publisher;

pub use consumer::{KafkaConsumerConfig, KafkaConsumerWorker, StartOffset};
pub use headers::{CLOUDEVENTS_PROTOBUF_CONTENT_TYPE, build_cloudevent_headers, build_dlq_headers};
pub use publisher::{KafkaPublisher, KafkaPublisherConfig};

/// Convenient re-exports for the Kafka / Redpanda broker adapter.
pub mod prelude {
    pub use crate::consumer::{KafkaConsumerConfig, KafkaConsumerWorker, StartOffset};
    pub use crate::headers::{
        CLOUDEVENTS_PROTOBUF_CONTENT_TYPE, build_cloudevent_headers, build_dlq_headers,
    };
    pub use crate::publisher::{KafkaPublisher, KafkaPublisherConfig};
}
