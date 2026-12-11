//! CNCF `CloudEvents` v1.0 Kafka header mapping and DLQ diagnostic headers.

use chronos_core::broker::DeadLetterRecord;
use chronos_proto::cloudevents::v1::CloudEvent;
use chronos_proto::cloudevents::{
    ATTR_CAUSATION_ID, ATTR_CORRELATION_ID, ATTR_PARTITION_KEY, ATTR_SUBJECT, ATTR_TRACEPARENT,
    attr_str,
};
use rdkafka::message::{Header, OwnedHeaders};

/// Official CNCF `CloudEvents` Kafka structured-mode content type for Protobuf.
pub const CLOUDEVENTS_PROTOBUF_CONTENT_TYPE: &str = "application/cloudevents+protobuf";

/// Builds Kafka record headers for an outgoing `CloudEvent` (structured Protobuf mode
/// plus mirrored `ce_*` and `traceparent` headers for zero-decode routing & observability).
#[must_use]
pub fn build_cloudevent_headers(event: &CloudEvent) -> Vec<(String, String)> {
    let mut headers = Vec::with_capacity(9);
    headers.push((
        "content-type".to_owned(),
        CLOUDEVENTS_PROTOBUF_CONTENT_TYPE.to_owned(),
    ));
    headers.push(("ce_specversion".to_owned(), event.spec_version.clone()));
    headers.push(("ce_id".to_owned(), event.id.clone()));
    headers.push(("ce_source".to_owned(), event.source.clone()));
    headers.push(("ce_type".to_owned(), event.r#type.clone()));

    if let Some(subject) = attr_str(event, ATTR_SUBJECT) {
        headers.push(("ce_subject".to_owned(), subject.to_owned()));
    }
    if let Some(partition_key) = attr_str(event, ATTR_PARTITION_KEY) {
        headers.push(("ce_partitionkey".to_owned(), partition_key.to_owned()));
    }
    if let Some(correlation_id) = attr_str(event, ATTR_CORRELATION_ID) {
        headers.push(("ce_correlationid".to_owned(), correlation_id.to_owned()));
    }
    if let Some(causation_id) = attr_str(event, ATTR_CAUSATION_ID) {
        headers.push(("ce_causationid".to_owned(), causation_id.to_owned()));
    }
    if let Some(traceparent) = attr_str(event, ATTR_TRACEPARENT) {
        headers.push(("traceparent".to_owned(), traceparent.to_owned()));
    }

    headers
}

/// Builds Kafka record headers for a [`DeadLetterRecord`], preserving all original
/// `CloudEvents` headers and attaching diagnostic `x-chronos-dlq-*` metadata.
#[must_use]
pub fn build_dlq_headers(record: &DeadLetterRecord) -> Vec<(String, String)> {
    let mut headers = build_cloudevent_headers(&record.event);
    headers.push((
        "x-chronos-dlq-reason".to_owned(),
        record.error_reason.clone(),
    ));
    headers.push((
        "x-chronos-dlq-original-topic".to_owned(),
        record.original_topic.clone(),
    ));
    headers.push((
        "x-chronos-dlq-original-partition".to_owned(),
        record.original_partition.to_string(),
    ));
    headers.push((
        "x-chronos-dlq-original-offset".to_owned(),
        record.original_offset.to_string(),
    ));
    headers.push((
        "x-chronos-dlq-consumer-group".to_owned(),
        record.consumer_group.clone(),
    ));
    headers.push((
        "x-chronos-dlq-attempts".to_owned(),
        record.attempts.to_string(),
    ));
    headers
}

/// Converts key-value header pairs into `rdkafka`'s [`OwnedHeaders`].
#[must_use]
pub(crate) fn to_rdkafka_headers(pairs: &[(String, String)]) -> OwnedHeaders {
    let mut owned = OwnedHeaders::new_with_capacity(pairs.len());
    for (key, value) in pairs {
        owned = owned.insert(Header {
            key: key.as_str(),
            value: Some(value.as_bytes()),
        });
    }
    owned
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use chronos_proto::cloudevents::CloudEventBuilder;
    use chronos_proto::v1::EventMetadata;

    use super::*;

    #[test]
    fn cloudevent_headers_include_content_type_context_and_tracing() {
        let meta = EventMetadata {
            correlation_id: "corr-99".to_owned(),
            causation_id: "cmd-7".to_owned(),
            traceparent: "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01".to_owned(),
            headers: HashMap::new(),
            idempotency_key: String::new(),
        };
        let ce = CloudEventBuilder::new(
            "evt-1",
            "/services/order-svc",
            "ecommerce.integration.v1.OrderCompleted",
        )
        .subject("ord-42")
        .partition_key("cust-alice")
        .metadata(&meta)
        .proto_payload(vec![1, 2, 3])
        .build();

        let headers = build_cloudevent_headers(&ce);
        let map: HashMap<&str, &str> = headers
            .iter()
            .map(|(k, v)| (k.as_str(), v.as_str()))
            .collect();

        assert_eq!(
            map.get("content-type"),
            Some(&CLOUDEVENTS_PROTOBUF_CONTENT_TYPE)
        );
        assert_eq!(map.get("ce_specversion"), Some(&"1.0"));
        assert_eq!(map.get("ce_id"), Some(&"evt-1"));
        assert_eq!(map.get("ce_source"), Some(&"/services/order-svc"));
        assert_eq!(
            map.get("ce_type"),
            Some(&"ecommerce.integration.v1.OrderCompleted")
        );
        assert_eq!(map.get("ce_subject"), Some(&"ord-42"));
        assert_eq!(map.get("ce_partitionkey"), Some(&"cust-alice"));
        assert_eq!(map.get("ce_correlationid"), Some(&"corr-99"));
        assert_eq!(map.get("ce_causationid"), Some(&"cmd-7"));
        assert_eq!(
            map.get("traceparent"),
            Some(&"00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01")
        );
    }

    #[test]
    fn dlq_headers_preserve_cloudevent_and_add_diagnostics() {
        let ce = CloudEventBuilder::new("evt-2", "/services/order-svc", "test.v1.Failed").build();
        let record = DeadLetterRecord {
            dlq_topic: "orders.events.v1.dlq".to_owned(),
            original_topic: "orders.events.v1".to_owned(),
            original_partition: 3,
            original_offset: 128,
            partition_key: Some("ord-42".to_owned()),
            consumer_group: "inventory-svc".to_owned(),
            error_reason: "out of stock".to_owned(),
            attempts: 4,
            event: ce,
        };

        let headers = build_dlq_headers(&record);
        let map: HashMap<&str, &str> = headers
            .iter()
            .map(|(k, v)| (k.as_str(), v.as_str()))
            .collect();

        assert_eq!(map.get("ce_id"), Some(&"evt-2"));
        assert_eq!(map.get("x-chronos-dlq-reason"), Some(&"out of stock"));
        assert_eq!(
            map.get("x-chronos-dlq-original-topic"),
            Some(&"orders.events.v1")
        );
        assert_eq!(map.get("x-chronos-dlq-original-partition"), Some(&"3"));
        assert_eq!(map.get("x-chronos-dlq-original-offset"), Some(&"128"));
        assert_eq!(
            map.get("x-chronos-dlq-consumer-group"),
            Some(&"inventory-svc")
        );
        assert_eq!(map.get("x-chronos-dlq-attempts"), Some(&"4"));
    }
}
