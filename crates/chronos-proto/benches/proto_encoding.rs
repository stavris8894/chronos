//! Criterion benchmarks for Protobuf `EventEnvelope` and CNCF `CloudEvents` v1.0
//! wire encoding and decoding.

#![allow(missing_docs)]

use std::collections::HashMap;
use std::hint::black_box;

use chronos_proto::cloudevents::v1::CloudEvent;
use chronos_proto::cloudevents::{CloudEventBuilder, decode_data};
use chronos_proto::v1::{EventEnvelope, EventMetadata};
use chronos_proto::{decode_proto, encode_proto, now_timestamp};
use criterion::{Criterion, criterion_group, criterion_main};

#[derive(Clone, PartialEq, prost::Message)]
struct BenchPayload {
    #[prost(string, tag = "1")]
    order_id: String,
    #[prost(string, tag = "2")]
    customer_id: String,
    #[prost(uint64, tag = "3")]
    total_cents: u64,
    #[prost(uint32, tag = "4")]
    item_count: u32,
}

fn sample_metadata() -> EventMetadata {
    let mut headers = HashMap::new();
    headers.insert("tenant_id".to_owned(), "acme-corp".to_owned());
    EventMetadata {
        correlation_id: "0194f3a1-8c2d-7b3e-9a4b-1234567890ab".to_owned(),
        causation_id: "0194f3a1-8c2d-7b3e-9a4b-abcdef123456".to_owned(),
        traceparent: "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01".to_owned(),
        headers,
        idempotency_key: "req-0194f3a1".to_owned(),
    }
}

fn bench_proto_envelopes(c: &mut Criterion) {
    let payload = BenchPayload {
        order_id: "ord-0194f3a1".to_owned(),
        customer_id: "cust-42".to_owned(),
        total_cents: 12_500,
        item_count: 4,
    };
    let payload_bytes = encode_proto(&payload).to_vec();
    let meta = sample_metadata();

    let envelope = EventEnvelope {
        event_id: "0194f3a1-8c2d-7b3e-9a4b-111111111111".to_owned(),
        aggregate_type: "order".to_owned(),
        aggregate_id: "ord-0194f3a1".to_owned(),
        aggregate_version: 42,
        global_sequence: 100_042,
        event_type: "ecommerce.order.v1.OrderCompleted".to_owned(),
        schema_version: 1,
        payload: payload_bytes.clone(),
        is_compacted: false,
        occurred_at: Some(now_timestamp()),
        metadata: Some(meta.clone()),
    };
    let encoded_envelope = encode_proto(&envelope);

    let cloud_event = CloudEventBuilder::new(
        "0194f3a1-8c2d-7b3e-9a4b-222222222222",
        "/services/order-svc",
        "ecommerce.integration.v1.OrderCompleted",
    )
    .subject("ord-0194f3a1")
    .time(now_timestamp())
    .metadata(&meta)
    .proto_payload(payload_bytes.clone())
    .build();
    let encoded_ce = encode_proto(&cloud_event);

    let mut group = c.benchmark_group("chronos_proto");

    group.bench_function("event_envelope_encode", |b| {
        b.iter(|| encode_proto(black_box(&envelope)));
    });

    group.bench_function("event_envelope_decode", |b| {
        b.iter(|| {
            decode_proto::<EventEnvelope>(black_box(&encoded_envelope)).expect("decode envelope")
        });
    });

    group.bench_function("cloudevent_build_and_encode", |b| {
        b.iter(|| {
            let ce = CloudEventBuilder::new(
                "0194f3a1-8c2d-7b3e-9a4b-222222222222",
                "/services/order-svc",
                "ecommerce.integration.v1.OrderCompleted",
            )
            .subject("ord-0194f3a1")
            .time(now_timestamp())
            .metadata(&meta)
            .proto_payload(payload_bytes.clone())
            .build();
            encode_proto(black_box(&ce))
        });
    });

    group.bench_function("cloudevent_decode_with_payload", |b| {
        b.iter(|| {
            let ce: CloudEvent = decode_proto(black_box(&encoded_ce)).expect("decode cloudevent");
            decode_data::<BenchPayload>(&ce).expect("decode payload")
        });
    });

    group.finish();
}

criterion_group!(benches, bench_proto_envelopes);
criterion_main!(benches);
