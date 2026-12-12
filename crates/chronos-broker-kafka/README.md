# chronos-broker-kafka

[![Crates.io](https://img.shields.io/crates/v/chronos-broker-kafka.svg)](https://crates.io/crates/chronos-broker-kafka)
[![Docs.rs](https://docs.rs/chronos-broker-kafka/badge.svg)](https://docs.rs/chronos-broker-kafka)
[![License: MIT OR Apache-2.0](https://img.shields.io/badge/license-MIT%20OR%20Apache--2.0-blue.svg)](https://github.com/stavris8894/chronos/blob/main/LICENSE-MIT)

Kafka / Redpanda transport for [Chronos](https://github.com/stavris8894/chronos) integration events, built on `rdkafka` and **CNCF CloudEvents v1.0**.

## Features

- **`KafkaPublisher`** — implements `chronos_core::broker::BrokerPublisher` (used by `OutboxRelay`) with an idempotent producer (`enable.idempotence = true`, `acks = all`). Messages are CloudEvents v1.0 in Protobuf structured mode with mirrored `ce_*` and `traceparent` headers. Partition keys follow the event's `OrderingKey` (`NULL` key for unordered round-robin).
- **`KafkaConsumerWorker`** — consumer-group worker with manual offset commits, CloudEvents decoding, `InboxStore` deduplication, exponential backoff retries, poison-pill protection, Dead Letter Queue routing, configurable `StartOffset`, and in-process worker pools (`workers(N)`).
- **Header helpers** — `build_cloudevent_headers`, `build_dlq_headers`, `CLOUDEVENTS_PROTOBUF_CONTENT_TYPE`.

## Installation

```toml
[dependencies]
chronos-core = "0.2"
chronos-broker-kafka = "0.2"
```

`rdkafka` builds `librdkafka` from source, so a C/C++ toolchain and `cmake` are required.

## Learn more

- [Configuration reference](https://stavris8894.github.io/chronos/guide/configuration.html) (`KafkaPublisherConfig`, `KafkaConsumerConfig`, `StartOffset`)
- [E-commerce showcase](https://github.com/stavris8894/chronos/tree/main/examples/ecommerce) with Redpanda, outbox relay, inbox dedup, and DLQ
- [Flow Inspector](https://stavris8894.github.io/chronos/guide/flow-inspector.html) for browsing topics, consumer lag, and replaying DLQ messages

## License

Licensed under either of [Apache License, Version 2.0](https://github.com/stavris8894/chronos/blob/main/LICENSE-APACHE) or [MIT license](https://github.com/stavris8894/chronos/blob/main/LICENSE-MIT) at your option.
