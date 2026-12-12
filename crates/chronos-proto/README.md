# chronos-proto

[![Crates.io](https://img.shields.io/crates/v/chronos-proto.svg)](https://crates.io/crates/chronos-proto)
[![Docs.rs](https://docs.rs/chronos-proto/badge.svg)](https://docs.rs/chronos-proto)
[![License: MIT OR Apache-2.0](https://img.shields.io/badge/license-MIT%20OR%20Apache--2.0-blue.svg)](https://github.com/stavris8894/chronos/blob/main/LICENSE-MIT)

Shared **Protocol Buffers** contracts for the [Chronos](https://github.com/stavris8894/chronos) Event Sourcing / CQRS / Saga framework, compiled with `prost`.

## What's inside

- **Chronos envelopes** (`chronos_proto::v1`): `EventEnvelope`, `SnapshotRecord`, `OutboxEnvelope`, `EventMetadata`, `IdempotencyRecord`.
- **CNCF CloudEvents v1.0** (`chronos_proto::cloudevents`): the official `io.cloudevents.v1.CloudEvent` Protobuf message plus helpers (`attr_str`, `attr_timestamp`, `decode_data`, `normalize_extension_key`) for W3C `traceparent`, `correlationid`, `causationid`, and `partitionkey` attributes.
- **Encoding helpers**: `encode_proto`, `decode_proto` (typed `ProtoError` on corrupt bytes), `now_timestamp`, and a re-exported `Timestamp`.

## Installation

```toml
[dependencies]
chronos-proto = "0.2"
```

Building requires `protoc` and the well-known types:

- **macOS**: `brew install protobuf`
- **Debian / Ubuntu**: `sudo apt-get install -y protobuf-compiler libprotobuf-dev`

## Related crates

Most applications depend on [`chronos-core`](https://crates.io/crates/chronos-core), which builds on these contracts. See the [project README](https://github.com/stavris8894/chronos) and [documentation site](https://stavris8894.github.io/chronos/) for the full picture.

## License

Licensed under either of [Apache License, Version 2.0](https://github.com/stavris8894/chronos/blob/main/LICENSE-APACHE) or [MIT license](https://github.com/stavris8894/chronos/blob/main/LICENSE-MIT) at your option.
