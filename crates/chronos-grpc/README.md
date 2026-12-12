# chronos-grpc

[![Crates.io](https://img.shields.io/crates/v/chronos-grpc.svg)](https://crates.io/crates/chronos-grpc)
[![Docs.rs](https://docs.rs/chronos-grpc/badge.svg)](https://docs.rs/chronos-grpc)
[![License: MIT OR Apache-2.0](https://img.shields.io/badge/license-MIT%20OR%20Apache--2.0-blue.svg)](https://github.com/stavris8894/chronos/blob/main/LICENSE-MIT)

`tonic` gRPC interoperability helpers for [Chronos](https://github.com/stavris8894/chronos) microservices.

## Features

- **Interceptors** — `ServerMetadataInterceptor` and `ClientMetadataInterceptor` propagate `correlation_id`, `causation_id`, W3C `traceparent`, `x-idempotency-key`, and custom `x-chronos-*` headers.
- **Task-local context** — `with_metadata_scope` and `current_metadata` carry Chronos `Metadata` through a request via `tokio::task_local!`, so downstream calls and persisted events inherit trace and correlation IDs.
- **Metadata helpers** — `extract_metadata`, `extract_or_new_metadata`, `inject_metadata`, `inject_metadata_if_absent`, `ChronosRequestExt`, and `HEADER_*` constants.
- **Error mapping** — `chronos_error_to_status`, `IntoGrpcStatus`, and `ResultGrpcExt::map_grpc_err` convert `ChronosError` into idiomatic `tonic::Status` codes.

## Installation

```toml
[dependencies]
chronos-core = "0.2"
chronos-grpc = "0.2"
tonic = "0.14"
```

## Learn more

- [Propagated gRPC headers](https://stavris8894.github.io/chronos/guide/configuration.html)
- [E-commerce showcase](https://github.com/stavris8894/chronos/tree/main/examples/ecommerce) with gRPC services and end-to-end trace propagation

## License

Licensed under either of [Apache License, Version 2.0](https://github.com/stavris8894/chronos/blob/main/LICENSE-APACHE) or [MIT license](https://github.com/stavris8894/chronos/blob/main/LICENSE-MIT) at your option.
