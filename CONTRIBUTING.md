# Contributing to Chronos

Thank you for your interest in contributing to **Chronos**!

## Development Prerequisites

- **Rust**: `1.100+` (Edition 2024)
- **Protobuf Compiler**: `protoc` + well-known types (`brew install protobuf` on macOS; `sudo apt-get install protobuf-compiler libprotobuf-dev` on Ubuntu/Debian)
- **C/C++ toolchain & `cmake`**: required by `rdkafka`
- **Docker & Docker Compose**: required for running live PostgreSQL & Redpanda integration tests

## Pull Request Workflow

Direct pushes and direct merges to `main` are disabled. All changes must go through a Pull Request:

1. Fork the repository and create a feature branch from `main` (e.g., `feat/my-feature` or `fix/my-fix`).
2. Make your changes following the workspace coding standards:
   - `#![forbid(unsafe_code)]` is enforced workspace-wide.
   - Zero `clippy::pedantic` warnings (`cargo clippy --workspace --all-targets -- -D warnings`).
   - All public APIs must have rustdoc comments (`RUSTDOCFLAGS="-D warnings" cargo doc --workspace --no-deps`).
   - No `.unwrap()` or `.expect()` in library crates (`crates/chronos-*`).
3. Run the full verification suite locally before opening your PR:
   ```bash
   cargo fmt --all -- --check
   cargo clippy --workspace --all-targets -- -D warnings
   RUSTDOCFLAGS="-D warnings" cargo doc --workspace --no-deps
   cargo test --workspace
   ```
4. If you touched PostgreSQL, Kafka, or Saga code, also run the live integration tests:
   ```bash
   docker compose up -d --wait postgres redpanda
   cargo test -p chronos-store-pg -- --ignored
   cargo test -p chronos-saga -- --ignored
   cargo test -p chronos-broker-kafka -- --ignored
   ```
5. Open a Pull Request against `main`. CI will automatically run formatting, Clippy, rustdoc, unit tests, live integration tests, packaging checks, and Criterion performance benchmarks.

## License

By contributing to Chronos, you agree that your contributions will be dual-licensed under the [MIT License](LICENSE-MIT) and the [Apache License, Version 2.0](LICENSE-APACHE).
