# Installation & Setup

## System Prerequisites

- **Rust**: `1.100+` (Edition 2024)
- **Protocol Buffers compiler (`protoc`) + well-known types** (`google/protobuf/any.proto`, `timestamp.proto`):
  - **macOS**: `brew install protobuf`
  - **Debian / Ubuntu**: `sudo apt-get install -y protobuf-compiler libprotobuf-dev`
- **C/C++ build toolchain & `cmake`** (required by `rdkafka` for building `librdkafka` when using `chronos-broker-kafka`)
- **Docker & Docker Compose** (optional — only needed for live PostgreSQL / Redpanda / Jaeger infrastructure)

## Add Chronos to Your `Cargo.toml`

Pick only the crates your service needs:

```toml
[dependencies]
chronos-proto = "0.2"
chronos-core = "0.2"
chronos-store-pg = "0.2"       # PostgreSQL Write & Read DBs
chronos-broker-kafka = "0.2"   # Kafka / Redpanda CloudEvents
chronos-grpc = "0.2"           # tonic interceptors & status mapping
chronos-saga = "0.2"           # Stateful Saga orchestrator

prost = "0.14"
sqlx = { version = "0.9", features = ["runtime-tokio", "tls-rustls-ring", "postgres"] }
tokio = { version = "1", features = ["macros", "rt-multi-thread"] }
```

## Local Infrastructure (Optional)

The root `docker-compose.yml` provides **PostgreSQL 17**, **Redpanda** (Kafka-compatible, 6 default partitions), **Jaeger** (OTLP + UI), and the standalone **Chronos Flow Inspector**:

```bash
docker compose up -d --wait
```

| Service | Endpoint |
| :--- | :--- |
| **Chronos Flow Inspector UI** | `http://localhost:3000` |
| **PostgreSQL (Write / Read)** | `postgres://chronos:chronos_dev_password@localhost:5432/chronos_write` (and `chronos_read`) |
| **Redpanda (Kafka)** | `localhost:19092` |
| **Jaeger UI** | `http://localhost:16686` |

## Testing, Linting & Benchmarks

```bash
# 1. Unit & in-memory integration tests (no Docker required)
cargo test --workspace

# 2. Formatting & strict Clippy (pedantic, zero warnings allowed)
cargo fmt --all -- --check
cargo clippy --workspace --all-targets -- -D warnings

# 3. Live integration tests against PostgreSQL & Redpanda
docker compose up -d --wait
cargo test -p chronos-store-pg -- --ignored
cargo test -p chronos-saga -- --ignored
cargo test -p chronos-broker-kafka -- --ignored

# 4. Criterion micro-benchmarks (HTML reports in target/criterion/report/index.html)
cargo bench --bench proto_encoding --bench engine_benchmarks
```
