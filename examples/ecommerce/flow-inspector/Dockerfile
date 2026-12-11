# syntax=docker/dockerfile:1.7

FROM rust:1.89-bookworm AS builder
WORKDIR /app

RUN apt-get update && apt-get install -y --no-install-recommends \
    protobuf-compiler \
    libprotobuf-dev \
    cmake \
    pkg-config \
    libssl-dev \
    zlib1g-dev \
    && rm -rf /var/lib/apt/lists/*

COPY Cargo.toml Cargo.lock ./
COPY crates ./crates
COPY examples ./examples

RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/app/target \
    cargo build --release -p ecommerce-flow-inspector --bin ecommerce-flow-inspector && \
    mkdir -p /app/out && \
    cp /app/target/release/ecommerce-flow-inspector /app/out/ecommerce-flow-inspector

FROM debian:bookworm-slim AS runtime
RUN apt-get update && apt-get install -y --no-install-recommends \
    ca-certificates \
    libssl3 \
    zlib1g \
    && rm -rf /var/lib/apt/lists/* \
    && useradd --system --uid 10001 --create-home chronos

USER chronos
WORKDIR /home/chronos
COPY --from=builder /app/out/ecommerce-flow-inspector /usr/local/bin/ecommerce-flow-inspector

ENV UI_BIND_HOST=0.0.0.0
ENV CHRONOS_UI_PORT=3000
ENV RUST_LOG=info
EXPOSE 3000

ENTRYPOINT ["/usr/local/bin/ecommerce-flow-inspector"]
