# syntax=docker/dockerfile:1.7

FROM rust:1.89-bookworm AS builder
WORKDIR /app

RUN apt-get update && apt-get install -y --no-install-recommends \
    protobuf-compiler \
    libprotobuf-dev \
    && rm -rf /var/lib/apt/lists/*

COPY Cargo.toml Cargo.lock ./
COPY crates ./crates
COPY tools ./tools
COPY examples ./examples

RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/app/target \
    cargo build --release -p inventory-svc --bin inventory-svc && \
    mkdir -p /app/out && \
    cp /app/target/release/inventory-svc /app/out/inventory-svc

FROM debian:bookworm-slim AS runtime
RUN apt-get update && apt-get install -y --no-install-recommends \
    ca-certificates \
    && rm -rf /var/lib/apt/lists/* \
    && useradd --system --uid 10001 --create-home chronos

USER chronos
WORKDIR /home/chronos
COPY --from=builder /app/out/inventory-svc /usr/local/bin/inventory-svc

ENV INVENTORY_ADDR=0.0.0.0:50051
ENV RUST_LOG=info
EXPOSE 50051

ENTRYPOINT ["/usr/local/bin/inventory-svc"]
