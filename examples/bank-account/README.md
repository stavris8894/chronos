# Chronos Quickstart — Bank Account (`examples/bank-account`)

A minimal, single-crate **Chronos** service (~250 lines) designed as a 2-minute entry point with **zero Kafka, zero gRPC, and zero Docker required**.

## What It Demonstrates

- **Event Sourcing with Protobuf**: `AccountOpened`, `FundsDeposited`, `FundsWithdrawn` defined in [proto/bank.proto](proto/bank.proto).
- **Non-Destructive Snapshotting**: `CompactionPolicy::SnapshotEvery(5)` saves a Protobuf snapshot every 5 transactions while keeping full banking audit history.
- **Write-Side Idempotency**: Passing `x-idempotency-key` on `POST /accounts/{id}/deposit` or `/withdraw` deduplicates retries automatically.
- **Zero-Extra-DB CQRS**: Materializes fast queries into `InMemoryReadStore`, warmed automatically on startup from the Event Store.
- **Axum REST API**: Shows how a web/mobile frontend talks HTTP/JSON to a Chronos service.

## Quick Run (Zero Docker)

```bash
# Start the REST API on http://127.0.0.1:8080 (in-memory Event Store)
cargo run -p bank-account-quickstart
```

Or persist events in a single PostgreSQL Write DB (still Zero-Extra-DB for reads!):

```bash
docker compose up -d --wait postgres
BANK_DB_URL=postgres://chronos:chronos_dev_password@localhost:5432/chronos_write \
  cargo run -p bank-account-quickstart
```

## Try the API

```bash
# 1. Open an account with $100.00
curl -s -X POST http://127.0.0.1:8080/accounts \
  -H 'content-type: application/json' \
  -d '{"account_id":"acc-1","owner":"Alice","initial_balance_cents":10000}'

# 2. Deposit $25.00 with an idempotency key (run twice — second call returns deduplicated: true!)
curl -s -X POST http://127.0.0.1:8080/accounts/acc-1/deposit \
  -H 'content-type: application/json' \
  -H 'x-idempotency-key: dep-001' \
  -d '{"amount_cents":2500}'

# 3. Withdraw $40.00
curl -s -X POST http://127.0.0.1:8080/accounts/acc-1/withdraw \
  -H 'content-type: application/json' \
  -d '{"amount_cents":4000}'

# 4. Query the fast InMemoryReadStore projection
curl -s http://127.0.0.1:8080/accounts/acc-1
```

## Run the Automated Test

```bash
cargo test -p bank-account-quickstart
```
