# Chronos E-Commerce Microservices Example

A production-structured multi-service E-Commerce checkout system built on **Chronos**, demonstrating **Event Sourcing**, **CQRS**, **Database-per-Service** isolation, **Stateful Sagas with compensating rollbacks**, **Transactional Outbox / Inbox Idempotency**, **PostgreSQL Advisory-Lock Leader Election**, and **W3C distributed tracing** visualized in the standalone **Chronos Flow Inspector** (`tools/chronos-inspector`) and **Jaeger**.

---

## Architecture

### Database-per-Service Ownership

Every microservice owns its own isolated logical PostgreSQL database — **zero databases are shared** between services:

| Service | Protocol / Role | Dedicated Database(s) | Environment Variable(s) |
| :--- | :--- | :--- | :--- |
| **`inventory-svc`** | gRPC server (`:50051`) — Event-sourced stock reservations & releases | `inventory_db` | `INVENTORY_DB_URL` |
| **`payment-svc`** | gRPC server (`:50052`) — Event-sourced charges & refunds (configurable limit) | `payment_db` | `PAYMENT_DB_URL` |
| **`order-svc`** | gRPC server (`:50053`) — Order aggregate, Saga orchestrator, CQRS read model & leader-elected `OutboxRelay` | `order_write_db` + `order_read_db` | `ORDER_WRITE_DB_URL`, `ORDER_READ_DB_URL` |
| **`notification-svc`** | Kafka consumer + gRPC Query (`:50054`) — Consumes `CloudEvents v1.0` with `PgInboxStore` deduplication, persists notifications, and serves `ListNotifications` | `notification_db` | `NOTIFICATION_DB_URL`, `NOTIFICATION_ADDR` |

### Checkout Saga Rollback Flow

```mermaid
sequenceDiagram
    participant Client
    participant OrderSvc as order-svc (CQRS + Saga)
    participant InvSvc as inventory-svc (gRPC)
    participant PaySvc as payment-svc (gRPC)
    participant Kafka as Redpanda (CloudEvents v1.0)
    participant NotifSvc as notification-svc (Inbox)

    Client->>OrderSvc: PlaceOrder ($999.00, x-correlation-id, x-idempotency-key)
    OrderSvc->>InvSvc: ReserveStock (gRPC + traceparent + deterministic step key)
    InvSvc-->>OrderSvc: Reserved (stock 10 -> 9)
    OrderSvc->>PaySvc: ChargePayment ($999.00 > $500 limit)
    PaySvc-->>OrderSvc: FailedPrecondition (Card Declined)
    Note over OrderSvc: SagaRunner reverses completed steps
    OrderSvc->>InvSvc: Compensate: ReleaseStock (stock 9 -> 10)
    OrderSvc->>OrderSvc: CancelOrder + Compact stream to 1 checkpoint row
    OrderSvc->>Kafka: OutboxRelay -> OrderCancelled (CloudEvent v1.0, 6 partitions)
    Kafka->>NotifSvc: Deliver CloudEvent -> PgInboxStore deduplication
    OrderSvc-->>Client: status = CANCELLED (inventory restored)
```

---

## Directory Layout

Each microservice is an independent Rust crate with its own `Dockerfile` and **private** internal domain events (`proto/internal.proto`). Only public gRPC APIs and Kafka `CloudEvents` payloads live in `contracts/`.

```text
examples/ecommerce/
├── docker-compose.yml              # 4-microservice overlay (composed with root docker-compose.yml)
├── contracts/                      # Public wire contracts ONLY (gRPC APIs + Kafka CloudEvents)
│   └── proto/
│       ├── inventory/v1/inventory.proto
│       ├── payment/v1/payment.proto
│       ├── order/v1/order.proto
│       └── events/v1/order_events.proto
├── services/
│   ├── inventory-svc/              # Private proto/internal.proto + domain + gRPC + Dockerfile
│   ├── payment-svc/                # Private proto/internal.proto + domain + gRPC + Dockerfile
│   ├── order-svc/                  # Private proto/internal.proto + CQRS + Saga + OutboxRelay + Dockerfile
│   └── notification-svc/           # Kafka CloudEvents consumer + PgInboxStore + Dockerfile
└── demo/                           # Lightweight CLI driver (standalone & --remote) + E2E integration tests
```

---

## Running the Example

### Option 1: Full Docker Compose Stack (Recommended)

Compose the root infrastructure file (`postgres`, `redpanda`, `jaeger`, and standalone `chronos-inspector`) with the 4 E-Commerce microservices:

```bash
# Build and start all 8 containers (4 shared infra/tools + 4 microservices)
docker compose -f docker-compose.yml -f examples/ecommerce/docker-compose.yml up -d --build

# Launch the interactive CLI Frontend Client (Commands & Queries menu):
cargo run -p ecommerce-demo -- interactive

# Or run individual commands & queries directly from the CLI:
cargo run -p ecommerce-demo -- seed RUST-BOOK 10
cargo run -p ecommerce-demo -- place-order cust-alice RUST-BOOK 1 2500
cargo run -p ecommerce-demo -- place-order cust-bob RUST-BOOK 1 99900
cargo run -p ecommerce-demo -- stock RUST-BOOK
cargo run -p ecommerce-demo -- orders
cargo run -p ecommerce-demo -- notifications
cargo run -p ecommerce-demo -- rebuild-orders

# Or run the full scripted live scenario in one command:
cargo run -p ecommerce-demo -- demo

# Open the standalone dynamic Flow Inspector UI & Jaeger to inspect the live flows:
# - Chronos Flow Inspector: http://localhost:3000
# - Jaeger Tracing UI:      http://localhost:16686

# Tear down containers and wipe volumes for a clean start
docker compose -f docker-compose.yml -f examples/ecommerce/docker-compose.yml down -v
```

### Option 2: Standalone In-Memory CLI Demo & E2E Tests (Zero Docker)

```bash
# Run the scripted CLI Saga demo in-memory
cargo run -p ecommerce-demo

# Run the 4-microservice E2E integration tests
cargo test -p ecommerce-demo
```

### Option 3: Run Each Microservice Independently via Cargo

Start the shared infrastructure first (`docker compose up -d --wait`), then launch each service in its own terminal:

```bash
# Terminal 1 — Inventory Service (:50051 -> inventory_db)
FLOW_INSPECTOR_URL=http://127.0.0.1:3000 cargo run -p inventory-svc

# Terminal 2 — Payment Service (:50052 -> payment_db)
FLOW_INSPECTOR_URL=http://127.0.0.1:3000 cargo run -p payment-svc

# Terminal 3 — Order Service (:50053 -> order_write_db + order_read_db + OutboxRelay)
CHRONOS_KAFKA_BROKERS=localhost:19092 FLOW_INSPECTOR_URL=http://127.0.0.1:3000 cargo run -p order-svc

# Terminal 4 — Notification Service (Kafka consumer -> notification_db)
FLOW_INSPECTOR_URL=http://127.0.0.1:3000 cargo run -p notification-svc
```
