# Chronos E-Commerce Microservices Example

A production-structured multi-service E-Commerce checkout system built on **Chronos**, demonstrating **Event Sourcing**, **CQRS**, **Database-per-Service** isolation, **Stateful Sagas with compensating rollbacks**, **Transactional Outbox / Inbox Idempotency**, **W3C trace propagation over gRPC & Kafka**, and an interactive **Flow Inspector Web UI**.

---

## Architecture

### Database-per-Service Ownership

Every microservice owns its own isolated logical PostgreSQL database — **zero databases are shared** between services:

| Service | Protocol / Role | Dedicated Database(s) | Environment Variable(s) |
| :--- | :--- | :--- | :--- |
| **`inventory-svc`** | gRPC server (`:50051`) — Event-sourced stock reservations & releases | `inventory_db` | `INVENTORY_DB_URL` |
| **`payment-svc`** | gRPC server (`:50052`) — Event-sourced charges & refunds (configurable limit) | `payment_db` | `PAYMENT_DB_URL` |
| **`order-svc`** | gRPC server (`:50053`) — Order aggregate, Saga orchestrator, CQRS read model & autonomous `OutboxRelay` | `order_write_db` + `order_read_db` | `ORDER_WRITE_DB_URL`, `ORDER_READ_DB_URL` |
| **`notification-svc`** | Kafka consumer — Consumes `CloudEvents v1.0` with transactional `InboxStore` deduplication | `notification_db` | `NOTIFICATION_DB_URL` |
| **`flow-inspector`** | Web UI (`:3000`) & local multi-service runner — Communicates exclusively over gRPC & Kafka | **None** | — |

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
├── docker-compose.yml              # Microservice overlay (composed with root docker-compose.yml)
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
└── flow-inspector/                 # Modular Web UI (HTML/CSS/JS), TracingFlowLayer, CLI demo & E2E tests
```

---

## Running the Example

### Option 1: Full Docker Compose Stack (Recommended)

Compose the root infrastructure file (`postgres`, `redpanda`, `jaeger`) with the E-Commerce services overlay:

```bash
# Build and start all 8 containers (3 infra + 5 services)
docker compose -f docker-compose.yml -f examples/ecommerce/docker-compose.yml up -d --build

# Check container status
docker compose -f docker-compose.yml -f examples/ecommerce/docker-compose.yml ps

# Tear down containers and wipe volumes for a clean start
docker compose -f docker-compose.yml -f examples/ecommerce/docker-compose.yml down -v
```

Once running:
- **Flow Inspector UI**: http://localhost:3000
- **Jaeger Tracing UI**: http://localhost:16686
- **gRPC Endpoints**: `inventory-svc` (`localhost:50051`), `payment-svc` (`localhost:50052`), `order-svc` (`localhost:50053`)

### Option 2: Flow Inspector UI via Cargo (Local)

```bash
# Standalone mode — zero Docker required (in-memory stores & broker)
cargo run -p ecommerce-flow-inspector -- --ui
# Open http://127.0.0.1:3000

# Live mode — backed by local PostgreSQL & Redpanda infrastructure
docker compose up -d --wait
cargo run -p ecommerce-flow-inspector -- --ui --live
```

### Option 3: Run Each Microservice Independently

Start the shared infrastructure first (`docker compose up -d --wait`), then launch each service in its own terminal:

```bash
# Terminal 1 — Inventory Service (:50051 -> inventory_db)
cargo run -p inventory-svc

# Terminal 2 — Payment Service (:50052 -> payment_db)
cargo run -p payment-svc

# Terminal 3 — Order Service (:50053 -> order_write_db + order_read_db + OutboxRelay)
CHRONOS_KAFKA_BROKERS=localhost:19092 cargo run -p order-svc

# Terminal 4 — Notification Service (Kafka consumer -> notification_db)
cargo run -p notification-svc
```

### Option 4: CLI Demo & End-to-End Tests

```bash
# Run the scripted CLI Saga demo (happy path + payment rollback + compaction)
cargo run -p ecommerce-flow-inspector

# Run the E2E integration tests (3-service gRPC Saga + idempotency + Kafka)
cargo test -p ecommerce-flow-inspector
```

---

## Exploring the Flow Inspector UI

Open http://localhost:3000 to interactively test every Chronos capability:

- **Place Order (Happy Path / Payment Declined / Out of Stock)**: Watch live gRPC hops, Saga step execution, reverse-order compensation, and stream compaction in the **Live Microservice Topology** and **Sequence Diagram**.
- **CQRS Read Model Queries & Rebuild**: Inspect materialized `OrderReadView` rows queried from `order-svc` via `OrderService/ListOrders`, or trigger `Rebuild Read Model` (`OrderService/RebuildReadModel`) to drop and replay the entire read DB from `order_write_db`.
- **Kafka CloudEvents v1.0 Inspector**: Inspect published `CloudEvents` payloads, W3C `traceparent`, `correlationid`, and `partitionkey` routing across Redpanda's 6 partitions.
- **Idempotency & Redelivery Testing**: Replay the same `x-idempotency-key` to verify write-side deduplication, or redeliver a Kafka message to observe `notification-svc` skipping duplicates via `PgInboxStore`.
