//! Live PostgreSQL integration tests exercising **Write DB #1** (`PgEventStore`)
//! and **Dedicated Read DB #2** (`PgCheckpointStore`, `PgProtoReadStore`, `PgProjectionWorker`).
//!
//! Start the local database first:
//! ```bash
//! docker compose up -d postgres
//! cargo test -p chronos-store-pg -- --ignored
//! ```

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use chronos_core::prelude::*;
use chronos_proto::cloudevents::{
    ATTR_CAUSATION_ID, ATTR_CORRELATION_ID, ATTR_DATACONTENTTYPE, ATTR_SUBJECT, ATTR_TRACEPARENT,
    PROTOBUF_CONTENT_TYPE, SPEC_VERSION, attr_str, decode_data,
};
use chronos_proto::decode_proto;
use chronos_proto::v1::EventEnvelope;
use chronos_store_pg::prelude::*;
use sqlx::PgPool;
use sqlx::postgres::PgPoolOptions;
use thiserror::Error;
use tokio::sync::{Mutex, watch};

const DEFAULT_WRITE_DB_URL: &str =
    "postgres://chronos:chronos_dev_password@localhost:5432/chronos_write";
const DEFAULT_READ_DB_URL: &str =
    "postgres://chronos:chronos_dev_password@localhost:5432/chronos_read";

/// Serializes live DB tests so `TRUNCATE` resets stay isolated even under parallel `cargo test`.
static LIVE_DB_LOCK: Mutex<()> = Mutex::const_new(());

// ---------------------------------------------------------------------------
// 1. Sample Domain Protobuf Messages & Aggregate
// ---------------------------------------------------------------------------

#[derive(Clone, PartialEq, prost::Message)]
struct OrderInternalEvent {
    #[prost(oneof = "order_event::Kind", tags = "1, 2, 3")]
    kind: Option<order_event::Kind>,
}

mod order_event {
    #[derive(Clone, PartialEq, prost::Oneof)]
    pub enum Kind {
        #[prost(message, tag = "1")]
        Created(super::OrderCreated),
        #[prost(message, tag = "2")]
        ItemAdded(super::ItemAdded),
        #[prost(message, tag = "3")]
        Completed(super::OrderCompleted),
    }
}

#[derive(Clone, PartialEq, prost::Message)]
struct OrderCreated {
    #[prost(string, tag = "1")]
    customer_id: String,
}

#[derive(Clone, PartialEq, prost::Message)]
struct ItemAdded {
    #[prost(string, tag = "1")]
    sku: String,
    #[prost(uint64, tag = "2")]
    price_cents: u64,
}

#[derive(Clone, PartialEq, prost::Message)]
struct OrderCompleted {
    #[prost(string, tag = "1")]
    receipt_id: String,
}

impl DomainEvent for OrderInternalEvent {
    fn event_type(&self) -> &'static str {
        match &self.kind {
            Some(order_event::Kind::Created(_)) => "ecommerce.order.v1.OrderCreated",
            Some(order_event::Kind::ItemAdded(_)) => "ecommerce.order.v1.ItemAdded",
            Some(order_event::Kind::Completed(_)) => "ecommerce.order.v1.OrderCompleted",
            None => "ecommerce.order.v1.Unknown",
        }
    }
}

#[derive(Clone, PartialEq, prost::Message)]
struct OrderCompletedIntegration {
    #[prost(string, tag = "1")]
    order_id: String,
    #[prost(string, tag = "2")]
    customer_id: String,
    #[prost(uint64, tag = "3")]
    total_cents: u64,
}

impl IntegrationEvent for OrderCompletedIntegration {
    fn topic(&self) -> &'static str {
        "orders.events.v1"
    }

    fn event_type(&self) -> &'static str {
        "ecommerce.integration.v1.OrderCompleted"
    }
}

#[derive(Clone, PartialEq, prost::Message)]
struct OrderSnapshot {
    #[prost(string, tag = "1")]
    customer_id: String,
    #[prost(uint32, tag = "2")]
    item_count: u32,
    #[prost(uint64, tag = "3")]
    total_cents: u64,
    #[prost(bool, tag = "4")]
    completed: bool,
    #[prost(string, tag = "5")]
    receipt_id: String,
}

/// Protobuf Read View materialized in Dedicated Read DB #2 via `PgProtoReadStore`.
#[derive(Clone, PartialEq, prost::Message)]
struct OrderSummaryView {
    #[prost(string, tag = "1")]
    order_id: String,
    #[prost(string, tag = "2")]
    customer_id: String,
    #[prost(uint32, tag = "3")]
    item_count: u32,
    #[prost(uint64, tag = "4")]
    total_cents: u64,
    #[prost(bool, tag = "5")]
    completed: bool,
}

#[derive(Debug, Default, Clone, PartialEq, Eq)]
struct Order {
    customer_id: String,
    item_count: u32,
    total_cents: u64,
    completed: bool,
    receipt_id: String,
}

enum OrderCommand {
    Create {
        customer_id: String,
    },
    AddItem {
        sku: String,
        price_cents: u64,
    },
    Complete {
        order_id: String,
        receipt_id: String,
    },
}

#[derive(Debug, Error)]
enum OrderError {
    #[error("order already exists")]
    AlreadyCreated,
    #[error("order has not been created yet")]
    NotCreated,
    #[error("cannot modify a completed order")]
    AlreadyCompleted,
}

impl Aggregate for Order {
    type Command = OrderCommand;
    type Event = OrderInternalEvent;
    type ExternalEvent = OrderCompletedIntegration;
    type Snapshot = OrderSnapshot;
    type Error = OrderError;

    const AGGREGATE_TYPE: &'static str = "order";
    const SNAPSHOT_TYPE: &'static str = "ecommerce.order.v1.OrderSnapshot";

    fn handle(&self, command: Self::Command) -> Result<CommandOutcome<Self>, Self::Error> {
        match command {
            OrderCommand::Create { customer_id } => {
                if !self.customer_id.is_empty() {
                    return Err(OrderError::AlreadyCreated);
                }
                Ok(CommandOutcome::internal(vec![OrderInternalEvent {
                    kind: Some(order_event::Kind::Created(OrderCreated { customer_id })),
                }]))
            }
            OrderCommand::AddItem { sku, price_cents } => {
                if self.customer_id.is_empty() {
                    return Err(OrderError::NotCreated);
                }
                if self.completed {
                    return Err(OrderError::AlreadyCompleted);
                }
                Ok(CommandOutcome::internal(vec![OrderInternalEvent {
                    kind: Some(order_event::Kind::ItemAdded(ItemAdded { sku, price_cents })),
                }]))
            }
            OrderCommand::Complete {
                order_id,
                receipt_id,
            } => {
                if self.customer_id.is_empty() {
                    return Err(OrderError::NotCreated);
                }
                if self.completed {
                    return Err(OrderError::AlreadyCompleted);
                }
                let internal = vec![OrderInternalEvent {
                    kind: Some(order_event::Kind::Completed(OrderCompleted { receipt_id })),
                }];
                let external = vec![OrderCompletedIntegration {
                    order_id,
                    customer_id: self.customer_id.clone(),
                    total_cents: self.total_cents,
                }];
                Ok(CommandOutcome::internal(internal).with_external(external))
            }
        }
    }

    fn apply(&mut self, event: &Self::Event) {
        match &event.kind {
            Some(order_event::Kind::Created(e)) => {
                self.customer_id.clone_from(&e.customer_id);
            }
            Some(order_event::Kind::ItemAdded(e)) => {
                self.item_count += 1;
                self.total_cents += e.price_cents;
            }
            Some(order_event::Kind::Completed(e)) => {
                self.completed = true;
                self.receipt_id.clone_from(&e.receipt_id);
            }
            None => {}
        }
    }

    fn to_snapshot(&self) -> Self::Snapshot {
        OrderSnapshot {
            customer_id: self.customer_id.clone(),
            item_count: self.item_count,
            total_cents: self.total_cents,
            completed: self.completed,
            receipt_id: self.receipt_id.clone(),
        }
    }

    fn from_snapshot(s: Self::Snapshot) -> Self {
        Self {
            customer_id: s.customer_id,
            item_count: s.item_count,
            total_cents: s.total_cents,
            completed: s.completed,
            receipt_id: s.receipt_id,
        }
    }

    fn is_terminal(&self) -> bool {
        self.completed
    }
}

// ---------------------------------------------------------------------------
// 2. Dedicated Read DB #2 Projection
// ---------------------------------------------------------------------------

struct PgOrderSummaryProjection {
    read_store: PgProtoReadStore<OrderSummaryView>,
}

#[async_trait]
impl Projection for PgOrderSummaryProjection {
    fn name(&self) -> &'static str {
        "order_summary_pg"
    }

    async fn handle_event(&self, envelope: &EventEnvelope) -> Result<(), ChronosError> {
        if envelope.aggregate_type != Order::AGGREGATE_TYPE {
            return Ok(());
        }
        let event: OrderInternalEvent = decode_proto(&envelope.payload)?;
        let order_id = envelope.aggregate_id.clone();

        self.read_store
            .update_or_insert_with(
                &envelope.aggregate_id,
                || OrderSummaryView {
                    order_id,
                    ..OrderSummaryView::default()
                },
                |view| match &event.kind {
                    Some(order_event::Kind::Created(e)) => {
                        view.customer_id.clone_from(&e.customer_id);
                    }
                    Some(order_event::Kind::ItemAdded(e)) => {
                        view.item_count += 1;
                        view.total_cents += e.price_cents;
                    }
                    Some(order_event::Kind::Completed(_)) => {
                        view.completed = true;
                    }
                    None => {}
                },
            )
            .await?;

        Ok(())
    }

    async fn handle_compacted_state(&self, envelope: &EventEnvelope) -> Result<(), ChronosError> {
        if envelope.aggregate_type != Order::AGGREGATE_TYPE {
            return Ok(());
        }
        let snap: OrderSnapshot = decode_proto(&envelope.payload)?;
        let view = OrderSummaryView {
            order_id: envelope.aggregate_id.clone(),
            customer_id: snap.customer_id,
            item_count: snap.item_count,
            total_cents: snap.total_cents,
            completed: snap.completed,
        };
        self.read_store.upsert(&envelope.aggregate_id, &view).await
    }

    async fn reset(&self) -> Result<(), ChronosError> {
        self.read_store.clear().await
    }
}

// ---------------------------------------------------------------------------
// 3. Test Helpers
// ---------------------------------------------------------------------------

async fn connect_and_reset_dbs() -> (PgEventStore, PgCheckpointStore, PgPool) {
    let write_url =
        std::env::var("CHRONOS_WRITE_DB_URL").unwrap_or_else(|_| DEFAULT_WRITE_DB_URL.to_owned());
    let read_url =
        std::env::var("CHRONOS_READ_DB_URL").unwrap_or_else(|_| DEFAULT_READ_DB_URL.to_owned());

    let write_pool = PgPoolOptions::new()
        .max_connections(10)
        .connect(&write_url)
        .await
        .expect("connect to PostgreSQL Write DB #1");

    let read_pool = PgPoolOptions::new()
        .max_connections(10)
        .connect(&read_url)
        .await
        .expect("connect to PostgreSQL Read DB #2");

    let write_store = PgEventStore::new(write_pool);
    let checkpoints = PgCheckpointStore::new(read_pool.clone());

    // Pre-1.0 schema workflow: drop & recreate cleanly instead of incremental migrations.
    write_store
        .reset_schema()
        .await
        .expect("reset write schema");
    checkpoints.reset_schema().await.expect("reset read schema");

    (write_store, checkpoints, read_pool)
}

// ---------------------------------------------------------------------------
// 4. Live PostgreSQL Integration Tests
// ---------------------------------------------------------------------------

#[tokio::test]
#[allow(clippy::too_many_lines)]
#[ignore = "requires running PostgreSQL Write DB & Read DB #2 (`docker compose up -d`)"]
async fn full_two_db_cqrs_outbox_safe_compaction_and_rebuild() {
    let _guard = LIVE_DB_LOCK.lock().await;
    let (write_store, checkpoints, read_pool) = connect_and_reset_dbs().await;

    let store = Arc::new(write_store);
    let checkpoints = Arc::new(checkpoints);
    let read_store = PgProtoReadStore::<OrderSummaryView>::new(read_pool, "order_summary_pg");

    let mut runner = ProjectionRunner::new(Arc::clone(&store), Arc::clone(&checkpoints));
    runner
        .register(Arc::new(PgOrderSummaryProjection {
            read_store: read_store.clone(),
        }))
        .await
        .expect("register projection on Read DB #2");

    let handler: CommandHandler<Order, _, _> = CommandHandler::new(
        Arc::clone(&store),
        Arc::clone(&checkpoints),
        CompactionPolicy::CompactOnTerminal,
    )
    .with_event_source("/services/order-svc");

    let meta = Metadata::with_correlation_id("corr-pg-1")
        .causation_id("cmd-create-1")
        .traceparent("00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01")
        .header("tenant_id", "acme");

    handler
        .execute(
            "ord-pg-1",
            OrderCommand::Create {
                customer_id: "cust-7".into(),
            },
            meta.clone(),
        )
        .await
        .expect("create order");

    handler
        .execute(
            "ord-pg-1",
            OrderCommand::AddItem {
                sku: "CHRONOS-PRO".into(),
                price_cents: 2500,
            },
            meta.clone(),
        )
        .await
        .expect("add item 1");

    handler
        .execute(
            "ord-pg-1",
            OrderCommand::AddItem {
                sku: "RUST-MUG".into(),
                price_cents: 1500,
            },
            meta.clone(),
        )
        .await
        .expect("add item 2");

    let complete_res = handler
        .execute(
            "ord-pg-1",
            OrderCommand::Complete {
                order_id: "ord-pg-1".into(),
                receipt_id: "rcpt-pg-42".into(),
            },
            meta,
        )
        .await
        .expect("complete order");

    // 1. Transactional Outbox in Write DB #1 contains the CNCF CloudEvents v1.0 envelope.
    let pending = store.pending_outbox(10).await.expect("pending outbox");
    assert_eq!(pending.len(), 1);
    assert_eq!(pending[0].topic, "orders.events.v1");
    assert_eq!(pending[0].partition_key, "ord-pg-1");
    let ce = pending[0]
        .event
        .as_ref()
        .expect("outbox contains CloudEvent");
    assert_eq!(ce.id, pending[0].message_id);
    assert_eq!(ce.source, "/services/order-svc");
    assert_eq!(ce.spec_version, SPEC_VERSION);
    assert_eq!(ce.r#type, "ecommerce.integration.v1.OrderCompleted");
    assert_eq!(attr_str(ce, ATTR_SUBJECT), Some("ord-pg-1"));
    assert_eq!(
        attr_str(ce, ATTR_DATACONTENTTYPE),
        Some(PROTOBUF_CONTENT_TYPE)
    );
    assert_eq!(attr_str(ce, ATTR_CORRELATION_ID), Some("corr-pg-1"));
    assert_eq!(attr_str(ce, ATTR_CAUSATION_ID), Some("cmd-create-1"));
    assert_eq!(
        attr_str(ce, ATTR_TRACEPARENT),
        Some("00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01")
    );
    assert_eq!(attr_str(ce, "tenantid"), Some("acme"));
    let ext: OrderCompletedIntegration =
        decode_data(ce).expect("decode external CloudEvent payload");
    assert_eq!(ext.total_cents, 4000);

    // Mark outbox published and verify pending_outbox drains to 0.
    store
        .mark_outbox_published(std::slice::from_ref(&pending[0].message_id))
        .await
        .expect("mark outbox published");
    assert_eq!(
        store
            .pending_outbox(10)
            .await
            .expect("pending outbox after mark")
            .len(),
        0
    );

    // 2. Safe Compaction Guard: Read DB #2 projection is still at checkpoint 0,
    // so terminal compaction was deferred and all 4 events remain intact.
    assert!(complete_res.compacted.is_none());
    assert_eq!(
        store
            .stream_event_count("order", "ord-pg-1")
            .await
            .expect("stream count"),
        4
    );
    let blocked = handler.compact("ord-pg-1", false).await;
    assert!(matches!(
        blocked,
        Err(ChronosError::CompactionBlocked { .. })
    ));

    // 3. Synchronize projections from Write DB #1 -> Read DB #2.
    let applied = runner.catch_up(100).await.expect("catch up to Read DB #2");
    assert_eq!(applied, 4);
    assert_eq!(
        checkpoints
            .get_checkpoint("order_summary_pg")
            .await
            .expect("read checkpoint"),
        4
    );

    let view = read_store
        .get("ord-pg-1")
        .await
        .expect("query Read DB #2")
        .expect("order summary materialized");
    assert_eq!(
        view,
        OrderSummaryView {
            order_id: "ord-pg-1".into(),
            customer_id: "cust-7".into(),
            item_count: 2,
            total_cents: 4000,
            completed: true,
        }
    );

    // 4. Now that Read DB #2 checkpointed past sequence 4, safe compaction collapses
    // all 4 events in Write DB #1 into 1 single compacted checkpoint row!
    let compacted = handler
        .compact("ord-pg-1", false)
        .await
        .expect("safe compaction succeeds");
    assert_eq!(compacted.events_compacted, 4);
    assert_eq!(compacted.compacted_version, 4);
    assert_eq!(
        store
            .stream_event_count("order", "ord-pg-1")
            .await
            .expect("compacted stream count"),
        1
    );

    // 5. On-demand replay reloads exact state from the compacted stream.
    let (reloaded, version) = handler.load("ord-pg-1").await.expect("reload order");
    assert_eq!(version, 4);
    assert_eq!(reloaded.customer_id, "cust-7");
    assert_eq!(reloaded.item_count, 2);
    assert_eq!(reloaded.total_cents, 4000);
    assert!(reloaded.completed);
    assert_eq!(reloaded.receipt_id, "rcpt-pg-42");

    // 6. Full Read DB #2 rebuild replays the compacted stream in 1 single event!
    let replayed = runner
        .rebuild("order_summary_pg", 100)
        .await
        .expect("rebuild Read DB #2");
    assert_eq!(replayed, 1);
    let rebuilt_view = read_store
        .get("ord-pg-1")
        .await
        .expect("query rebuilt view")
        .expect("rebuilt view exists");
    assert_eq!(rebuilt_view, view);
}

#[tokio::test]
#[ignore = "requires running PostgreSQL Write DB & Read DB #2 (`docker compose up -d`)"]
async fn optimistic_concurrency_under_parallel_writers() {
    let _guard = LIVE_DB_LOCK.lock().await;
    let (write_store, _, _) = connect_and_reset_dbs().await;
    let store = Arc::new(write_store);

    // Spawn 10 concurrent writers racing with ExpectedVersion::NoStream on the same aggregate.
    let mut handles = Vec::with_capacity(10);
    for i in 0..10 {
        let store = Arc::clone(&store);
        handles.push(tokio::spawn(async move {
            store
                .append(
                    "order",
                    "ord-race",
                    ExpectedVersion::NoStream,
                    vec![NewEvent {
                        event_type: "test.v1.Created".into(),
                        schema_version: 1,
                        payload: bytes::Bytes::from(format!("writer-{i}")),
                        metadata: Metadata::default(),
                    }],
                    vec![],
                )
                .await
        }));
    }

    let mut successes = 0usize;
    let mut conflicts = 0usize;
    for handle in handles {
        match handle.await.expect("task joined") {
            Ok(_) => successes += 1,
            Err(ChronosError::ConcurrencyConflict {
                expected: 0,
                actual: 1,
                ..
            }) => conflicts += 1,
            Err(other) => panic!("unexpected error: {other}"),
        }
    }

    assert_eq!(successes, 1, "exactly one writer must win stream creation");
    assert_eq!(
        conflicts, 9,
        "the other 9 writers must hit ConcurrencyConflict"
    );

    // Exact(5) on a stream currently at version 1 must also fail fast.
    let stale = store
        .append(
            "order",
            "ord-race",
            ExpectedVersion::Exact(5),
            vec![NewEvent {
                event_type: "test.v1.Updated".into(),
                schema_version: 1,
                payload: bytes::Bytes::from_static(b"stale"),
                metadata: Metadata::default(),
            }],
            vec![],
        )
        .await;
    assert!(matches!(
        stale,
        Err(ChronosError::ConcurrencyConflict {
            expected: 5,
            actual: 1,
            ..
        })
    ));
}

#[tokio::test]
#[ignore = "requires running PostgreSQL Write DB & Read DB #2 (`docker compose up -d`)"]
async fn listen_notify_worker_projects_in_real_time() {
    let _guard = LIVE_DB_LOCK.lock().await;
    let (write_store, checkpoints, read_pool) = connect_and_reset_dbs().await;

    let write_pool = write_store.pool().clone();
    let store = Arc::new(write_store);
    let checkpoints = Arc::new(checkpoints);
    let read_store = PgProtoReadStore::<OrderSummaryView>::new(read_pool, "order_summary_pg");

    let mut runner = ProjectionRunner::new(Arc::clone(&store), Arc::clone(&checkpoints));
    runner
        .register(Arc::new(PgOrderSummaryProjection {
            read_store: read_store.clone(),
        }))
        .await
        .expect("register projection");
    let runner = Arc::new(runner);

    // Use a 60s fallback poll interval so this test proves wake-up happened via LISTEN/NOTIFY!
    let worker = PgProjectionWorker::with_config(
        write_pool,
        Arc::clone(&runner),
        PgProjectionWorkerConfig {
            poll_interval: Duration::from_secs(60),
            ..PgProjectionWorkerConfig::default()
        },
    );

    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let worker_handle = tokio::spawn(async move { worker.run(shutdown_rx).await });

    // Give the PgListener a brief moment to complete LISTEN before committing.
    tokio::time::sleep(Duration::from_millis(150)).await;

    let handler: CommandHandler<Order, _, _> = CommandHandler::new(
        Arc::clone(&store),
        Arc::clone(&checkpoints),
        CompactionPolicy::Never,
    );

    handler
        .execute(
            "ord-notify-1",
            OrderCommand::Create {
                customer_id: "cust-realtime".into(),
            },
            Metadata::with_correlation_id("corr-rt-1"),
        )
        .await
        .expect("create order");

    handler
        .execute(
            "ord-notify-1",
            OrderCommand::AddItem {
                sku: "FAST-ITEM".into(),
                price_cents: 9900,
            },
            Metadata::with_correlation_id("corr-rt-1"),
        )
        .await
        .expect("add item");

    // Poll Read DB #2 for up to 2 seconds; LISTEN/NOTIFY should deliver in milliseconds.
    let mut materialized = None;
    for _ in 0..40 {
        if let Some(view) = read_store.get("ord-notify-1").await.expect("query read db")
            && view.item_count == 1
        {
            materialized = Some(view);
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    let view = materialized.expect("LISTEN/NOTIFY worker should project view within 2 seconds");
    assert_eq!(view.customer_id, "cust-realtime");
    assert_eq!(view.total_cents, 9900);

    // Shut down worker cleanly.
    shutdown_tx.send(true).expect("send shutdown");
    worker_handle
        .await
        .expect("worker task joined")
        .expect("worker exited cleanly");
}

#[tokio::test]
#[ignore = "requires running PostgreSQL Write DB & Read DB #2 (`docker compose up -d`)"]
async fn snapshot_every_and_post_compaction_append_on_postgres() {
    let _guard = LIVE_DB_LOCK.lock().await;
    let (write_store, checkpoints, _) = connect_and_reset_dbs().await;

    let store = Arc::new(write_store);
    let checkpoints = Arc::new(checkpoints);
    let handler: CommandHandler<Order, _, _> = CommandHandler::new(
        Arc::clone(&store),
        Arc::clone(&checkpoints),
        CompactionPolicy::SnapshotEvery(2),
    );
    let meta = Metadata::with_correlation_id("corr-pg-snap");

    handler
        .execute(
            "ord-pg-snap",
            OrderCommand::Create {
                customer_id: "cust-snap".into(),
            },
            meta.clone(),
        )
        .await
        .expect("v1");
    handler
        .execute(
            "ord-pg-snap",
            OrderCommand::AddItem {
                sku: "A".into(),
                price_cents: 500,
            },
            meta.clone(),
        )
        .await
        .expect("v2 triggers snapshot");
    handler
        .execute(
            "ord-pg-snap",
            OrderCommand::AddItem {
                sku: "B".into(),
                price_cents: 700,
            },
            meta.clone(),
        )
        .await
        .expect("v3 trailing event");

    let loaded = store
        .load_stream("order", "ord-pg-snap")
        .await
        .expect("load stream");
    assert_eq!(loaded.current_version, 3);
    assert_eq!(loaded.snapshot.as_ref().map(|s| s.version), Some(2));
    assert_eq!(loaded.events.len(), 1);
    assert_eq!(loaded.events[0].aggregate_version, 3);

    // Force-compact at version 3, then append version 4 afterward and verify reload.
    handler
        .compact("ord-pg-snap", true)
        .await
        .expect("compact at v3");
    assert_eq!(
        store
            .stream_event_count("order", "ord-pg-snap")
            .await
            .expect("count after compact"),
        1
    );

    handler
        .execute(
            "ord-pg-snap",
            OrderCommand::AddItem {
                sku: "C".into(),
                price_cents: 800,
            },
            meta,
        )
        .await
        .expect("v4 after compaction");

    let (reloaded, version) = handler.load("ord-pg-snap").await.expect("reload v4");
    assert_eq!(version, 4);
    assert_eq!(reloaded.item_count, 3);
    assert_eq!(reloaded.total_cents, 2000);
}

#[tokio::test]
#[ignore = "requires running PostgreSQL Write DB & Read DB #2 (`docker compose up -d`)"]
async fn pg_inbox_deduplication_is_idempotent_per_consumer_group() {
    let _guard = LIVE_DB_LOCK.lock().await;
    let (write_store, _, _) = connect_and_reset_dbs().await;
    let inbox = PgInboxStore::new(write_store.pool().clone());

    assert!(
        !inbox
            .has_processed("inventory-svc", "evt-1")
            .await
            .expect("check before")
    );

    // First mark inserts the row -> returns true.
    assert!(
        inbox
            .mark_processed("inventory-svc", "evt-1")
            .await
            .expect("first mark")
    );
    assert!(
        inbox
            .has_processed("inventory-svc", "evt-1")
            .await
            .expect("check after")
    );

    // Duplicate mark for same group is idempotent -> returns false.
    assert!(
        !inbox
            .mark_processed("inventory-svc", "evt-1")
            .await
            .expect("duplicate mark")
    );

    // Independent consumer group has its own namespace -> returns true.
    assert!(
        inbox
            .mark_processed("billing-svc", "evt-1")
            .await
            .expect("other consumer group mark")
    );
}

#[tokio::test]
#[allow(clippy::too_many_lines)]
#[ignore = "requires running PostgreSQL Write DB & Read DB #2 (`docker compose up -d`)"]
async fn pg_write_side_idempotency_and_read_view_sequence_guard() {
    let _guard = LIVE_DB_LOCK.lock().await;
    let (write_store, checkpoints, read_pool) = connect_and_reset_dbs().await;
    let write_store = Arc::new(write_store);
    let checkpoints = Arc::new(checkpoints);

    let handler: Arc<CommandHandler<Order, _, _>> = Arc::new(CommandHandler::new(
        Arc::clone(&write_store),
        Arc::clone(&checkpoints),
        CompactionPolicy::Never,
    ));

    // 1. Concurrent race: 5 tasks submit the exact same Create command + idempotency_key.
    let mut tasks = Vec::new();
    for _ in 0..5 {
        let h = Arc::clone(&handler);
        tasks.push(tokio::spawn(async move {
            h.execute(
                "ord-pg-idem",
                OrderCommand::Create {
                    customer_id: "cust-race".into(),
                },
                Metadata::with_correlation_id("corr-race").idempotency_key("pg-req-create-1"),
            )
            .await
            .expect("concurrent idempotent execute succeeds")
        }));
    }

    let mut fresh_count = 0usize;
    let mut dedup_count = 0usize;
    let mut first_event_id: Option<String> = None;
    for task in tasks {
        let res = task.await.expect("task join");
        assert_eq!(res.append.new_version, 1);
        let eid = res.append.recorded_events[0].event_id.clone();
        if let Some(ref expected_id) = first_event_id {
            assert_eq!(&eid, expected_id);
        } else {
            first_event_id = Some(eid);
        }
        if res.append.deduplicated {
            dedup_count += 1;
        } else {
            fresh_count += 1;
        }
    }

    assert_eq!(fresh_count, 1, "exactly 1 concurrent request should commit");
    assert_eq!(dedup_count, 4, "4 concurrent retries should deduplicate");
    assert_eq!(
        write_store
            .stream_event_count("order", "ord-pg-idem")
            .await
            .expect("event count"),
        1
    );

    // 2. Post-compaction retry on Complete still deduplicates and writes 0 extra outbox rows.
    let complete_meta =
        Metadata::with_correlation_id("corr-race").idempotency_key("pg-req-complete-1");
    let c1 = handler
        .execute(
            "ord-pg-idem",
            OrderCommand::Complete {
                order_id: "ord-pg-idem".into(),
                receipt_id: "rcpt-pg-idem".into(),
            },
            complete_meta.clone(),
        )
        .await
        .expect("complete");
    assert!(!c1.append.deduplicated);

    handler
        .compact("ord-pg-idem", true)
        .await
        .expect("compact after complete");

    let c2 = handler
        .execute(
            "ord-pg-idem",
            OrderCommand::Complete {
                order_id: "ord-pg-idem".into(),
                receipt_id: "rcpt-pg-idem".into(),
            },
            complete_meta,
        )
        .await
        .expect("post-compaction retry deduplicates");
    assert!(c2.append.deduplicated);
    assert_eq!(
        c2.append.queued_outbox[0].message_id,
        c1.append.queued_outbox[0].message_id
    );
    assert_eq!(
        write_store
            .pending_outbox(10)
            .await
            .expect("pending outbox")
            .len(),
        1
    );

    // 3. Dedicated Read DB #2 per-row `last_global_sequence` guard prevents double-counting!
    let read_store = PgProtoReadStore::<OrderSummaryView>::new(read_pool, "order_summary_guard");
    let applied = read_store
        .apply_at("ord-pg-idem", 10, OrderSummaryView::default, |v| {
            v.item_count += 1;
        })
        .await
        .expect("first apply_at");
    assert!(matches!(applied, ReadApplyOutcome::Applied(ref v) if v.item_count == 1));

    let dup = read_store
        .apply_at("ord-pg-idem", 10, OrderSummaryView::default, |v| {
            v.item_count += 1;
        })
        .await
        .expect("duplicate apply_at");
    assert_eq!(dup, ReadApplyOutcome::SkippedDuplicate);

    let stored = read_store
        .get("ord-pg-idem")
        .await
        .expect("get view")
        .expect("view exists");
    assert_eq!(stored.item_count, 1);

    assert!(
        !read_store
            .upsert_at("ord-pg-idem", 10, &OrderSummaryView::default())
            .await
            .expect("stale upsert_at skipped")
    );
    assert!(
        read_store
            .upsert_at("ord-pg-idem", 11, &OrderSummaryView::default())
            .await
            .expect("newer upsert_at applied")
    );
}

#[tokio::test]
#[ignore = "requires running PostgreSQL Write DB & Read DB #2 (`docker compose up -d`)"]
async fn pg_leader_election_single_leader_failover_and_pruning() {
    let _guard = LIVE_DB_LOCK.lock().await;
    let (write_store, _, _) = connect_and_reset_dbs().await;
    let pool = write_store.pool().clone();

    let lock_name = "test:order-svc:outbox-relay";
    let pod_a = PgLeaderElection::new(pool.clone(), lock_name);
    let pod_b = PgLeaderElection::new(pool.clone(), lock_name);

    // 1. Pod A acquires leadership; Pod B must observe `None` (standby).
    let mut lease_a = pod_a
        .try_acquire()
        .await
        .expect("pod_a try_acquire")
        .expect("pod_a should become leader");
    assert!(lease_a.is_alive().await);

    let attempt_b = pod_b.try_acquire().await.expect("pod_b try_acquire");
    assert!(
        attempt_b.is_none(),
        "second pod must stay standby while leader holds advisory lock"
    );

    // 2. When Pod A releases leadership, Pod B immediately takes over.
    lease_a.release().await.expect("pod_a release");
    let lease_b = pod_b
        .try_acquire()
        .await
        .expect("pod_b try_acquire after failover")
        .expect("pod_b must acquire leadership immediately after failover");
    lease_b.release().await.expect("pod_b release");

    // 3. Verify retention pruning helpers execute cleanly on live PostgreSQL.
    let inbox = PgInboxStore::new(pool);
    inbox
        .mark_processed("prune-group", "msg-1")
        .await
        .expect("mark inbox");
    let pruned_inbox = inbox
        .prune_processed(Duration::ZERO)
        .await
        .expect("prune inbox");
    assert_eq!(pruned_inbox, 1);

    let pruned_outbox = write_store
        .prune_published_outbox(Duration::ZERO)
        .await
        .expect("prune outbox");
    assert_eq!(pruned_outbox, 0);

    let pruned_idem = write_store
        .prune_idempotency_records(Duration::ZERO)
        .await
        .expect("prune idempotency");
    assert_eq!(pruned_idem, 0);
}
