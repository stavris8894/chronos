//! End-to-end test demonstrating:
//! 1. Protobuf-encoded internal events & snapshots
//! 2. Atomic Transactional Outbox for external Kafka integration events
//! 3. Automatic Read-Model Projections & full rebuild/replay
//! 4. Safe terminal-state stream compaction (collapsing history into 1 message)
//! 5. Optimistic concurrency protection

use std::sync::Arc;

use async_trait::async_trait;
use chronos_core::prelude::*;
use chronos_proto::cloudevents::{
    ATTR_CORRELATION_ID, ATTR_DATACONTENTTYPE, ATTR_SUBJECT, PROTOBUF_CONTENT_TYPE, SPEC_VERSION,
    attr_str, decode_data,
};
use chronos_proto::decode_proto;
use chronos_proto::v1::EventEnvelope;
use thiserror::Error;

// ---------------------------------------------------------------------------
// 1. Protobuf Messages (normally generated from .proto files via prost-build)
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

/// External integration event published to Kafka via the Transactional Outbox.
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

/// Protobuf snapshot used both for snapshots and compacted checkpoint messages.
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

// ---------------------------------------------------------------------------
// 2. Write-Side Aggregate
// ---------------------------------------------------------------------------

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
// 3. Automatic Read-Model Projection (Zero-Extra-DB InMemoryReadStore)
// ---------------------------------------------------------------------------

#[derive(Debug, Default, Clone, PartialEq, Eq)]
struct OrderSummaryView {
    order_id: String,
    customer_id: String,
    item_count: u32,
    total_cents: u64,
    completed: bool,
}

struct OrderSummaryProjection {
    read_store: Arc<InMemoryReadStore<String, OrderSummaryView>>,
}

#[async_trait]
impl Projection for OrderSummaryProjection {
    fn name(&self) -> &'static str {
        "order_summary"
    }

    async fn handle_event(&self, envelope: &EventEnvelope) -> Result<(), ChronosError> {
        if envelope.aggregate_type != Order::AGGREGATE_TYPE {
            return Ok(());
        }
        let event: OrderInternalEvent = decode_proto(&envelope.payload)?;
        let order_id = envelope.aggregate_id.clone();

        self.read_store
            .update_or_insert_with(
                order_id.clone(),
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
            .await;

        Ok(())
    }

    async fn handle_compacted_state(&self, envelope: &EventEnvelope) -> Result<(), ChronosError> {
        if envelope.aggregate_type != Order::AGGREGATE_TYPE {
            return Ok(());
        }
        let snap: OrderSnapshot = decode_proto(&envelope.payload)?;
        self.read_store
            .upsert(
                envelope.aggregate_id.clone(),
                OrderSummaryView {
                    order_id: envelope.aggregate_id.clone(),
                    customer_id: snap.customer_id,
                    item_count: snap.item_count,
                    total_cents: snap.total_cents,
                    completed: snap.completed,
                },
            )
            .await;
        Ok(())
    }

    async fn reset(&self) -> Result<(), ChronosError> {
        self.read_store.clear().await;
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// 4. Tests
// ---------------------------------------------------------------------------

#[tokio::test]
#[allow(clippy::too_many_lines)]
async fn full_lifecycle_projection_outbox_and_safe_terminal_compaction() {
    let store = Arc::new(InMemoryEventStore::new());
    let checkpoints = Arc::new(InMemoryCheckpointStore::new());
    let read_store = Arc::new(InMemoryReadStore::<String, OrderSummaryView>::new());

    // Register automatic projection.
    let mut runner = ProjectionRunner::new(Arc::clone(&store), Arc::clone(&checkpoints));
    runner
        .register(Arc::new(OrderSummaryProjection {
            read_store: Arc::clone(&read_store),
        }))
        .await
        .expect("register projection");

    let handler: CommandHandler<Order, _, _> = CommandHandler::new(
        Arc::clone(&store),
        Arc::clone(&checkpoints),
        CompactionPolicy::CompactOnTerminal,
    )
    .with_event_source("/services/order-svc");

    let meta = Metadata::with_correlation_id("corr-order-1");

    // Execute 3 commands -> 3 internal events + 1 external outbox message on completion.
    handler
        .execute(
            "ord-1",
            OrderCommand::Create {
                customer_id: "cust-42".into(),
            },
            meta.clone(),
        )
        .await
        .expect("create order");

    handler
        .execute(
            "ord-1",
            OrderCommand::AddItem {
                sku: "RUST-BOOK".into(),
                price_cents: 4500,
            },
            meta.clone(),
        )
        .await
        .expect("add item");

    let complete_res = handler
        .execute(
            "ord-1",
            OrderCommand::Complete {
                order_id: "ord-1".into(),
                receipt_id: "rcpt-99".into(),
            },
            meta,
        )
        .await
        .expect("complete order");

    // 1. Outbox has the external integration event wrapped in CNCF CloudEvents v1.0.
    let pending_outbox = store.pending_outbox(10).await.expect("pending outbox");
    assert_eq!(pending_outbox.len(), 1);
    assert_eq!(pending_outbox[0].topic, "orders.events.v1");
    assert_eq!(pending_outbox[0].partition_key, "ord-1");
    let ce = pending_outbox[0]
        .event
        .as_ref()
        .expect("outbox contains CloudEvent");
    assert_eq!(ce.id, pending_outbox[0].message_id);
    assert_eq!(ce.source, "/services/order-svc");
    assert_eq!(ce.spec_version, SPEC_VERSION);
    assert_eq!(ce.r#type, "ecommerce.integration.v1.OrderCompleted");
    assert_eq!(attr_str(ce, ATTR_SUBJECT), Some("ord-1"));
    assert_eq!(
        attr_str(ce, ATTR_DATACONTENTTYPE),
        Some(PROTOBUF_CONTENT_TYPE)
    );
    assert_eq!(attr_str(ce, ATTR_CORRELATION_ID), Some("corr-order-1"));
    let decoded_ext: OrderCompletedIntegration =
        decode_data(ce).expect("decode external CloudEvent payload");
    assert_eq!(decoded_ext.total_cents, 4500);

    // 2. Safe compaction guard: because `order_summary` projection hasn't run yet
    // (checkpoint == 0), terminal compaction was automatically deferred so all 3
    // events remain intact for the projection.
    assert!(complete_res.compacted.is_none());
    assert_eq!(store.stream_event_count("order", "ord-1").await, 3);

    // Explicit safe compaction should also refuse until projections catch up.
    let blocked = handler.compact("ord-1", false).await;
    assert!(matches!(
        blocked,
        Err(ChronosError::CompactionBlocked { .. })
    ));

    // 3. Run automatic projection -> Read Model is populated!
    let applied = runner.catch_up(100).await.expect("catch up projections");
    assert_eq!(applied, 3);
    let view = read_store
        .get(&"ord-1".to_owned())
        .await
        .expect("view exists");
    assert_eq!(
        view,
        OrderSummaryView {
            order_id: "ord-1".into(),
            customer_id: "cust-42".into(),
            item_count: 1,
            total_cents: 4500,
            completed: true,
        }
    );

    // 4. Now projections have checkpointed past sequence 3 -> safe compaction succeeds
    // and collapses all 3 events into 1 single compacted checkpoint message!
    let compacted = handler
        .compact("ord-1", false)
        .await
        .expect("safe compaction succeeds");
    assert_eq!(compacted.events_compacted, 3);
    assert_eq!(compacted.compacted_version, 3);
    assert_eq!(store.stream_event_count("order", "ord-1").await, 1);

    // 5. On-demand load (no Read DB needed) restores exact final state from that 1 message!
    let (reloaded, version) = handler.load("ord-1").await.expect("reload compacted order");
    assert_eq!(version, 3);
    assert_eq!(reloaded.customer_id, "cust-42");
    assert_eq!(reloaded.total_cents, 4500);
    assert!(reloaded.completed);
    assert_eq!(reloaded.receipt_id, "rcpt-99");

    // 6. Rebuild Read Model from scratch AFTER compaction -> works in 1 event!
    let replayed = runner
        .rebuild("order_summary", 100)
        .await
        .expect("rebuild from compacted stream");
    assert_eq!(replayed, 1);
    let rebuilt_view = read_store
        .get(&"ord-1".to_owned())
        .await
        .expect("rebuilt view exists");
    assert_eq!(rebuilt_view, view);
}

#[tokio::test]
async fn optimistic_concurrency_rejects_stale_version() {
    let store = Arc::new(InMemoryEventStore::new());

    store
        .append(
            "order",
            "ord-2",
            ExpectedVersion::NoStream,
            vec![NewEvent {
                event_type: "test.v1.Created".into(),
                schema_version: 1,
                payload: bytes::Bytes::from_static(b"v1"),
                metadata: Metadata::default(),
            }],
            vec![],
        )
        .await
        .expect("first write succeeds");

    let conflict = store
        .append(
            "order",
            "ord-2",
            ExpectedVersion::NoStream,
            vec![NewEvent {
                event_type: "test.v1.Duplicate".into(),
                schema_version: 1,
                payload: bytes::Bytes::from_static(b"v2"),
                metadata: Metadata::default(),
            }],
            vec![],
        )
        .await;

    assert!(matches!(
        conflict,
        Err(ChronosError::ConcurrencyConflict {
            expected: 0,
            actual: 1,
            ..
        })
    ));
}

#[tokio::test]
async fn snapshot_every_preserves_history_and_speeds_up_reload() {
    let store = Arc::new(InMemoryEventStore::new());
    let checkpoints = Arc::new(InMemoryCheckpointStore::new());
    let handler: CommandHandler<Order, _, _> = CommandHandler::new(
        Arc::clone(&store),
        Arc::clone(&checkpoints),
        CompactionPolicy::SnapshotEvery(3),
    );
    let meta = Metadata::with_correlation_id("corr-snap");

    handler
        .execute(
            "ord-snap",
            OrderCommand::Create {
                customer_id: "cust-snap".into(),
            },
            meta.clone(),
        )
        .await
        .expect("v1 create");
    handler
        .execute(
            "ord-snap",
            OrderCommand::AddItem {
                sku: "A".into(),
                price_cents: 100,
            },
            meta.clone(),
        )
        .await
        .expect("v2 add");
    handler
        .execute(
            "ord-snap",
            OrderCommand::AddItem {
                sku: "B".into(),
                price_cents: 200,
            },
            meta.clone(),
        )
        .await
        .expect("v3 add triggers snapshot");
    handler
        .execute(
            "ord-snap",
            OrderCommand::AddItem {
                sku: "C".into(),
                price_cents: 300,
            },
            meta,
        )
        .await
        .expect("v4 trailing event after snapshot");

    // Non-destructive: all 4 historical events remain in the store.
    assert_eq!(store.stream_event_count("order", "ord-snap").await, 4);

    // Loading the stream returns snapshot at v3 + only 1 trailing event (v4)!
    let loaded = store
        .load_stream("order", "ord-snap")
        .await
        .expect("load stream");
    assert_eq!(loaded.current_version, 4);
    assert_eq!(loaded.snapshot.as_ref().map(|s| s.version), Some(3));
    assert_eq!(loaded.events.len(), 1);
    assert_eq!(loaded.events[0].aggregate_version, 4);

    // Reconstructed aggregate has exact totals across snapshot + trailing event.
    let (order, version) = handler.load("ord-snap").await.expect("load aggregate");
    assert_eq!(version, 4);
    assert_eq!(order.item_count, 3);
    assert_eq!(order.total_cents, 600);
}

#[tokio::test]
async fn immediate_terminal_compaction_when_no_projections_registered() {
    let store = Arc::new(InMemoryEventStore::new());
    let checkpoints = Arc::new(InMemoryCheckpointStore::new());
    let handler: CommandHandler<Order, _, _> = CommandHandler::new(
        Arc::clone(&store),
        Arc::clone(&checkpoints),
        CompactionPolicy::CompactOnTerminal,
    );
    let meta = Metadata::with_correlation_id("corr-noproj");

    handler
        .execute(
            "ord-solo",
            OrderCommand::Create {
                customer_id: "cust-solo".into(),
            },
            meta.clone(),
        )
        .await
        .expect("create");
    handler
        .execute(
            "ord-solo",
            OrderCommand::AddItem {
                sku: "ITEM-1".into(),
                price_cents: 1200,
            },
            meta.clone(),
        )
        .await
        .expect("add item");

    let res = handler
        .execute(
            "ord-solo",
            OrderCommand::Complete {
                order_id: "ord-solo".into(),
                receipt_id: "rcpt-1".into(),
            },
            meta,
        )
        .await
        .expect("complete");

    // With no projections registered, min_checkpoint() is None so compaction ran immediately!
    let compacted = res.compacted.expect("terminal compaction ran immediately");
    assert_eq!(compacted.events_compacted, 3);
    assert_eq!(compacted.compacted_version, 3);
    assert_eq!(store.stream_event_count("order", "ord-solo").await, 1);

    let (reloaded, version) = handler.load("ord-solo").await.expect("reload");
    assert_eq!(version, 3);
    assert_eq!(reloaded.total_cents, 1200);
    assert!(reloaded.completed);
}

#[tokio::test]
async fn multi_projection_guard_blocks_compaction_until_slowest_catches_up() {
    let store = Arc::new(InMemoryEventStore::new());
    let checkpoints = Arc::new(InMemoryCheckpointStore::new());
    checkpoints
        .register_projection("fast_proj")
        .await
        .expect("register fast");
    checkpoints
        .register_projection("slow_proj")
        .await
        .expect("register slow");

    let handler: CommandHandler<Order, _, _> = CommandHandler::new(
        Arc::clone(&store),
        Arc::clone(&checkpoints),
        CompactionPolicy::Never,
    );
    let meta = Metadata::default();

    handler
        .execute(
            "ord-mp",
            OrderCommand::Create {
                customer_id: "c1".into(),
            },
            meta.clone(),
        )
        .await
        .expect("v1");
    handler
        .execute(
            "ord-mp",
            OrderCommand::AddItem {
                sku: "S1".into(),
                price_cents: 500,
            },
            meta,
        )
        .await
        .expect("v2");

    // Fast projection is caught up (2), slow projection is behind (1) -> min_checkpoint == 1.
    checkpoints
        .set_checkpoint("fast_proj", 2)
        .await
        .expect("set fast");
    checkpoints
        .set_checkpoint("slow_proj", 1)
        .await
        .expect("set slow");

    let blocked = handler.compact("ord-mp", false).await;
    assert!(matches!(
        blocked,
        Err(ChronosError::CompactionBlocked {
            stream_max_sequence: 2,
            min_projection_checkpoint: 1,
            ..
        })
    ));

    // Once slow_proj catches up to 2, safe compaction succeeds.
    checkpoints
        .set_checkpoint("slow_proj", 2)
        .await
        .expect("advance slow");
    let compacted = handler
        .compact("ord-mp", false)
        .await
        .expect("safe compaction succeeds");
    assert_eq!(compacted.events_compacted, 2);

    // Force compaction on another stream bypasses lagging projections when explicitly requested.
    handler
        .execute(
            "ord-force",
            OrderCommand::Create {
                customer_id: "c2".into(),
            },
            Metadata::default(),
        )
        .await
        .expect("create ord-force");
    let forced = handler
        .compact("ord-force", true)
        .await
        .expect("forced compaction succeeds");
    assert_eq!(forced.events_compacted, 1);
}

#[tokio::test]
async fn domain_error_rejects_command_without_persisting_events_or_outbox() {
    let store = Arc::new(InMemoryEventStore::new());
    let checkpoints = Arc::new(InMemoryCheckpointStore::new());
    let handler: CommandHandler<Order, _, _> = CommandHandler::new(
        Arc::clone(&store),
        Arc::clone(&checkpoints),
        CompactionPolicy::Never,
    );

    // Attempting to add an item before creating the order must fail with Domain error.
    let err = handler
        .execute(
            "ord-invalid",
            OrderCommand::AddItem {
                sku: "X".into(),
                price_cents: 100,
            },
            Metadata::default(),
        )
        .await
        .expect_err("must reject AddItem on non-existent order");
    assert!(matches!(err, ChronosError::Domain(_)));

    assert_eq!(store.stream_event_count("order", "ord-invalid").await, 0);
    assert_eq!(store.pending_outbox(10).await.expect("outbox").len(), 0);
}

#[tokio::test]
async fn append_after_compaction_and_zero_extra_db_startup_warmup() {
    let store = Arc::new(InMemoryEventStore::new());
    let checkpoints = Arc::new(InMemoryCheckpointStore::new());
    let handler: CommandHandler<Order, _, _> = CommandHandler::new(
        Arc::clone(&store),
        Arc::clone(&checkpoints),
        CompactionPolicy::Never,
    );
    let meta = Metadata::default();

    handler
        .execute(
            "ord-mix",
            OrderCommand::Create {
                customer_id: "cust-mix".into(),
            },
            meta.clone(),
        )
        .await
        .expect("v1");
    handler
        .execute(
            "ord-mix",
            OrderCommand::AddItem {
                sku: "A".into(),
                price_cents: 1000,
            },
            meta.clone(),
        )
        .await
        .expect("v2");

    // Compact at version 2 (mid-lifecycle), then append version 3 afterward.
    handler.compact("ord-mix", true).await.expect("compact v2");
    handler
        .execute(
            "ord-mix",
            OrderCommand::AddItem {
                sku: "B".into(),
                price_cents: 2500,
            },
            meta,
        )
        .await
        .expect("v3 after compaction");

    // Stream now has 2 records: 1 compacted checkpoint (v2) + 1 normal event (v3).
    assert_eq!(store.stream_event_count("order", "ord-mix").await, 2);
    let (reloaded, version) = handler.load("ord-mix").await.expect("load post-compaction");
    assert_eq!(version, 3);
    assert_eq!(reloaded.item_count, 2);
    assert_eq!(reloaded.total_cents, 3500);

    // Simulate a fresh service restart in Zero-Extra-DB mode warming up an empty InMemoryReadStore.
    let fresh_read_store = Arc::new(InMemoryReadStore::<String, OrderSummaryView>::new());
    let fresh_checkpoints = Arc::new(InMemoryCheckpointStore::new());
    let mut runner = ProjectionRunner::new(Arc::clone(&store), Arc::clone(&fresh_checkpoints));
    runner
        .register(Arc::new(OrderSummaryProjection {
            read_store: Arc::clone(&fresh_read_store),
        }))
        .await
        .expect("register");

    let warmed = runner.catch_up(100).await.expect("warm up read store");
    assert_eq!(warmed, 2);
    let view = fresh_read_store
        .get(&"ord-mix".to_owned())
        .await
        .expect("warmed view exists");
    assert_eq!(view.customer_id, "cust-mix");
    assert_eq!(view.item_count, 2);
    assert_eq!(view.total_cents, 3500);
}

#[tokio::test]
async fn outbox_pagination_and_partial_mark_published() {
    let store = Arc::new(InMemoryEventStore::new());
    let checkpoints = Arc::new(InMemoryCheckpointStore::new());
    let handler: CommandHandler<Order, _, _> = CommandHandler::new(
        Arc::clone(&store),
        Arc::clone(&checkpoints),
        CompactionPolicy::Never,
    );

    for id in ["ord-o1", "ord-o2", "ord-o3"] {
        handler
            .execute(
                id,
                OrderCommand::Create {
                    customer_id: "c".into(),
                },
                Metadata::default(),
            )
            .await
            .expect("create");
        handler
            .execute(
                id,
                OrderCommand::Complete {
                    order_id: id.into(),
                    receipt_id: format!("r-{id}"),
                },
                Metadata::default(),
            )
            .await
            .expect("complete");
    }

    let first_two = store.pending_outbox(2).await.expect("fetch 2");
    assert_eq!(first_two.len(), 2);

    store
        .mark_outbox_published(std::slice::from_ref(&first_two[0].message_id))
        .await
        .expect("mark first published");

    let remaining = store.pending_outbox(10).await.expect("fetch remaining");
    assert_eq!(remaining.len(), 2);
    assert_eq!(remaining[0].partition_key, "ord-o2");
    assert_eq!(remaining[1].partition_key, "ord-o3");
}

#[tokio::test]
async fn write_side_idempotency_deduplicates_retries_and_preserves_outbox() {
    let store = Arc::new(InMemoryEventStore::new());
    let checkpoints = Arc::new(InMemoryCheckpointStore::new());
    let handler: CommandHandler<Order, _, _> = CommandHandler::new(
        Arc::clone(&store),
        Arc::clone(&checkpoints),
        CompactionPolicy::Never,
    );

    let create_meta = Metadata::with_correlation_id("corr-idem-1").idempotency_key("req-create-1");
    let first = handler
        .execute(
            "ord-idem-1",
            OrderCommand::Create {
                customer_id: "cust-1".into(),
            },
            create_meta.clone(),
        )
        .await
        .expect("initial create");
    assert!(!first.append.deduplicated);
    assert_eq!(first.append.new_version, 1);

    // Retrying Create with the same idempotency key succeeds idempotently instead of
    // throwing DomainError("order already exists") or appending a duplicate event.
    let retry = handler
        .execute(
            "ord-idem-1",
            OrderCommand::Create {
                customer_id: "cust-1".into(),
            },
            create_meta,
        )
        .await
        .expect("retried create deduplicated");
    assert!(retry.append.deduplicated);
    assert_eq!(retry.append.new_version, 1);
    assert_eq!(
        retry.append.recorded_events[0].event_id,
        first.append.recorded_events[0].event_id
    );
    assert_eq!(store.stream_event_count("order", "ord-idem-1").await, 1);

    // Completing with an idempotency key also deduplicates external outbox CloudEvents.
    let complete_meta =
        Metadata::with_correlation_id("corr-idem-1").idempotency_key("req-complete-1");
    let c1 = handler
        .execute(
            "ord-idem-1",
            OrderCommand::Complete {
                order_id: "ord-idem-1".into(),
                receipt_id: "rcpt-1".into(),
            },
            complete_meta.clone(),
        )
        .await
        .expect("first complete");
    assert!(!c1.append.deduplicated);

    // Even after compacting the stream to 1 message, retrying Complete still returns the
    // original AppendResult with zero new outbox messages!
    handler.compact("ord-idem-1", true).await.expect("compact");

    let c2 = handler
        .execute(
            "ord-idem-1",
            OrderCommand::Complete {
                order_id: "ord-idem-1".into(),
                receipt_id: "rcpt-1".into(),
            },
            complete_meta,
        )
        .await
        .expect("retried complete after compaction");
    assert!(c2.append.deduplicated);
    assert_eq!(c2.append.new_version, c1.append.new_version);
    assert_eq!(
        c2.append.queued_outbox[0].message_id,
        c1.append.queued_outbox[0].message_id
    );
    assert_eq!(store.pending_outbox(10).await.expect("outbox").len(), 1);
}

#[tokio::test]
async fn read_store_apply_at_skips_duplicate_global_sequence_replays() {
    let read_store = InMemoryReadStore::<String, OrderSummaryView>::new();

    // Sequence 10: increment item_count by 1.
    let r1 = read_store
        .apply_at("ord-1".to_owned(), 10, OrderSummaryView::default, |view| {
            view.item_count += 1;
        })
        .await;
    assert!(matches!(r1, ReadApplyOutcome::Applied(ref v) if v.item_count == 1));

    // Replaying sequence 10 (or an older sequence 9) MUST be skipped — no double-counting!
    let r_dup = read_store
        .apply_at("ord-1".to_owned(), 10, OrderSummaryView::default, |view| {
            view.item_count += 1;
        })
        .await;
    assert_eq!(r_dup, ReadApplyOutcome::SkippedDuplicate);

    let r_old = read_store
        .apply_at("ord-1".to_owned(), 9, OrderSummaryView::default, |view| {
            view.item_count += 1;
        })
        .await;
    assert_eq!(r_old, ReadApplyOutcome::SkippedDuplicate);

    // Sequence 11 advances normally.
    let r2 = read_store
        .apply_at("ord-1".to_owned(), 11, OrderSummaryView::default, |view| {
            view.item_count += 1;
        })
        .await;
    assert!(matches!(r2, ReadApplyOutcome::Applied(ref v) if v.item_count == 2));

    // upsert_at also guards against stale compacted state overwrites.
    assert!(
        !read_store
            .upsert_at("ord-1".to_owned(), 11, OrderSummaryView::default())
            .await
    );
    assert!(
        read_store
            .upsert_at("ord-1".to_owned(), 12, OrderSummaryView::default())
            .await
    );
}

#[derive(Clone, PartialEq, prost::Message)]
struct CustomOrderedEvent {
    #[prost(string, tag = "1")]
    customer_id: String,
    #[prost(bool, tag = "2")]
    use_event_key: bool,
}

impl IntegrationEvent for CustomOrderedEvent {
    fn topic(&self) -> &'static str {
        "custom.orders.v1"
    }

    fn event_type(&self) -> &'static str {
        "test.v1.CustomOrderedEvent"
    }

    fn ordering_key(&self) -> Option<OrderingKey> {
        self.use_event_key
            .then(|| OrderingKey::custom(&self.customer_id))
    }
}

#[derive(Default)]
struct OrderingTestAggregate;

enum OrderingTestCmd {
    Emit {
        customer_id: String,
        use_event_key: bool,
        override_ordering: Option<OrderingKey>,
    },
}

impl Aggregate for OrderingTestAggregate {
    type Command = OrderingTestCmd;
    type Event = OrderInternalEvent;
    type ExternalEvent = CustomOrderedEvent;
    type Snapshot = OrderSnapshot;
    type Error = OrderError;

    const AGGREGATE_TYPE: &'static str = "ordering_test";
    const SNAPSHOT_TYPE: &'static str = "test.v1.OrderSnapshot";

    fn handle(&self, command: Self::Command) -> Result<CommandOutcome<Self>, Self::Error> {
        let OrderingTestCmd::Emit {
            customer_id,
            use_event_key,
            override_ordering,
        } = command;
        let mut outcome = CommandOutcome::internal(vec![OrderInternalEvent {
            kind: Some(order_event::Kind::Created(OrderCreated {
                customer_id: customer_id.clone(),
            })),
        }])
        .with_external(vec![CustomOrderedEvent {
            customer_id,
            use_event_key,
        }]);
        if let Some(ordering) = override_ordering {
            outcome = outcome.with_ordering(ordering);
        }
        Ok(outcome)
    }

    fn apply(&mut self, _event: &Self::Event) {}

    fn to_snapshot(&self) -> Self::Snapshot {
        OrderSnapshot::default()
    }

    fn from_snapshot(_snapshot: Self::Snapshot) -> Self {
        Self
    }
}

#[tokio::test]
#[allow(clippy::too_many_lines)]
async fn ordering_key_precedence_supports_unordered_aggregate_and_custom_keys() {
    use chronos_proto::cloudevents::ATTR_PARTITION_KEY;

    let store = Arc::new(InMemoryEventStore::new());
    let checkpoints = Arc::new(InMemoryCheckpointStore::new());

    // 1. Default CommandHandler -> falls back to AggregateId.
    let default_handler: CommandHandler<OrderingTestAggregate, _, _> = CommandHandler::new(
        Arc::clone(&store),
        Arc::clone(&checkpoints),
        CompactionPolicy::Never,
    );
    let r1 = default_handler
        .execute(
            "agg-1",
            OrderingTestCmd::Emit {
                customer_id: "cust-alice".into(),
                use_event_key: false,
                override_ordering: None,
            },
            Metadata::default(),
        )
        .await
        .expect("default ordering");
    assert_eq!(r1.append.queued_outbox[0].partition_key, "agg-1");
    assert_eq!(
        attr_str(
            r1.append.queued_outbox[0].event.as_ref().expect("ce"),
            ATTR_PARTITION_KEY
        ),
        Some("agg-1")
    );

    // 2. Service opts out of ordering globally via with_default_ordering(Unordered) -> empty key & no partitionkey attr.
    let unordered_handler: CommandHandler<OrderingTestAggregate, _, _> = CommandHandler::new(
        Arc::clone(&store),
        Arc::clone(&checkpoints),
        CompactionPolicy::Never,
    )
    .with_default_ordering(OrderingKey::Unordered);
    let r2 = unordered_handler
        .execute(
            "agg-2",
            OrderingTestCmd::Emit {
                customer_id: "cust-alice".into(),
                use_event_key: false,
                override_ordering: None,
            },
            Metadata::default(),
        )
        .await
        .expect("unordered default");
    assert_eq!(r2.append.queued_outbox[0].partition_key, "");
    assert_eq!(
        attr_str(
            r2.append.queued_outbox[0].event.as_ref().expect("ce"),
            ATTR_PARTITION_KEY
        ),
        None
    );

    // 3. IntegrationEvent::ordering_key() overrides handler default with custom domain ID.
    let r3 = unordered_handler
        .execute(
            "agg-3",
            OrderingTestCmd::Emit {
                customer_id: "cust-alice".into(),
                use_event_key: true,
                override_ordering: None,
            },
            Metadata::default(),
        )
        .await
        .expect("event custom ordering");
    assert_eq!(r3.append.queued_outbox[0].partition_key, "cust-alice");
    assert_eq!(
        attr_str(
            r3.append.queued_outbox[0].event.as_ref().expect("ce"),
            ATTR_PARTITION_KEY
        ),
        Some("cust-alice")
    );

    // 4. CommandOutcome::with_ordering() overrides IntegrationEvent::ordering_key()!
    let r4 = unordered_handler
        .execute(
            "agg-4",
            OrderingTestCmd::Emit {
                customer_id: "cust-alice".into(),
                use_event_key: true,
                override_ordering: Some(OrderingKey::custom("tenant-99")),
            },
            Metadata::default(),
        )
        .await
        .expect("command override custom ordering");
    assert_eq!(r4.append.queued_outbox[0].partition_key, "tenant-99");

    // 5. CommandOutcome::unordered() explicitly opts out even when IntegrationEvent specifies a key.
    let r5 = default_handler
        .execute(
            "agg-5",
            OrderingTestCmd::Emit {
                customer_id: "cust-alice".into(),
                use_event_key: true,
                override_ordering: Some(OrderingKey::Unordered),
            },
            Metadata::default(),
        )
        .await
        .expect("command override unordered");
    assert_eq!(r5.append.queued_outbox[0].partition_key, "");
    assert_eq!(
        attr_str(
            r5.append.queued_outbox[0].event.as_ref().expect("ce"),
            ATTR_PARTITION_KEY
        ),
        None
    );
}
