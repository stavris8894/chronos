//! End-to-end test demonstrating:
//! 1. Protobuf-encoded internal events & snapshots
//! 2. Atomic Transactional Outbox for external Kafka integration events
//! 3. Automatic Read-Model Projections & full rebuild/replay
//! 4. Safe terminal-state stream compaction (collapsing history into 1 message)
//! 5. Optimistic concurrency protection

use std::sync::Arc;

use async_trait::async_trait;
use chronos_core::prelude::*;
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
    Create { customer_id: String },
    AddItem { sku: String, price_cents: u64 },
    Complete { order_id: String, receipt_id: String },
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
    );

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

    // 1. Outbox has the external integration event atomically queued for Kafka.
    let pending_outbox = store.pending_outbox(10).await.expect("pending outbox");
    assert_eq!(pending_outbox.len(), 1);
    assert_eq!(pending_outbox[0].topic, "orders.events.v1");
    assert_eq!(pending_outbox[0].partition_key, "ord-1");
    let decoded_ext: OrderCompletedIntegration =
        decode_proto(&pending_outbox[0].payload).expect("decode external event");
    assert_eq!(decoded_ext.total_cents, 4500);

    // 2. Safe compaction guard: because `order_summary` projection hasn't run yet
    // (checkpoint == 0), terminal compaction was automatically deferred so all 3
    // events remain intact for the projection.
    assert!(complete_res.compacted.is_none());
    assert_eq!(store.stream_event_count("order", "ord-1").await, 3);

    // Explicit safe compaction should also refuse until projections catch up.
    let blocked = handler.compact("ord-1", false).await;
    assert!(matches!(blocked, Err(ChronosError::CompactionBlocked { .. })));

    // 3. Run automatic projection -> Read Model is populated!
    let applied = runner.catch_up(100).await.expect("catch up projections");
    assert_eq!(applied, 3);
    let view = read_store.get(&"ord-1".to_owned()).await.expect("view exists");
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
