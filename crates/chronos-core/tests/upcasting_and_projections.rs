//! Integration tests for Event Upcasting (`EventUpcaster`, `UpcasterChain`,
//! `UpcastingEventStore`) and multi-projection `ProjectionManager` (`rebuild`,
//! `rebuild_all`, `lag_report`, and background `spawn`).

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use chronos_core::prelude::*;
use chronos_proto::v1::EventEnvelope;
use chronos_proto::{decode_proto, encode_proto};
use prost::Message;
use tokio::sync::{RwLock, watch};

// --- Synthetic Protobuf messages for v1 -> v2 -> v3 upcasting tests ---

#[derive(Clone, PartialEq, Message)]
struct OrderCreatedV1 {
    #[prost(string, tag = "1")]
    order_id: String,
    #[prost(uint64, tag = "2")]
    total_cents: u64,
}

#[derive(Clone, PartialEq, Message)]
struct OrderCreatedV2 {
    #[prost(string, tag = "1")]
    order_id: String,
    #[prost(uint64, tag = "2")]
    total_cents: u64,
    #[prost(string, tag = "3")]
    currency: String,
}

#[derive(Clone, PartialEq, Message)]
struct OrderCreatedV3 {
    #[prost(string, tag = "1")]
    order_id: String,
    #[prost(uint64, tag = "2")]
    total_cents: u64,
    #[prost(string, tag = "3")]
    currency: String,
    #[prost(string, tag = "4")]
    region: String,
}

impl DomainEvent for OrderCreatedV3 {
    fn event_type(&self) -> &'static str {
        "test.order.v3.OrderCreated"
    }

    fn schema_version(&self) -> u32 {
        3
    }
}

#[derive(Clone, PartialEq, Message)]
struct OrderSnapshot {
    #[prost(string, tag = "1")]
    order_id: String,
    #[prost(uint64, tag = "2")]
    total_cents: u64,
    #[prost(string, tag = "3")]
    currency: String,
    #[prost(string, tag = "4")]
    region: String,
}

#[derive(Default, Debug, Clone)]
struct OrderAggregate {
    order_id: String,
    total_cents: u64,
    currency: String,
    region: String,
}

#[derive(Debug)]
struct CreateOrderCmd {
    order_id: String,
    total_cents: u64,
    currency: String,
    region: String,
}

#[derive(Debug, thiserror::Error)]
#[error("{0}")]
struct TestDomainErr(String);

impl Aggregate for OrderAggregate {
    const AGGREGATE_TYPE: &'static str = "test_order";
    const SNAPSHOT_TYPE: &'static str = "test.order.v3.OrderSnapshot";

    type Command = CreateOrderCmd;
    type Event = OrderCreatedV3;
    type ExternalEvent = NoExternalEvent;
    type Snapshot = OrderSnapshot;
    type Error = TestDomainErr;

    fn handle(&self, cmd: Self::Command) -> Result<CommandOutcome<Self>, Self::Error> {
        Ok(CommandOutcome::internal(vec![OrderCreatedV3 {
            order_id: cmd.order_id,
            total_cents: cmd.total_cents,
            currency: cmd.currency,
            region: cmd.region,
        }]))
    }

    fn apply(&mut self, event: &Self::Event) {
        self.order_id.clone_from(&event.order_id);
        self.total_cents = event.total_cents;
        self.currency.clone_from(&event.currency);
        self.region.clone_from(&event.region);
    }

    fn to_snapshot(&self) -> Self::Snapshot {
        OrderSnapshot {
            order_id: self.order_id.clone(),
            total_cents: self.total_cents,
            currency: self.currency.clone(),
            region: self.region.clone(),
        }
    }

    fn from_snapshot(snapshot: Self::Snapshot) -> Self {
        Self {
            order_id: snapshot.order_id,
            total_cents: snapshot.total_cents,
            currency: snapshot.currency,
            region: snapshot.region,
        }
    }
}

struct V1ToV2Upcaster;

impl EventUpcaster for V1ToV2Upcaster {
    fn source_event_type(&self) -> &'static str {
        "test.order.v1.OrderCreated"
    }

    fn upcast(&self, envelope: EventEnvelope) -> Result<EventEnvelope, ChronosError> {
        let v1: OrderCreatedV1 = decode_proto(&envelope.payload)?;
        let v2 = OrderCreatedV2 {
            order_id: v1.order_id,
            total_cents: v1.total_cents,
            currency: "USD".to_owned(),
        };
        Ok(upgrade_envelope(
            envelope,
            "test.order.v2.OrderCreated",
            2,
            encode_proto(&v2).to_vec(),
        ))
    }
}

struct V2ToV3Upcaster;

impl EventUpcaster for V2ToV3Upcaster {
    fn source_event_type(&self) -> &'static str {
        "test.order.v2.OrderCreated"
    }

    fn source_schema_version(&self) -> Option<u32> {
        Some(2)
    }

    fn upcast(&self, envelope: EventEnvelope) -> Result<EventEnvelope, ChronosError> {
        let v2: OrderCreatedV2 = decode_proto(&envelope.payload)?;
        let v3 = OrderCreatedV3 {
            order_id: v2.order_id,
            total_cents: v2.total_cents,
            currency: v2.currency,
            region: "us-east".to_owned(),
        };
        Ok(upgrade_envelope(
            envelope,
            "test.order.v3.OrderCreated",
            3,
            encode_proto(&v3).to_vec(),
        ))
    }
}

struct SelfLoopUpcaster;

impl EventUpcaster for SelfLoopUpcaster {
    fn source_event_type(&self) -> &'static str {
        "test.loop.Event"
    }

    fn upcast(&self, envelope: EventEnvelope) -> Result<EventEnvelope, ChronosError> {
        Ok(envelope)
    }
}

struct CycleAtoB;
impl EventUpcaster for CycleAtoB {
    fn source_event_type(&self) -> &'static str {
        "test.cycle.A"
    }
    fn upcast(&self, envelope: EventEnvelope) -> Result<EventEnvelope, ChronosError> {
        Ok(upgrade_envelope(envelope, "test.cycle.B", 1, Vec::new()))
    }
}

struct CycleBtoA;
impl EventUpcaster for CycleBtoA {
    fn source_event_type(&self) -> &'static str {
        "test.cycle.B"
    }
    fn upcast(&self, envelope: EventEnvelope) -> Result<EventEnvelope, ChronosError> {
        Ok(upgrade_envelope(envelope, "test.cycle.A", 1, Vec::new()))
    }
}

type SeenLog = Arc<RwLock<Vec<(String, String, u64)>>>;

struct RecordingProjection {
    name: &'static str,
    seen: SeenLog,
}

impl RecordingProjection {
    fn new(name: &'static str) -> (Self, SeenLog) {
        let seen = Arc::new(RwLock::new(Vec::new()));
        (
            Self {
                name,
                seen: Arc::clone(&seen),
            },
            seen,
        )
    }
}

#[async_trait]
impl Projection for RecordingProjection {
    fn name(&self) -> &'static str {
        self.name
    }

    async fn handle_event(&self, envelope: &EventEnvelope) -> Result<(), ChronosError> {
        let ev: OrderCreatedV3 = decode_proto(&envelope.payload)?;
        self.seen
            .write()
            .await
            .push((ev.order_id, ev.region, ev.total_cents));
        Ok(())
    }

    async fn handle_compacted_state(&self, _envelope: &EventEnvelope) -> Result<(), ChronosError> {
        Ok(())
    }

    async fn reset(&self) -> Result<(), ChronosError> {
        self.seen.write().await.clear();
        Ok(())
    }
}

#[tokio::test]
async fn upcaster_chain_upgrades_multi_hop_and_skips_compacted() {
    let chain = UpcasterChain::new()
        .register(V1ToV2Upcaster)
        .register(V2ToV3Upcaster);
    assert_eq!(chain.len(), 2);

    let v1 = OrderCreatedV1 {
        order_id: "ord-1".to_owned(),
        total_cents: 4200,
    };
    let env = EventEnvelope {
        event_id: "e1".to_owned(),
        aggregate_type: "test_order".to_owned(),
        aggregate_id: "ord-1".to_owned(),
        aggregate_version: 1,
        global_sequence: 1,
        event_type: "test.order.v1.OrderCreated".to_owned(),
        schema_version: 1,
        payload: encode_proto(&v1).to_vec(),
        metadata: None,
        occurred_at: None,
        is_compacted: false,
    };

    let upgraded = chain.upcast(env.clone()).expect("upcast v1 -> v3");
    assert_eq!(upgraded.event_type, "test.order.v3.OrderCreated");
    assert_eq!(upgraded.schema_version, 3);
    let v3: OrderCreatedV3 = decode_proto(&upgraded.payload).expect("decode v3");
    assert_eq!(v3.order_id, "ord-1");
    assert_eq!(v3.total_cents, 4200);
    assert_eq!(v3.currency, "USD");
    assert_eq!(v3.region, "us-east");

    // Compacted checkpoint must be passed through untouched
    let mut compacted = env;
    compacted.is_compacted = true;
    let passed = chain.upcast(compacted).expect("compacted passthrough");
    assert_eq!(passed.event_type, "test.order.v1.OrderCreated");
    assert!(passed.is_compacted);
}

#[tokio::test]
async fn upcaster_chain_detects_self_loop_and_cycles() {
    let self_loop = UpcasterChain::new().register(SelfLoopUpcaster);
    let env = EventEnvelope {
        event_type: "test.loop.Event".to_owned(),
        schema_version: 1,
        ..EventEnvelope::default()
    };
    let err = self_loop.upcast(env).expect_err("self-loop must error");
    assert!(matches!(err, ChronosError::Configuration(_)));

    let cycle = UpcasterChain::new().register(CycleAtoB).register(CycleBtoA);
    let env_a = EventEnvelope {
        event_type: "test.cycle.A".to_owned(),
        schema_version: 1,
        ..EventEnvelope::default()
    };
    let err = cycle.upcast(env_a).expect_err("cycle must error");
    assert!(matches!(err, ChronosError::Configuration(_)));
}

#[tokio::test]
async fn upcasting_event_store_and_handler_replay_legacy_v1_events() {
    let raw_store = Arc::new(InMemoryEventStore::new());
    let checkpoints = Arc::new(InMemoryCheckpointStore::new());

    // Persist a legacy v1 event directly into the Write DB
    let v1 = OrderCreatedV1 {
        order_id: "ord-legacy".to_owned(),
        total_cents: 9900,
    };
    raw_store
        .append(
            OrderAggregate::AGGREGATE_TYPE,
            "ord-legacy",
            ExpectedVersion::NoStream,
            vec![NewEvent {
                event_type: "test.order.v1.OrderCreated".to_owned(),
                schema_version: 1,
                payload: encode_proto(&v1),
                metadata: Metadata::with_correlation_id("corr-1"),
            }],
            vec![],
        )
        .await
        .expect("append v1");

    let upcasters = Arc::new(
        UpcasterChain::new()
            .register(V1ToV2Upcaster)
            .register(V2ToV3Upcaster),
    );

    // 1. Via UpcastingEventStore decorator
    let store = Arc::new(UpcastingEventStore::new(
        Arc::clone(&raw_store),
        Arc::clone(&upcasters),
    ));
    let handler = CommandHandler::<OrderAggregate, _, _>::new(
        Arc::clone(&store),
        Arc::clone(&checkpoints),
        CompactionPolicy::Never,
    );
    let (agg, ver) = handler
        .load("ord-legacy")
        .await
        .expect("load via decorator");
    assert_eq!(ver, 1);
    assert_eq!(agg.order_id, "ord-legacy");
    assert_eq!(agg.total_cents, 9900);
    assert_eq!(agg.currency, "USD");
    assert_eq!(agg.region, "us-east");

    // 2. Via CommandHandler::with_upcasters directly on raw store
    let direct_handler = CommandHandler::<OrderAggregate, _, _>::new(
        Arc::clone(&raw_store),
        Arc::clone(&checkpoints),
        CompactionPolicy::Never,
    )
    .with_upcasters(Arc::clone(&upcasters));
    let (agg2, ver2) = direct_handler
        .load("ord-legacy")
        .await
        .expect("load via direct upcasters");
    assert_eq!(ver2, 1);
    assert_eq!(agg2.region, "us-east");
}

#[tokio::test]
async fn projection_manager_multi_projection_lag_rebuild_and_spawn() {
    let store = Arc::new(InMemoryEventStore::new());
    let checkpoints = Arc::new(InMemoryCheckpointStore::new());
    let upcasters = Arc::new(
        UpcasterChain::new()
            .register(V1ToV2Upcaster)
            .register(V2ToV3Upcaster),
    );

    let (proj_a, seen_a) = RecordingProjection::new("order_summary");
    let (proj_b, seen_b) = RecordingProjection::new("revenue_stats");

    let mut manager = ProjectionManager::with_config(
        Arc::clone(&store),
        Arc::clone(&checkpoints),
        ProjectionManagerConfig::default()
            .with_batch_size(50)
            .with_poll_interval(Duration::from_millis(20)),
    )
    .with_upcasters(Arc::clone(&upcasters));

    manager
        .register(Arc::new(proj_a))
        .await
        .expect("register a");
    manager
        .register(Arc::new(proj_b))
        .await
        .expect("register b");

    // Duplicate registration is rejected cleanly
    let (dup, _) = RecordingProjection::new("order_summary");
    let dup_err = manager
        .register(Arc::new(dup))
        .await
        .expect_err("duplicate projection name must fail");
    assert!(matches!(dup_err, ChronosError::Configuration(_)));

    // Append 2 events (one legacy v1, one current v3)
    store
        .append(
            OrderAggregate::AGGREGATE_TYPE,
            "ord-1",
            ExpectedVersion::NoStream,
            vec![NewEvent {
                event_type: "test.order.v1.OrderCreated".to_owned(),
                schema_version: 1,
                payload: encode_proto(&OrderCreatedV1 {
                    order_id: "ord-1".to_owned(),
                    total_cents: 1500,
                }),
                metadata: Metadata::with_correlation_id("c1"),
            }],
            vec![],
        )
        .await
        .expect("append 1");

    store
        .append(
            OrderAggregate::AGGREGATE_TYPE,
            "ord-2",
            ExpectedVersion::NoStream,
            vec![NewEvent {
                event_type: "test.order.v3.OrderCreated".to_owned(),
                schema_version: 3,
                payload: encode_proto(&OrderCreatedV3 {
                    order_id: "ord-2".to_owned(),
                    total_cents: 3000,
                    currency: "EUR".to_owned(),
                    region: "eu-west".to_owned(),
                }),
                metadata: Metadata::with_correlation_id("c2"),
            }],
            vec![],
        )
        .await
        .expect("append 2");

    // Before catch-up: both projections have lag = 2
    let lags = manager.lag_report().await.expect("lag report");
    assert_eq!(lags.len(), 2);
    assert_eq!(lags[0].lag, 2);
    assert_eq!(lags[1].lag, 2);

    // Sync only projection A
    let applied_a = manager
        .sync_projection("order_summary")
        .await
        .expect("sync a");
    assert_eq!(applied_a, 2);
    let lags_mid = manager.lag_report().await.expect("lag mid");
    assert_eq!(lags_mid[0].lag, 0);
    assert_eq!(lags_mid[1].lag, 2);

    // Catch up remaining
    let applied_rest = manager.catch_up().await.expect("catch up");
    assert_eq!(applied_rest, 2);
    assert_eq!(seen_a.read().await.len(), 2);
    assert_eq!(seen_b.read().await.len(), 2);
    assert_eq!(
        seen_a.read().await[0],
        ("ord-1".to_owned(), "us-east".to_owned(), 1500)
    );

    // Rebuild ONLY projection B — A must remain untouched, B replays cleanly
    let replayed_b = manager.rebuild("revenue_stats").await.expect("rebuild b");
    assert_eq!(replayed_b, 2);
    assert_eq!(seen_b.read().await.len(), 2);
    assert_eq!(seen_a.read().await.len(), 2);

    // Rebuild all
    let replayed_all = manager.rebuild_all().await.expect("rebuild all");
    assert_eq!(replayed_all, 4);
}

#[tokio::test]
async fn projection_manager_spawn_catches_up_and_shuts_down_cleanly() {
    let store = Arc::new(InMemoryEventStore::new());
    let checkpoints = Arc::new(InMemoryCheckpointStore::new());
    let (proj_a, seen_a) = RecordingProjection::new("order_summary");
    let (proj_b, seen_b) = RecordingProjection::new("revenue_stats");

    let mut manager = ProjectionManager::with_config(
        Arc::clone(&store),
        Arc::clone(&checkpoints),
        ProjectionManagerConfig::default().with_poll_interval(Duration::from_millis(20)),
    );
    manager
        .register(Arc::new(proj_a))
        .await
        .expect("register a");
    manager
        .register(Arc::new(proj_b))
        .await
        .expect("register b");

    let manager = Arc::new(manager);
    let (tx, rx) = watch::channel(false);
    let handle = Arc::clone(&manager).spawn(rx);

    store
        .append(
            OrderAggregate::AGGREGATE_TYPE,
            "ord-3",
            ExpectedVersion::NoStream,
            vec![NewEvent {
                event_type: "test.order.v3.OrderCreated".to_owned(),
                schema_version: 3,
                payload: encode_proto(&OrderCreatedV3 {
                    order_id: "ord-3".to_owned(),
                    total_cents: 5000,
                    currency: "USD".to_owned(),
                    region: "us-west".to_owned(),
                }),
                metadata: Metadata::with_correlation_id("c3"),
            }],
            vec![],
        )
        .await
        .expect("append 3");

    tokio::time::sleep(Duration::from_millis(80)).await;
    let _ = tx.send(true);
    handle.await.expect("manager shutdown cleanly");

    assert_eq!(seen_a.read().await.len(), 1);
    assert_eq!(seen_b.read().await.len(), 1);
    let final_lags = manager.lag_report().await.expect("final lags");
    assert!(
        final_lags
            .iter()
            .all(|l| l.lag == 0 && l.head_sequence == 1)
    );
}
