//! Criterion benchmarks for the Chronos CQRS / Event Sourcing engine:
//! - Aggregate full event replay (100 / 500 / 1,000 events) vs. 1-message compacted load
//! - Command execution throughput (internal Protobuf event + CNCF `CloudEvents` v1.0 outbox)
//! - Projection rebuild over 1,000 raw events vs. 100 compacted streams

#![allow(missing_docs)]

use std::hint::black_box;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use async_trait::async_trait;
use chronos_core::prelude::*;
use chronos_proto::decode_proto;
use chronos_proto::v1::EventEnvelope;
use criterion::{BenchmarkId, Criterion, Throughput, criterion_group, criterion_main};
use thiserror::Error;
use tokio::runtime::Runtime;

// ---------------------------------------------------------------------------
// Minimal Domain Model for Benchmarking
// ---------------------------------------------------------------------------

#[derive(Clone, PartialEq, prost::Message)]
struct LedgerEvent {
    #[prost(int64, tag = "1")]
    delta_cents: i64,
}

impl DomainEvent for LedgerEvent {
    fn event_type(&self) -> &'static str {
        "bench.ledger.v1.BalanceAdjusted"
    }
}

#[derive(Clone, PartialEq, prost::Message)]
struct LedgerIntegrationEvent {
    #[prost(string, tag = "1")]
    account_id: String,
    #[prost(int64, tag = "2")]
    balance_cents: i64,
}

impl IntegrationEvent for LedgerIntegrationEvent {
    fn topic(&self) -> &'static str {
        "ledger.events.v1"
    }

    fn event_type(&self) -> &'static str {
        "bench.integration.v1.BalanceChanged"
    }
}

#[derive(Clone, PartialEq, prost::Message)]
struct LedgerSnapshot {
    #[prost(int64, tag = "1")]
    balance_cents: i64,
    #[prost(uint64, tag = "2")]
    tx_count: u64,
}

#[derive(Debug, Default, Clone)]
struct LedgerAccount {
    balance_cents: i64,
    tx_count: u64,
}

enum LedgerCommand {
    Credit {
        amount: i64,
        emit_external: bool,
        account_id: String,
    },
}

#[derive(Debug, Error)]
enum LedgerError {
    #[error("invalid amount")]
    InvalidAmount,
}

impl Aggregate for LedgerAccount {
    type Command = LedgerCommand;
    type Event = LedgerEvent;
    type ExternalEvent = LedgerIntegrationEvent;
    type Snapshot = LedgerSnapshot;
    type Error = LedgerError;

    const AGGREGATE_TYPE: &'static str = "ledger";
    const SNAPSHOT_TYPE: &'static str = "bench.ledger.v1.LedgerSnapshot";

    fn handle(&self, command: Self::Command) -> Result<CommandOutcome<Self>, Self::Error> {
        match command {
            LedgerCommand::Credit {
                amount,
                emit_external,
                account_id,
            } => {
                if amount == 0 {
                    return Err(LedgerError::InvalidAmount);
                }
                let internal = vec![LedgerEvent {
                    delta_cents: amount,
                }];
                if emit_external {
                    let external = vec![LedgerIntegrationEvent {
                        account_id,
                        balance_cents: self.balance_cents + amount,
                    }];
                    Ok(CommandOutcome::internal(internal).with_external(external))
                } else {
                    Ok(CommandOutcome::internal(internal))
                }
            }
        }
    }

    fn apply(&mut self, event: &Self::Event) {
        self.balance_cents += event.delta_cents;
        self.tx_count += 1;
    }

    fn to_snapshot(&self) -> Self::Snapshot {
        LedgerSnapshot {
            balance_cents: self.balance_cents,
            tx_count: self.tx_count,
        }
    }

    fn from_snapshot(s: Self::Snapshot) -> Self {
        Self {
            balance_cents: s.balance_cents,
            tx_count: s.tx_count,
        }
    }
}

#[derive(Debug, Default, Clone)]
struct LedgerView {
    balance_cents: i64,
    tx_count: u64,
}

struct LedgerProjection {
    read_store: Arc<InMemoryReadStore<String, LedgerView>>,
}

#[async_trait]
impl Projection for LedgerProjection {
    fn name(&self) -> &'static str {
        "ledger_view"
    }

    async fn handle_event(&self, envelope: &EventEnvelope) -> Result<(), ChronosError> {
        let ev: LedgerEvent = decode_proto(&envelope.payload)?;
        self.read_store
            .update_or_insert_with(envelope.aggregate_id.clone(), LedgerView::default, |v| {
                v.balance_cents += ev.delta_cents;
                v.tx_count += 1;
            })
            .await;
        Ok(())
    }

    async fn handle_compacted_state(&self, envelope: &EventEnvelope) -> Result<(), ChronosError> {
        let snap: LedgerSnapshot = decode_proto(&envelope.payload)?;
        self.read_store
            .upsert(
                envelope.aggregate_id.clone(),
                LedgerView {
                    balance_cents: snap.balance_cents,
                    tx_count: snap.tx_count,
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

async fn seed_aggregate(
    handler: &CommandHandler<LedgerAccount, InMemoryEventStore, InMemoryCheckpointStore>,
    account_id: &str,
    event_count: usize,
) {
    let meta = Metadata::with_correlation_id("bench-seed");
    for _ in 0..event_count {
        handler
            .execute(
                account_id,
                LedgerCommand::Credit {
                    amount: 100,
                    emit_external: false,
                    account_id: account_id.to_owned(),
                },
                meta.clone(),
            )
            .await
            .expect("seed credit");
    }
}

// ---------------------------------------------------------------------------
// Benchmarks
// ---------------------------------------------------------------------------

fn bench_aggregate_replay_vs_compacted(c: &mut Criterion) {
    let rt = Runtime::new().expect("tokio runtime");
    let mut group = c.benchmark_group("aggregate_load");

    for event_count in [100_usize, 500, 1_000] {
        let store = Arc::new(InMemoryEventStore::new());
        let checkpoints = Arc::new(InMemoryCheckpointStore::new());
        let handler: CommandHandler<LedgerAccount, _, _> = CommandHandler::new(
            Arc::clone(&store),
            Arc::clone(&checkpoints),
            CompactionPolicy::Never,
        );
        rt.block_on(seed_aggregate(&handler, "acct-raw", event_count));

        group.bench_with_input(
            BenchmarkId::new("full_replay_events", event_count),
            &event_count,
            |b, _| {
                b.to_async(&rt)
                    .iter(|| async { black_box(handler.load("acct-raw").await.expect("load")) });
            },
        );
    }

    // Compare against loading a 1,000-event aggregate that has been compacted down to 1 message!
    let compacted_store = Arc::new(InMemoryEventStore::new());
    let compacted_cp = Arc::new(InMemoryCheckpointStore::new());
    let compacted_handler: CommandHandler<LedgerAccount, _, _> = CommandHandler::new(
        Arc::clone(&compacted_store),
        Arc::clone(&compacted_cp),
        CompactionPolicy::Never,
    );
    rt.block_on(async {
        seed_aggregate(&compacted_handler, "acct-compacted", 1_000).await;
        compacted_handler
            .compact("acct-compacted", true)
            .await
            .expect("compact 1000 events");
    });

    group.bench_function("compacted_1_message_after_1000_events", |b| {
        b.to_async(&rt).iter(|| async {
            black_box(
                compacted_handler
                    .load("acct-compacted")
                    .await
                    .expect("load compacted"),
            )
        });
    });

    group.finish();
}

fn bench_command_execute_with_cloudevent_outbox(c: &mut Criterion) {
    let rt = Runtime::new().expect("tokio runtime");
    let store = Arc::new(InMemoryEventStore::new());
    let checkpoints = Arc::new(InMemoryCheckpointStore::new());
    let handler: CommandHandler<LedgerAccount, _, _> = CommandHandler::new(
        Arc::clone(&store),
        Arc::clone(&checkpoints),
        CompactionPolicy::Never,
    )
    .with_event_source("/services/ledger-svc");

    let counter = AtomicU64::new(0);
    let meta = Metadata::with_correlation_id("bench-corr")
        .causation_id("bench-cmd")
        .traceparent("00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01");

    let mut group = c.benchmark_group("command_handler");
    group.throughput(Throughput::Elements(1));
    group.bench_function("execute_new_aggregate_with_cloudevent_outbox", |b| {
        b.to_async(&rt).iter(|| {
            let id = format!("acct-{}", counter.fetch_add(1, Ordering::Relaxed));
            let handler = &handler;
            let meta = meta.clone();
            async move {
                black_box(
                    handler
                        .execute(
                            &id,
                            LedgerCommand::Credit {
                                amount: 250,
                                emit_external: true,
                                account_id: id.clone(),
                            },
                            meta,
                        )
                        .await
                        .expect("execute"),
                )
            }
        });
    });
    group.finish();
}

fn bench_projection_rebuild_raw_vs_compacted(c: &mut Criterion) {
    let rt = Runtime::new().expect("tokio runtime");

    // 100 aggregates x 10 events = 1,000 raw events
    let raw_store = Arc::new(InMemoryEventStore::new());
    let raw_cp = Arc::new(InMemoryCheckpointStore::new());
    let raw_views = Arc::new(InMemoryReadStore::<String, LedgerView>::new());
    let raw_handler: CommandHandler<LedgerAccount, _, _> = CommandHandler::new(
        Arc::clone(&raw_store),
        Arc::clone(&raw_cp),
        CompactionPolicy::Never,
    );

    let mut raw_runner = ProjectionRunner::new(Arc::clone(&raw_store), Arc::clone(&raw_cp));
    rt.block_on(async {
        for i in 0..100_usize {
            seed_aggregate(&raw_handler, &format!("acct-{i}"), 10).await;
        }
        raw_runner
            .register(Arc::new(LedgerProjection {
                read_store: Arc::clone(&raw_views),
            }))
            .await
            .expect("register raw projection");
    });

    // Same 100 aggregates compacted down to 100 checkpoint messages (10x fewer rows!)
    let compacted_store = Arc::new(InMemoryEventStore::new());
    let compacted_cp = Arc::new(InMemoryCheckpointStore::new());
    let compacted_views = Arc::new(InMemoryReadStore::<String, LedgerView>::new());
    let compacted_handler: CommandHandler<LedgerAccount, _, _> = CommandHandler::new(
        Arc::clone(&compacted_store),
        Arc::clone(&compacted_cp),
        CompactionPolicy::Never,
    );

    let mut compacted_runner =
        ProjectionRunner::new(Arc::clone(&compacted_store), Arc::clone(&compacted_cp));
    rt.block_on(async {
        for i in 0..100_usize {
            let id = format!("acct-{i}");
            seed_aggregate(&compacted_handler, &id, 10).await;
            compacted_handler
                .compact(&id, true)
                .await
                .expect("compact stream");
        }
        compacted_runner
            .register(Arc::new(LedgerProjection {
                read_store: Arc::clone(&compacted_views),
            }))
            .await
            .expect("register compacted projection");
    });

    let mut group = c.benchmark_group("projection_rebuild");
    group.throughput(Throughput::Elements(100));

    group.bench_function("100_aggregates_1000_raw_events", |b| {
        b.to_async(&rt).iter(|| async {
            black_box(
                raw_runner
                    .rebuild("ledger_view", 500)
                    .await
                    .expect("rebuild raw"),
            )
        });
    });

    group.bench_function("100_aggregates_compacted_to_100_messages", |b| {
        b.to_async(&rt).iter(|| async {
            black_box(
                compacted_runner
                    .rebuild("ledger_view", 500)
                    .await
                    .expect("rebuild compacted"),
            )
        });
    });

    group.finish();
}

criterion_group!(
    benches,
    bench_aggregate_replay_vs_compacted,
    bench_command_execute_with_cloudevent_outbox,
    bench_projection_rebuild_raw_vs_compacted
);
criterion_main!(benches);
