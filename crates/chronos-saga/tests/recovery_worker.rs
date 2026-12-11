//! Integration tests for [`SagaRecoveryWorker`] crash recovery of orphaned
//! `Running` and `Compensating` Sagas.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use chronos_core::prelude::*;
use chronos_proto::encode_proto;
use chronos_saga::prelude::*;
use prost::Message;
use tokio::sync::watch;

#[derive(Clone, PartialEq, Message)]
struct TestCtx {
    #[prost(string, tag = "1")]
    order_id: String,
    #[prost(bool, tag = "2")]
    step_a_done: bool,
    #[prost(bool, tag = "3")]
    step_b_done: bool,
    #[prost(bool, tag = "4")]
    step_a_compensated: bool,
}

struct CountingStep {
    name: &'static str,
    forward_calls: Arc<AtomicUsize>,
    compensate_calls: Arc<AtomicUsize>,
    fail_forward: bool,
}

#[async_trait]
impl SagaStep<TestCtx> for CountingStep {
    fn name(&self) -> &'static str {
        self.name
    }

    async fn execute(&self, ctx: &mut TestCtx, _metadata: &Metadata) -> Result<(), String> {
        self.forward_calls.fetch_add(1, Ordering::SeqCst);
        if self.fail_forward {
            return Err("simulated downstream failure".to_owned());
        }
        if self.name == "step_a" {
            ctx.step_a_done = true;
        } else if self.name == "step_b" {
            ctx.step_b_done = true;
        }
        Ok(())
    }

    async fn compensate(&self, ctx: &mut TestCtx, _metadata: &Metadata) -> Result<(), String> {
        self.compensate_calls.fetch_add(1, Ordering::SeqCst);
        if self.name == "step_a" {
            ctx.step_a_compensated = true;
        }
        Ok(())
    }
}

/// Step that sleeps long enough for a test task to abort it and simulate a mid-flight crash.
struct HangStep;

#[async_trait]
impl SagaStep<TestCtx> for HangStep {
    fn name(&self) -> &'static str {
        "step_b"
    }

    async fn execute(&self, _ctx: &mut TestCtx, _metadata: &Metadata) -> Result<(), String> {
        tokio::time::sleep(Duration::from_secs(60)).await;
        Ok(())
    }

    async fn compensate(&self, _ctx: &mut TestCtx, _metadata: &Metadata) -> Result<(), String> {
        Ok(())
    }
}

#[tokio::test]
async fn recovery_worker_resumes_crashed_running_saga_and_skips_completed_steps() {
    let store = Arc::new(InMemoryEventStore::new());
    let a_fwd = Arc::new(AtomicUsize::new(0));
    let a_comp = Arc::new(AtomicUsize::new(0));
    let b_fwd = Arc::new(AtomicUsize::new(0));
    let b_comp = Arc::new(AtomicUsize::new(0));

    // Start a saga that hangs in step_b, then abort the task to simulate a pod crash!
    let crash_def = Arc::new(
        SagaDefinition::new("checkout_crash_test")
            .step(CountingStep {
                name: "step_a",
                forward_calls: Arc::clone(&a_fwd),
                compensate_calls: Arc::clone(&a_comp),
                fail_forward: false,
            })
            .step(HangStep),
    );
    let runner = SagaRunner::new(Arc::clone(&store));
    let crash_handle = tokio::spawn({
        let def = Arc::clone(&crash_def);
        async move {
            let _ = runner
                .execute(
                    &def,
                    "saga-crash-1",
                    TestCtx {
                        order_id: "ord-1".to_owned(),
                        ..TestCtx::default()
                    },
                    Metadata::with_correlation_id("corr-crash-1"),
                )
                .await;
        }
    });

    // Wait until step_a has executed and persisted, then abort to simulate crash
    tokio::time::sleep(Duration::from_millis(30)).await;
    crash_handle.abort();
    let _ = crash_handle.await;
    assert_eq!(a_fwd.load(Ordering::SeqCst), 1);

    // Real definition with working step_b
    let real_def = Arc::new(
        SagaDefinition::new("checkout_crash_test")
            .step(CountingStep {
                name: "step_a",
                forward_calls: Arc::clone(&a_fwd),
                compensate_calls: Arc::clone(&a_comp),
                fail_forward: false,
            })
            .step(CountingStep {
                name: "step_b",
                forward_calls: Arc::clone(&b_fwd),
                compensate_calls: Arc::clone(&b_comp),
                fail_forward: false,
            }),
    );

    // 1. With a long stale_after, the fresh saga is tracked but NOT resumed yet
    let strict_worker = SagaRecoveryWorker::with_config(
        Arc::clone(&store),
        Arc::clone(&real_def),
        SagaRecoveryConfig::default().with_stale_after(Duration::from_secs(3600)),
    );
    let early = strict_worker.sweep_once().await.expect("early sweep");
    assert_eq!(early.recovered, 0);
    assert_eq!(early.remaining_in_flight, 1);

    // 2. With stale_after = 0, the recovery worker resumes the orphaned saga cleanly
    let worker = SagaRecoveryWorker::with_config(
        Arc::clone(&store),
        Arc::clone(&real_def),
        SagaRecoveryConfig::default().with_stale_after(Duration::ZERO),
    );
    let sweep = worker.sweep_once().await.expect("recovery sweep");
    assert_eq!(sweep.recovered, 1);
    assert_eq!(sweep.remaining_in_flight, 0);

    // step_a was NOT re-executed; step_b ran once and completed the saga!
    assert_eq!(a_fwd.load(Ordering::SeqCst), 1);
    assert_eq!(b_fwd.load(Ordering::SeqCst), 1);

    let final_state = SagaRunner::new(Arc::clone(&store))
        .load_state(&real_def, "saga-crash-1")
        .await
        .expect("load final state")
        .expect("saga exists");
    assert_eq!(final_state.status, SagaStatus::Completed);
    assert!(final_state.context.step_a_done);
    assert!(final_state.context.step_b_done);
}

#[tokio::test]
async fn recovery_worker_spawn_recovers_and_shuts_down_cleanly() {
    let store = Arc::new(InMemoryEventStore::new());
    let a_fwd = Arc::new(AtomicUsize::new(0));
    let a_comp = Arc::new(AtomicUsize::new(0));
    let b_fwd = Arc::new(AtomicUsize::new(0));
    let b_comp = Arc::new(AtomicUsize::new(0));

    // Crash a saga mid-flight
    let crash_def = Arc::new(
        SagaDefinition::new("checkout_spawn_test")
            .step(CountingStep {
                name: "step_a",
                forward_calls: Arc::clone(&a_fwd),
                compensate_calls: Arc::clone(&a_comp),
                fail_forward: false,
            })
            .step(HangStep),
    );
    let runner = SagaRunner::new(Arc::clone(&store));
    let h = tokio::spawn({
        let def = Arc::clone(&crash_def);
        async move {
            let _ = runner
                .execute(
                    &def,
                    "saga-spawn-1",
                    TestCtx {
                        order_id: "ord-spawn".to_owned(),
                        ..TestCtx::default()
                    },
                    Metadata::with_correlation_id("corr-spawn"),
                )
                .await;
        }
    });
    tokio::time::sleep(Duration::from_millis(30)).await;
    h.abort();
    let _ = h.await;

    // Definition where step_b fails -> triggers compensation of step_a on recovery!
    let compensating_def = Arc::new(
        SagaDefinition::new("checkout_spawn_test")
            .step(CountingStep {
                name: "step_a",
                forward_calls: Arc::clone(&a_fwd),
                compensate_calls: Arc::clone(&a_comp),
                fail_forward: false,
            })
            .step(CountingStep {
                name: "step_b",
                forward_calls: Arc::clone(&b_fwd),
                compensate_calls: Arc::clone(&b_comp),
                fail_forward: true,
            }),
    );

    let worker = Arc::new(SagaRecoveryWorker::with_config(
        Arc::clone(&store),
        Arc::clone(&compensating_def),
        SagaRecoveryConfig::default()
            .with_stale_after(Duration::ZERO)
            .with_scan_interval(Duration::from_millis(20)),
    ));

    let (tx, rx) = watch::channel(false);
    let handle = Arc::clone(&worker).spawn(rx);
    tokio::time::sleep(Duration::from_millis(80)).await;
    let _ = tx.send(true);
    handle
        .await
        .expect("task join")
        .expect("clean worker shutdown");

    assert_eq!(a_comp.load(Ordering::SeqCst), 1);
    let final_state = SagaRunner::new(Arc::clone(&store))
        .load_state(&compensating_def, "saga-spawn-1")
        .await
        .expect("load state")
        .expect("exists");
    assert_eq!(final_state.status, SagaStatus::Compensated);
    assert!(final_state.context.step_a_compensated);
    // Avoid unused import warning for encode_proto
    let _ = encode_proto(&final_state.context);
}
