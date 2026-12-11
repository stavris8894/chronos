//! Integration tests for `chronos-saga`:
//! - Happy path multi-step checkout Saga
//! - Forward step failure -> reverse-order compensation
//! - Per-step timeout -> automatic compensation
//! - Compensation failure -> `SagaOutcome::CompensationFailed` (`SagaStatus::Failed`)
//! - Crash recovery via `SagaRunner::resume()` (skips already-completed steps!)
//! - Duplicate start rejection via optimistic concurrency (`ExpectedVersion::NoStream`)
//! - Live PostgreSQL persisted Saga test (`#[ignore]`)

use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use chronos_core::prelude::*;
use chronos_saga::prelude::*;
use tokio::sync::Mutex;

#[derive(Clone, PartialEq, prost::Message)]
struct CheckoutContext {
    #[prost(string, tag = "1")]
    order_id: String,
    #[prost(string, tag = "2")]
    reservation_id: String,
    #[prost(string, tag = "3")]
    payment_id: String,
    #[prost(bool, tag = "4")]
    confirmed: bool,
}

struct RecordingStep {
    name: &'static str,
    log: Arc<Mutex<Vec<String>>>,
    exec_count: Arc<AtomicU32>,
    fail_execute: Option<String>,
    fail_compensate: Option<String>,
    delay: Option<Duration>,
    timeout: Option<Duration>,
}

impl RecordingStep {
    fn ok(name: &'static str, log: Arc<Mutex<Vec<String>>>) -> Self {
        Self {
            name,
            log,
            exec_count: Arc::new(AtomicU32::new(0)),
            fail_execute: None,
            fail_compensate: None,
            delay: None,
            timeout: None,
        }
    }

    fn with_exec_counter(mut self, counter: Arc<AtomicU32>) -> Self {
        self.exec_count = counter;
        self
    }

    fn failing_forward(mut self, reason: &str) -> Self {
        self.fail_execute = Some(reason.to_owned());
        self
    }

    fn failing_compensate(mut self, reason: &str) -> Self {
        self.fail_compensate = Some(reason.to_owned());
        self
    }

    fn with_delay_and_timeout(mut self, delay: Duration, timeout: Duration) -> Self {
        self.delay = Some(delay);
        self.timeout = Some(timeout);
        self
    }
}

#[async_trait]
impl SagaStep<CheckoutContext> for RecordingStep {
    fn name(&self) -> &'static str {
        self.name
    }

    fn timeout(&self) -> Option<Duration> {
        self.timeout
    }

    async fn execute(&self, ctx: &mut CheckoutContext, _meta: &Metadata) -> Result<(), String> {
        self.exec_count.fetch_add(1, Ordering::SeqCst);
        if let Some(d) = self.delay {
            tokio::time::sleep(d).await;
        }
        self.log.lock().await.push(format!("exec:{}", self.name));
        if let Some(reason) = &self.fail_execute {
            return Err(reason.clone());
        }
        match self.name {
            "reserve_inventory" => ctx.reservation_id = format!("res-{}", ctx.order_id),
            "charge_payment" => ctx.payment_id = format!("pay-{}", ctx.order_id),
            "confirm_order" => ctx.confirmed = true,
            _ => {}
        }
        Ok(())
    }

    async fn compensate(&self, ctx: &mut CheckoutContext, _meta: &Metadata) -> Result<(), String> {
        self.log.lock().await.push(format!("comp:{}", self.name));
        if let Some(reason) = &self.fail_compensate {
            return Err(reason.clone());
        }
        match self.name {
            "reserve_inventory" => ctx.reservation_id.clear(),
            "charge_payment" => ctx.payment_id.clear(),
            "confirm_order" => ctx.confirmed = false,
            _ => {}
        }
        Ok(())
    }
}

#[tokio::test]
async fn saga_happy_path_persists_all_steps_and_completes() {
    let store = Arc::new(InMemoryEventStore::new());
    let runner = SagaRunner::new(Arc::clone(&store));
    let log = Arc::new(Mutex::new(Vec::new()));

    let saga = SagaDefinition::<CheckoutContext>::new("checkout")
        .step(RecordingStep::ok("reserve_inventory", Arc::clone(&log)))
        .step(RecordingStep::ok("charge_payment", Arc::clone(&log)))
        .step(RecordingStep::ok("confirm_order", Arc::clone(&log)));

    let outcome = runner
        .execute(
            &saga,
            "saga-ok-1",
            CheckoutContext {
                order_id: "ord-1".into(),
                ..CheckoutContext::default()
            },
            Metadata::with_correlation_id("corr-saga-1"),
        )
        .await
        .expect("saga executes");

    assert_eq!(
        outcome,
        SagaOutcome::Completed {
            saga_id: "saga-ok-1".into(),
            context: CheckoutContext {
                order_id: "ord-1".into(),
                reservation_id: "res-ord-1".into(),
                payment_id: "pay-ord-1".into(),
                confirmed: true,
            },
            completed_steps: vec![
                "reserve_inventory".into(),
                "charge_payment".into(),
                "confirm_order".into(),
            ],
        }
    );

    let state = runner
        .load_state(&saga, "saga-ok-1")
        .await
        .expect("load state")
        .expect("state exists");
    assert_eq!(state.status, SagaStatus::Completed);
    assert_eq!(state.version, 5); // Started + 3 StepSucceeded + Completed

    // Duplicate start with the same saga_id must fail fast with ConcurrencyConflict.
    let dup = runner
        .execute(
            &saga,
            "saga-ok-1",
            CheckoutContext::default(),
            Metadata::default(),
        )
        .await;
    assert!(matches!(dup, Err(ChronosError::ConcurrencyConflict { .. })));
}

#[tokio::test]
async fn saga_failure_runs_compensations_in_strict_reverse_order() {
    let store = Arc::new(InMemoryEventStore::new());
    let runner = SagaRunner::new(Arc::clone(&store));
    let log = Arc::new(Mutex::new(Vec::new()));

    let saga = SagaDefinition::<CheckoutContext>::new("checkout")
        .step(RecordingStep::ok("reserve_inventory", Arc::clone(&log)))
        .step(RecordingStep::ok("charge_payment", Arc::clone(&log)))
        .step(
            RecordingStep::ok("confirm_order", Arc::clone(&log))
                .failing_forward("order service rejected confirmation"),
        );

    let outcome = runner
        .execute(
            &saga,
            "saga-rollback-1",
            CheckoutContext {
                order_id: "ord-2".into(),
                ..CheckoutContext::default()
            },
            Metadata::with_correlation_id("corr-saga-2"),
        )
        .await
        .expect("saga rolls back cleanly");

    assert_eq!(
        outcome,
        SagaOutcome::Compensated {
            saga_id: "saga-rollback-1".into(),
            context: CheckoutContext {
                order_id: "ord-2".into(),
                reservation_id: String::new(),
                payment_id: String::new(),
                confirmed: false,
            },
            failed_step: "confirm_order".into(),
            failure_reason: "order service rejected confirmation".into(),
            compensated_steps: vec!["charge_payment".into(), "reserve_inventory".into()],
        }
    );

    // Verify strict execution + reverse rollback trace.
    assert_eq!(
        *log.lock().await,
        vec![
            "exec:reserve_inventory",
            "exec:charge_payment",
            "exec:confirm_order",
            "comp:charge_payment",
            "comp:reserve_inventory",
        ]
    );

    let state = runner
        .load_state(&saga, "saga-rollback-1")
        .await
        .expect("load state")
        .expect("exists");
    assert_eq!(state.status, SagaStatus::Compensated);
}

#[tokio::test]
async fn saga_step_timeout_triggers_automatic_compensation() {
    let store = Arc::new(InMemoryEventStore::new());
    let runner = SagaRunner::new(Arc::clone(&store));
    let log = Arc::new(Mutex::new(Vec::new()));

    let saga = SagaDefinition::<CheckoutContext>::new("checkout")
        .step(RecordingStep::ok("reserve_inventory", Arc::clone(&log)))
        .step(
            RecordingStep::ok("charge_payment", Arc::clone(&log))
                .with_delay_and_timeout(Duration::from_millis(200), Duration::from_millis(25)),
        );

    let outcome = runner
        .execute(
            &saga,
            "saga-timeout-1",
            CheckoutContext {
                order_id: "ord-timeout".into(),
                ..CheckoutContext::default()
            },
            Metadata::default(),
        )
        .await
        .expect("timed-out saga compensates");

    match outcome {
        SagaOutcome::Compensated {
            failed_step,
            failure_reason,
            compensated_steps,
            ..
        } => {
            assert_eq!(failed_step, "charge_payment");
            assert!(failure_reason.contains("timed out"));
            assert_eq!(compensated_steps, vec!["reserve_inventory"]);
        }
        other => panic!("expected Compensated, got {other:?}"),
    }
}

#[tokio::test]
async fn saga_compensation_failure_records_failed_state_for_operator_intervention() {
    let store = Arc::new(InMemoryEventStore::new());
    let runner = SagaRunner::new(Arc::clone(&store));
    let log = Arc::new(Mutex::new(Vec::new()));

    let saga = SagaDefinition::<CheckoutContext>::new("checkout")
        .step(
            RecordingStep::ok("reserve_inventory", Arc::clone(&log))
                .failing_compensate("warehouse offline"),
        )
        .step(
            RecordingStep::ok("charge_payment", Arc::clone(&log))
                .failing_forward("insufficient funds"),
        );

    let outcome = runner
        .execute(
            &saga,
            "saga-comp-fail-1",
            CheckoutContext {
                order_id: "ord-3".into(),
                ..CheckoutContext::default()
            },
            Metadata::default(),
        )
        .await
        .expect("returns CompensationFailed outcome");

    assert!(matches!(
        outcome,
        SagaOutcome::CompensationFailed {
            ref failed_step,
            ref compensation_step,
            ref compensation_error,
            ..
        } if failed_step == "charge_payment"
            && compensation_step == "reserve_inventory"
            && compensation_error == "warehouse offline"
    ));

    let state = runner
        .load_state(&saga, "saga-comp-fail-1")
        .await
        .expect("load state")
        .expect("exists");
    assert_eq!(state.status, SagaStatus::Failed);
}

#[tokio::test]
async fn saga_resume_recovers_after_crash_without_re_executing_completed_steps() {
    let store = Arc::new(InMemoryEventStore::new());
    let runner = SagaRunner::new(Arc::clone(&store));
    let log = Arc::new(Mutex::new(Vec::new()));
    let step1_runs = Arc::new(AtomicU32::new(0));

    // Phase A: Run a 1-step partial definition to simulate a crash right after step 1 succeeds
    // (before step 2 and step 3 existed/ran — wait: a 1-step definition emits Completed, so
    // instead we simulate a mid-flight interruption by cancelling a slow step 2 via `tokio::select!`).
    let slow_saga = SagaDefinition::<CheckoutContext>::new("checkout")
        .step(
            RecordingStep::ok("reserve_inventory", Arc::clone(&log))
                .with_exec_counter(Arc::clone(&step1_runs)),
        )
        .step(
            RecordingStep::ok("charge_payment", Arc::clone(&log))
                .with_delay_and_timeout(Duration::from_secs(10), Duration::from_secs(30)),
        )
        .step(RecordingStep::ok("confirm_order", Arc::clone(&log)));

    // Simulate process crash after 40ms (step 1 has persisted StepSucceeded, step 2 is still in flight).
    let _ = tokio::time::timeout(
        Duration::from_millis(40),
        runner.execute(
            &slow_saga,
            "saga-crash-1",
            CheckoutContext {
                order_id: "ord-crash".into(),
                ..CheckoutContext::default()
            },
            Metadata::with_correlation_id("corr-crash"),
        ),
    )
    .await;

    assert_eq!(step1_runs.load(Ordering::SeqCst), 1);
    let mid_state = runner
        .load_state(&slow_saga, "saga-crash-1")
        .await
        .expect("load mid-crash state")
        .expect("persisted before crash");
    assert_eq!(mid_state.status, SagaStatus::Running);
    assert_eq!(mid_state.completed_steps, vec!["reserve_inventory"]);
    assert_eq!(mid_state.context.reservation_id, "res-ord-crash");

    // Phase B: Service restarts and calls `runner.resume()` with the healthy definition!
    let recovered_saga = SagaDefinition::<CheckoutContext>::new("checkout")
        .step(
            RecordingStep::ok("reserve_inventory", Arc::clone(&log))
                .with_exec_counter(Arc::clone(&step1_runs)),
        )
        .step(RecordingStep::ok("charge_payment", Arc::clone(&log)))
        .step(RecordingStep::ok("confirm_order", Arc::clone(&log)));

    let outcome = runner
        .resume(
            &recovered_saga,
            "saga-crash-1",
            Metadata::with_correlation_id("corr-crash"),
        )
        .await
        .expect("resume completes saga");

    // Step 1 was NOT re-executed; steps 2 & 3 finished cleanly using the persisted context!
    assert_eq!(step1_runs.load(Ordering::SeqCst), 1);
    assert_eq!(
        outcome,
        SagaOutcome::Completed {
            saga_id: "saga-crash-1".into(),
            context: CheckoutContext {
                order_id: "ord-crash".into(),
                reservation_id: "res-ord-crash".into(),
                payment_id: "pay-ord-crash".into(),
                confirmed: true,
            },
            completed_steps: vec![
                "reserve_inventory".into(),
                "charge_payment".into(),
                "confirm_order".into(),
            ],
        }
    );

    // Calling resume() again on a completed Saga is idempotent.
    let idempotent = runner
        .resume(&recovered_saga, "saga-crash-1", Metadata::default())
        .await
        .expect("idempotent resume");
    assert_eq!(idempotent, outcome);
}

struct KeyCaptureStep {
    name: &'static str,
    fail: bool,
    seen_keys: Arc<Mutex<Vec<String>>>,
}

#[async_trait]
impl SagaStep<CheckoutContext> for KeyCaptureStep {
    fn name(&self) -> &'static str {
        self.name
    }

    async fn execute(&self, _ctx: &mut CheckoutContext, metadata: &Metadata) -> Result<(), String> {
        self.seen_keys.lock().await.push(format!(
            "exec:{}={}",
            self.name,
            metadata.idempotency_key.as_deref().unwrap_or("")
        ));
        if self.fail {
            return Err("boom".to_owned());
        }
        Ok(())
    }

    async fn compensate(
        &self,
        _ctx: &mut CheckoutContext,
        metadata: &Metadata,
    ) -> Result<(), String> {
        self.seen_keys.lock().await.push(format!(
            "comp:{}={}",
            self.name,
            metadata.idempotency_key.as_deref().unwrap_or("")
        ));
        Ok(())
    }
}

#[tokio::test]
async fn saga_derives_deterministic_step_idempotency_keys_and_execute_or_resume_is_idempotent() {
    let store = Arc::new(InMemoryEventStore::new());
    let runner = SagaRunner::new(Arc::clone(&store));
    let seen_keys = Arc::new(Mutex::new(Vec::new()));

    let saga = SagaDefinition::<CheckoutContext>::new("checkout")
        .step(KeyCaptureStep {
            name: "reserve_inventory",
            fail: false,
            seen_keys: Arc::clone(&seen_keys),
        })
        .step(KeyCaptureStep {
            name: "charge_payment",
            fail: true,
            seen_keys: Arc::clone(&seen_keys),
        });

    // Even when the caller passes an outer idempotency_key on Metadata, internal Saga
    // journal events still append cleanly and each step receives its deterministic key.
    let meta = Metadata::with_correlation_id("corr-saga-idem").idempotency_key("caller-req-1");
    let first = runner
        .execute_or_resume(
            &saga,
            "saga-idem-1",
            CheckoutContext {
                order_id: "ord-idem".into(),
                ..CheckoutContext::default()
            },
            meta.clone(),
        )
        .await
        .expect("first execute_or_resume");
    assert!(matches!(first, SagaOutcome::Compensated { .. }));

    assert_eq!(
        *seen_keys.lock().await,
        vec![
            "exec:reserve_inventory=saga:saga-idem-1:step:reserve_inventory",
            "exec:charge_payment=saga:saga-idem-1:step:charge_payment",
            "comp:reserve_inventory=saga:saga-idem-1:comp:reserve_inventory",
        ]
    );

    // Calling execute_or_resume a second time returns the exact persisted outcome
    // WITHOUT re-executing any forward or compensation step!
    let retry = runner
        .execute_or_resume(
            &saga,
            "saga-idem-1",
            CheckoutContext {
                order_id: "ord-idem".into(),
                ..CheckoutContext::default()
            },
            meta,
        )
        .await
        .expect("second execute_or_resume");
    assert_eq!(retry, first);
    assert_eq!(seen_keys.lock().await.len(), 3);
}

#[tokio::test]
#[ignore = "requires running PostgreSQL (`docker compose up -d postgres`)"]
async fn saga_persists_and_rolls_back_in_live_postgresql() {
    use chronos_store_pg::PgEventStore;
    use sqlx::postgres::PgPoolOptions;

    let write_url = std::env::var("CHRONOS_WRITE_DB_URL").unwrap_or_else(|_| {
        "postgres://chronos:chronos_dev_password@localhost:5432/chronos_write".to_owned()
    });
    let pool = PgPoolOptions::new()
        .max_connections(5)
        .connect(&write_url)
        .await
        .expect("connect to PostgreSQL Write DB");
    let store = Arc::new(PgEventStore::new(pool));
    store.reset_schema().await.expect("reset write schema");

    let runner = SagaRunner::new(Arc::clone(&store));
    let log = Arc::new(Mutex::new(Vec::new()));

    let saga = SagaDefinition::<CheckoutContext>::new("pg_checkout")
        .step(RecordingStep::ok("reserve_inventory", Arc::clone(&log)))
        .step(
            RecordingStep::ok("charge_payment", Arc::clone(&log)).failing_forward("card declined"),
        );

    let outcome = runner
        .execute(
            &saga,
            "saga-pg-1",
            CheckoutContext {
                order_id: "ord-pg".into(),
                ..CheckoutContext::default()
            },
            Metadata::with_correlation_id("corr-pg-saga"),
        )
        .await
        .expect("pg saga executes and rolls back");

    assert!(matches!(outcome, SagaOutcome::Compensated { .. }));

    let persisted = runner
        .load_state(&saga, "saga-pg-1")
        .await
        .expect("reload from Postgres")
        .expect("persisted state exists");
    assert_eq!(persisted.status, SagaStatus::Compensated);
    assert_eq!(persisted.compensated_steps, vec!["reserve_inventory"]);
}
