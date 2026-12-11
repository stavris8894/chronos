//! Integration test verifying the Chronos Quickstart lifecycle:
//! Open -> Deposits -> Idempotent Retry -> Withdraw -> Insufficient Funds ->
//! `SnapshotEvery(5)` -> Zero-Extra-DB `InMemoryReadStore` startup warmup.

use std::sync::Arc;

use bank_account_quickstart::domain::{BankAccount, BankCommand};
use bank_account_quickstart::projection::AccountBalanceProjection;
use bank_account_quickstart::proto::BankAccountState;
use chronos_core::prelude::*;

#[tokio::test]
async fn bank_account_quickstart_snapshots_idempotency_and_zero_extra_db_warmup() {
    let store = Arc::new(InMemoryEventStore::new());
    let checkpoints = Arc::new(InMemoryCheckpointStore::new());
    let views = Arc::new(InMemoryReadStore::<String, BankAccountState>::new());

    let handler = CommandHandler::<BankAccount, _, _>::new(
        Arc::clone(&store),
        Arc::clone(&checkpoints),
        CompactionPolicy::SnapshotEvery(5),
    );

    // 1. Open account with $100.00 (v1)
    let opened = handler
        .execute(
            "acc-1",
            BankCommand::Open {
                account_id: "acc-1".to_owned(),
                owner: "Alice".to_owned(),
                initial_balance_cents: 10_000,
            },
            Metadata::with_correlation_id("c-1").idempotency_key("open-acc-1"),
        )
        .await
        .expect("open account");
    assert_eq!(opened.aggregate.balance_cents, 10_000);
    assert!(!opened.append.deduplicated);

    // 2. Deposit $25.00 twice with the SAME idempotency key -> applied only once (v2)
    let dep_meta = Metadata::with_correlation_id("c-2").idempotency_key("dep-1");
    let first_dep = handler
        .execute(
            "acc-1",
            BankCommand::Deposit {
                amount_cents: 2_500,
            },
            dep_meta.clone(),
        )
        .await
        .expect("first deposit");
    assert_eq!(first_dep.aggregate.balance_cents, 12_500);
    assert!(!first_dep.append.deduplicated);

    let dup_dep = handler
        .execute(
            "acc-1",
            BankCommand::Deposit {
                amount_cents: 2_500,
            },
            dep_meta,
        )
        .await
        .expect("duplicate deposit should deduplicate");
    assert_eq!(dup_dep.aggregate.balance_cents, 12_500);
    assert!(dup_dep.append.deduplicated);

    // 3. Reject overdraft without persisting any event
    let overdraft = handler
        .execute(
            "acc-1",
            BankCommand::Withdraw {
                amount_cents: 50_000,
            },
            Metadata::with_correlation_id("c-3"),
        )
        .await;
    assert!(matches!(overdraft, Err(ChronosError::Domain(_))));

    // 4. Perform 3 more transactions to cross version 5 and trigger `SnapshotEvery(5)`
    for idx in 1..=3 {
        handler
            .execute(
                "acc-1",
                BankCommand::Deposit {
                    amount_cents: 1_000,
                },
                Metadata::with_correlation_id(format!("c-batch-{idx}")),
            )
            .await
            .expect("deposit");
    }

    let stream = store
        .load_stream(BankAccount::AGGREGATE_TYPE, "acc-1")
        .await
        .expect("load stream");
    assert_eq!(stream.current_version, 5);
    assert!(
        stream.snapshot.is_some(),
        "SnapshotEvery(5) must save a non-destructive Protobuf snapshot at version 5"
    );

    // 5. Simulate process restart: warm a brand-new InMemoryReadStore from the EventStore
    let mut runner = ProjectionRunner::new(Arc::clone(&store), Arc::clone(&checkpoints));
    runner
        .register(Arc::new(AccountBalanceProjection::new(Arc::clone(&views))))
        .await
        .expect("register projection");
    let replayed = runner.catch_up(100).await.expect("warm read store");
    assert_eq!(replayed, 5);

    let view = views
        .get(&"acc-1".to_owned())
        .await
        .expect("account view exists");
    assert_eq!(view.owner, "Alice");
    assert_eq!(view.balance_cents, 15_500);
    assert_eq!(view.tx_count, 4);
}
