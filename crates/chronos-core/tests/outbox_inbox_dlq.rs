//! Deterministic offline integration tests for Phase 3 reliability patterns:
//! 1. Transactional Outbox Relay (`relay_once`, `drain`, partial-batch failure recovery, `run` shutdown)
//! 2. Inbox deduplication (idempotent at-least-once consumer processing)
//! 3. Exponential backoff retries (transient failure -> eventual success)
//! 4. Dead Letter Queue (DLQ) routing (exhausted retries + immediate permanent failure)

use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use chronos_core::prelude::*;
use chronos_proto::cloudevents::{CloudEventBuilder, decode_data};
use chronos_proto::encode_proto;
use tokio::sync::watch;

#[derive(Clone, PartialEq, prost::Message)]
struct PaymentRequested {
    #[prost(string, tag = "1")]
    order_id: String,
    #[prost(uint64, tag = "2")]
    amount_cents: u64,
}

fn sample_outbox_msg(order_id: &str, amount_cents: u64) -> NewOutboxMessage {
    let payload = PaymentRequested {
        order_id: order_id.to_owned(),
        amount_cents,
    };
    NewOutboxMessage {
        topic: "payments.commands.v1".to_owned(),
        partition_key: order_id.to_owned(),
        source: "/services/order-svc".to_owned(),
        event_type: "ecommerce.integration.v1.PaymentRequested".to_owned(),
        subject: Some(order_id.to_owned()),
        data_schema: None,
        payload: encode_proto(&payload),
        metadata: Metadata::with_correlation_id(format!("corr-{order_id}")),
    }
}

fn sample_incoming(id: &str, order_id: &str) -> IncomingMessage {
    let payload = PaymentRequested {
        order_id: order_id.to_owned(),
        amount_cents: 4200,
    };
    let event = CloudEventBuilder::new(
        id,
        "/services/order-svc",
        "ecommerce.integration.v1.PaymentRequested",
    )
    .subject(order_id)
    .proto_payload(encode_proto(&payload).to_vec())
    .build();

    IncomingMessage {
        topic: "payments.commands.v1".to_owned(),
        partition: 2,
        offset: 17,
        key: Some(order_id.to_owned()),
        event,
    }
}

// ---------------------------------------------------------------------------
// 1. Outbox Relay Tests
// ---------------------------------------------------------------------------

#[tokio::test]
async fn outbox_relay_drains_and_recovers_cleanly_from_partial_broker_failure() {
    let store = Arc::new(InMemoryEventStore::new());
    let broker = Arc::new(InMemoryBroker::new());

    // Queue 3 external CloudEvents atomically alongside an internal event.
    store
        .append(
            "order",
            "ord-relay-1",
            ExpectedVersion::NoStream,
            vec![NewEvent {
                event_type: "test.v1.Created".into(),
                schema_version: 1,
                payload: Bytes::from_static(b"ok"),
                metadata: Metadata::default(),
            }],
            vec![
                sample_outbox_msg("ord-1", 100),
                sample_outbox_msg("ord-2", 200),
                sample_outbox_msg("ord-3", 300),
            ],
        )
        .await
        .expect("append with 3 outbox messages");

    // Simulate a transient failure on the very first publish call -> nothing marked published yet.
    broker.fail_next_publishes(1).await;

    let relay = OutboxRelay::with_config(
        Arc::clone(&store),
        Arc::clone(&broker),
        OutboxRelayConfig {
            batch_size: 2,
            ..OutboxRelayConfig::default()
        },
    );

    let err = relay
        .relay_once()
        .await
        .expect_err("first attempt fails on simulated broker outage");
    assert!(matches!(err, ChronosError::Broker(_)));
    assert_eq!(broker.published().await.len(), 0);
    assert_eq!(store.pending_outbox(10).await.expect("pending").len(), 3);

    // Next drain recovers and publishes all 3 messages in batches of 2 without duplicates.
    let relayed = relay.drain().await.expect("drain succeeds");
    assert_eq!(relayed, 3);
    assert_eq!(broker.published().await.len(), 3);
    assert_eq!(store.pending_outbox(10).await.expect("pending").len(), 0);

    // Second drain is a no-op.
    assert_eq!(relay.drain().await.expect("idempotent drain"), 0);
}

#[tokio::test]
async fn outbox_relay_background_loop_publishes_and_shuts_down_cleanly() {
    let store = Arc::new(InMemoryEventStore::new());
    let broker = Arc::new(InMemoryBroker::new());

    let relay = Arc::new(OutboxRelay::with_config(
        Arc::clone(&store),
        Arc::clone(&broker),
        OutboxRelayConfig {
            batch_size: 10,
            poll_interval: Duration::from_millis(20),
            error_backoff: Duration::from_millis(20),
        },
    ));

    let (tx, rx) = watch::channel(false);
    let handle = tokio::spawn({
        let relay = Arc::clone(&relay);
        async move { relay.run(rx).await }
    });

    store
        .append(
            "order",
            "ord-bg",
            ExpectedVersion::NoStream,
            vec![],
            vec![sample_outbox_msg("ord-bg", 999)],
        )
        .await
        .expect("enqueue outbox");

    // Wait briefly for the background worker to pick it up.
    for _ in 0..30 {
        if !broker.published().await.is_empty() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    let published = broker.published().await;
    assert_eq!(published.len(), 1);
    let ce = published[0].event.as_ref().expect("CloudEvent");
    let decoded: PaymentRequested = decode_data(ce).expect("decode payload");
    assert_eq!(decoded.amount_cents, 999);

    tx.send(true).expect("signal shutdown");
    handle
        .await
        .expect("worker task joined")
        .expect("worker stopped cleanly");
}

// ---------------------------------------------------------------------------
// 2. Inbox Idempotency, Retries & DLQ Tests
// ---------------------------------------------------------------------------

struct FlakyHandler {
    fail_times: u32,
    permanent: bool,
    invocations: AtomicU32,
}

#[async_trait]
impl MessageHandler for FlakyHandler {
    async fn handle(&self, _message: &IncomingMessage) -> Result<(), HandlerError> {
        let call = self.invocations.fetch_add(1, Ordering::SeqCst) + 1;
        if call <= self.fail_times {
            if self.permanent {
                return Err(HandlerError::permanent("invalid payment payload"));
            }
            return Err(HandlerError::retryable(format!(
                "temporary timeout on attempt {call}"
            )));
        }
        Ok(())
    }
}

#[tokio::test]
async fn inbox_deduplication_skips_duplicate_redeliveries() {
    let handler = Arc::new(FlakyHandler {
        fail_times: 0,
        permanent: false,
        invocations: AtomicU32::new(0),
    });
    let inbox = Arc::new(InMemoryInboxStore::new());
    let dlq = Arc::new(InMemoryBroker::new());

    let processor = ConsumerProcessor::new(
        "payment-svc",
        Arc::clone(&handler),
        Arc::clone(&inbox),
        Arc::clone(&dlq),
        RetryPolicy::default(),
    );

    let msg = sample_incoming("evt-dedup-1", "ord-10");

    // First delivery executes the handler and records in inbox.
    let first = processor.process(&msg).await.expect("first process");
    assert_eq!(first, ProcessingOutcome::Processed { attempts: 1 });
    assert_eq!(handler.invocations.load(Ordering::SeqCst), 1);

    // Duplicate redelivery is skipped immediately without calling the handler again!
    let second = processor.process(&msg).await.expect("duplicate process");
    assert_eq!(second, ProcessingOutcome::DuplicateSkipped);
    assert_eq!(handler.invocations.load(Ordering::SeqCst), 1);
    assert_eq!(dlq.dead_letters().await.len(), 0);
}

#[tokio::test]
async fn transient_errors_retry_with_exponential_backoff_and_succeed() {
    let policy = RetryPolicy {
        max_retries: 3,
        initial_backoff: Duration::from_millis(5),
        max_backoff: Duration::from_millis(50),
        dlq_topic_suffix: ".dlq".to_owned(),
    };
    assert_eq!(policy.backoff_for_retry(0), Duration::from_millis(5));
    assert_eq!(policy.backoff_for_retry(1), Duration::from_millis(10));
    assert_eq!(policy.backoff_for_retry(2), Duration::from_millis(20));
    assert_eq!(policy.backoff_for_retry(10), Duration::from_millis(50));

    // Fails twice transiently, succeeds on attempt 3.
    let handler = Arc::new(FlakyHandler {
        fail_times: 2,
        permanent: false,
        invocations: AtomicU32::new(0),
    });
    let inbox = Arc::new(InMemoryInboxStore::new());
    let dlq = Arc::new(InMemoryBroker::new());

    let processor = ConsumerProcessor::new(
        "payment-svc",
        Arc::clone(&handler),
        Arc::clone(&inbox),
        Arc::clone(&dlq),
        policy,
    );

    let msg = sample_incoming("evt-retry-ok", "ord-11");
    let outcome = processor
        .process(&msg)
        .await
        .expect("succeeds on attempt 3");
    assert_eq!(outcome, ProcessingOutcome::Processed { attempts: 3 });
    assert_eq!(handler.invocations.load(Ordering::SeqCst), 3);
    assert_eq!(dlq.dead_letters().await.len(), 0);
    assert!(
        inbox
            .has_processed("payment-svc", "evt-retry-ok")
            .await
            .expect("inbox check")
    );
}

#[tokio::test]
async fn exhausted_retries_route_message_to_dlq_and_record_inbox() {
    let handler = Arc::new(FlakyHandler {
        fail_times: 10,
        permanent: false,
        invocations: AtomicU32::new(0),
    });
    let inbox = Arc::new(InMemoryInboxStore::new());
    let dlq = Arc::new(InMemoryBroker::new());

    let processor = ConsumerProcessor::new(
        "payment-svc",
        Arc::clone(&handler),
        Arc::clone(&inbox),
        Arc::clone(&dlq),
        RetryPolicy {
            max_retries: 2,
            initial_backoff: Duration::from_millis(2),
            max_backoff: Duration::from_millis(10),
            dlq_topic_suffix: ".dlq".to_owned(),
        },
    );

    let msg = sample_incoming("evt-dlq-exhausted", "ord-12");
    let outcome = processor.process(&msg).await.expect("routed to DLQ");
    assert_eq!(
        outcome,
        ProcessingOutcome::DeadLettered {
            dlq_topic: "payments.commands.v1.dlq".to_owned(),
            attempts: 3,
        }
    );

    let dead = dlq.dead_letters().await;
    assert_eq!(dead.len(), 1);
    assert_eq!(dead[0].dlq_topic, "payments.commands.v1.dlq");
    assert_eq!(dead[0].original_topic, "payments.commands.v1");
    assert_eq!(dead[0].original_partition, 2);
    assert_eq!(dead[0].original_offset, 17);
    assert_eq!(dead[0].consumer_group, "payment-svc");
    assert_eq!(dead[0].attempts, 3);
    assert_eq!(dead[0].event.id, "evt-dlq-exhausted");
}

#[tokio::test]
async fn permanent_handler_error_routes_immediately_to_dlq_without_retrying() {
    let handler = Arc::new(FlakyHandler {
        fail_times: 10,
        permanent: true,
        invocations: AtomicU32::new(0),
    });
    let inbox = Arc::new(InMemoryInboxStore::new());
    let dlq = Arc::new(InMemoryBroker::new());

    let processor = ConsumerProcessor::new(
        "payment-svc",
        Arc::clone(&handler),
        Arc::clone(&inbox),
        Arc::clone(&dlq),
        RetryPolicy {
            max_retries: 5,
            initial_backoff: Duration::from_secs(60),
            max_backoff: Duration::from_secs(60),
            dlq_topic_suffix: ".dlq".to_owned(),
        },
    );

    let msg = sample_incoming("evt-perm-fail", "ord-13");
    let outcome = processor.process(&msg).await.expect("routed immediately");
    assert_eq!(
        outcome,
        ProcessingOutcome::DeadLettered {
            dlq_topic: "payments.commands.v1.dlq".to_owned(),
            attempts: 1,
        }
    );
    assert_eq!(handler.invocations.load(Ordering::SeqCst), 1);
    assert_eq!(
        dlq.dead_letters().await[0].error_reason,
        "invalid payment payload"
    );
}
