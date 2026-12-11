//! Live Redpanda / Kafka integration test exercising:
//! `OutboxRelay` -> `KafkaPublisher` (CNCF `CloudEvents` v1.0) -> Redpanda ->
//! `KafkaConsumerWorker` -> `InboxStore` deduplication -> DLQ routing.
//!
//! Start Redpanda first:
//! ```bash
//! docker compose up -d redpanda
//! cargo test -p chronos-broker-kafka -- --ignored
//! ```

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use chronos_broker_kafka::prelude::*;
use chronos_core::prelude::*;
use chronos_proto::cloudevents::decode_data;
use chronos_proto::encode_proto;
use rdkafka::ClientConfig;
use rdkafka::consumer::{Consumer, StreamConsumer};
use rdkafka::message::{Headers, Message as KafkaMessage};
use tokio::sync::watch;
use uuid::Uuid;

const DEFAULT_BROKERS: &str = "localhost:19092";

#[derive(Clone, PartialEq, prost::Message)]
struct OrderPlacedEvent {
    #[prost(string, tag = "1")]
    order_id: String,
    #[prost(bool, tag = "2")]
    should_fail: bool,
}

struct SelectiveHandler {
    ok_count: AtomicUsize,
}

#[async_trait]
impl MessageHandler for SelectiveHandler {
    async fn handle(&self, message: &IncomingMessage) -> Result<(), HandlerError> {
        let payload: OrderPlacedEvent =
            decode_data(&message.event).map_err(HandlerError::permanent)?;
        if payload.should_fail {
            return Err(HandlerError::permanent("rejected by business rule"));
        }
        self.ok_count.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }
}

#[tokio::test]
#[allow(clippy::too_many_lines)]
#[ignore = "requires running Redpanda / Kafka broker (`docker compose up -d redpanda`)"]
async fn outbox_relay_kafka_consumer_inbox_and_dlq_end_to_end() {
    let brokers =
        std::env::var("CHRONOS_KAFKA_BROKERS").unwrap_or_else(|_| DEFAULT_BROKERS.to_owned());

    let run_id = Uuid::now_v7();
    let topic = format!("chronos.test.orders.{run_id}");
    let dlq_topic = format!("{topic}.dlq");
    let group_id = format!("chronos-test-group-{run_id}");

    let store = Arc::new(InMemoryEventStore::new());
    let publisher = Arc::new(
        KafkaPublisher::new(&KafkaPublisherConfig::new(&brokers)).expect("create KafkaPublisher"),
    );
    let relay = OutboxRelay::new(Arc::clone(&store), Arc::clone(&publisher));

    let good_msg = NewOutboxMessage {
        topic: topic.clone(),
        partition_key: "ord-good".to_owned(),
        source: "/services/order-svc".to_owned(),
        event_type: "ecommerce.integration.v1.OrderPlaced".to_owned(),
        subject: Some("ord-good".to_owned()),
        data_schema: None,
        payload: encode_proto(&OrderPlacedEvent {
            order_id: "ord-good".to_owned(),
            should_fail: false,
        }),
        metadata: Metadata::with_correlation_id("corr-kafka-1"),
    };

    let bad_msg = NewOutboxMessage {
        topic: topic.clone(),
        partition_key: "ord-bad".to_owned(),
        source: "/services/order-svc".to_owned(),
        event_type: "ecommerce.integration.v1.OrderPlaced".to_owned(),
        subject: Some("ord-bad".to_owned()),
        data_schema: None,
        payload: encode_proto(&OrderPlacedEvent {
            order_id: "ord-bad".to_owned(),
            should_fail: true,
        }),
        metadata: Metadata::with_correlation_id("corr-kafka-2"),
    };

    let append_res = store
        .append(
            "order",
            "ord-kafka-batch",
            ExpectedVersion::NoStream,
            vec![],
            vec![good_msg, bad_msg],
        )
        .await
        .expect("enqueue 2 outbox messages");

    // 1. OutboxRelay publishes both CloudEvents to Redpanda.
    assert_eq!(relay.drain().await.expect("relay to Kafka"), 2);

    // Re-publish the first OutboxEnvelope directly to simulate an at-least-once broker duplicate!
    publisher
        .publish(&append_res.queued_outbox[0])
        .await
        .expect("publish duplicate CloudEvent");

    // 2. Start KafkaConsumerWorker with InboxStore + DLQ publisher.
    let handler = Arc::new(SelectiveHandler {
        ok_count: AtomicUsize::new(0),
    });
    let inbox = Arc::new(InMemoryInboxStore::new());
    let processor = Arc::new(ConsumerProcessor::new(
        group_id.clone(),
        Arc::clone(&handler),
        Arc::clone(&inbox),
        Arc::clone(&publisher),
        RetryPolicy {
            max_retries: 1,
            initial_backoff: Duration::from_millis(50),
            max_backoff: Duration::from_millis(100),
            dlq_topic_suffix: ".dlq".to_owned(),
        },
    ));

    let worker = KafkaConsumerWorker::new(
        &KafkaConsumerConfig::new(&brokers, &group_id, vec![topic.clone()]),
        Arc::clone(&processor),
        Arc::clone(&publisher),
        ".dlq",
    )
    .expect("create KafkaConsumerWorker");

    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let worker_handle = tokio::spawn(async move { worker.run(shutdown_rx).await });

    // 3. Consume from the DLQ topic to verify the permanently failed event arrived with diagnostics.
    let dlq_consumer: StreamConsumer = ClientConfig::new()
        .set("bootstrap.servers", &brokers)
        .set("group.id", format!("dlq-verifier-{run_id}"))
        .set("auto.offset.reset", "earliest")
        .create()
        .expect("create DLQ verifier consumer");
    dlq_consumer
        .subscribe(&[dlq_topic.as_str()])
        .expect("subscribe DLQ");

    let dlq_msg = tokio::time::timeout(Duration::from_secs(15), async {
        loop {
            match dlq_consumer.recv().await {
                Ok(msg) => break msg.detach(),
                // Topic is auto-created when the worker publishes the first DLQ record.
                Err(_) => tokio::time::sleep(Duration::from_millis(100)).await,
            }
        }
    })
    .await
    .expect("DLQ message arrived within timeout");

    let headers = dlq_msg.headers().expect("DLQ headers present");
    let mut reason_found = None;
    for header in headers.iter() {
        if header.key == "x-chronos-dlq-reason"
            && let Some(val) = header.value
        {
            reason_found = Some(String::from_utf8_lossy(val).into_owned());
        }
    }
    assert_eq!(
        reason_found.as_deref(),
        Some("rejected by business rule")
    );

    // Wait briefly so duplicate redelivery of `ord-good` also passes through the worker.
    tokio::time::sleep(Duration::from_millis(500)).await;

    // Inbox deduplication guaranteed `ord-good` was processed EXACTLY ONCE despite duplicate delivery!
    assert_eq!(handler.ok_count.load(Ordering::SeqCst), 1);

    shutdown_tx.send(true).expect("shutdown worker");
    worker_handle
        .await
        .expect("worker task joined")
        .expect("worker stopped cleanly");
}
