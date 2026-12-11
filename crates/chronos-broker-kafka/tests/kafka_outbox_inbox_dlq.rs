//! Live Redpanda / Kafka integration test exercising:
//! `OutboxRelay` -> `KafkaPublisher` (CNCF `CloudEvents` v1.0) -> Redpanda ->
//! `KafkaConsumerWorker` -> `InboxStore` deduplication -> DLQ routing.
//!
//! Start Redpanda first:
//! ```bash
//! docker compose up -d redpanda
//! cargo test -p chronos-broker-kafka -- --ignored
//! ```

use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use chronos_broker_kafka::prelude::*;
use chronos_core::prelude::*;
use chronos_proto::cloudevents::{ATTR_PARTITION_KEY, attr_str, decode_data};
use chronos_proto::encode_proto;
use rdkafka::ClientConfig;
use rdkafka::admin::{AdminClient, AdminOptions, NewTopic, TopicReplication};
use rdkafka::client::DefaultClientContext;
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
        &KafkaConsumerConfig::new(&brokers, &group_id, vec![topic.clone()])
            .start_offset(StartOffset::CommittedOrEarliest),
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
    assert_eq!(reason_found.as_deref(), Some("rejected by business rule"));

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

#[derive(Clone, PartialEq, prost::Message)]
struct OrderedTestEvent {
    #[prost(string, tag = "1")]
    customer_id: String,
    #[prost(uint32, tag = "2")]
    seq: u32,
}

#[tokio::test]
#[allow(clippy::too_many_lines)]
#[ignore = "requires running Redpanda / Kafka broker (`docker compose up -d redpanda`)"]
async fn same_ordering_key_routes_to_same_partition_in_strict_order_across_6_partitions() {
    let brokers =
        std::env::var("CHRONOS_KAFKA_BROKERS").unwrap_or_else(|_| DEFAULT_BROKERS.to_owned());

    let run_id = Uuid::now_v7();
    let topic = format!("chronos.test.ordering.{run_id}");

    // 1. Explicitly create a 6-partition topic on Redpanda so partitioning is real.
    let admin: AdminClient<DefaultClientContext> = ClientConfig::new()
        .set("bootstrap.servers", &brokers)
        .create()
        .expect("create Kafka AdminClient");
    let new_topic = NewTopic::new(&topic, 6, TopicReplication::Fixed(1));
    let results = admin
        .create_topics(&[new_topic], &AdminOptions::new())
        .await
        .expect("create 6-partition topic");
    for res in results {
        res.expect("topic created cleanly");
    }

    let store = Arc::new(InMemoryEventStore::new());
    let publisher = Arc::new(
        KafkaPublisher::new(&KafkaPublisherConfig::new(&brokers)).expect("create KafkaPublisher"),
    );
    let relay = OutboxRelay::new(Arc::clone(&store), Arc::clone(&publisher));

    // 2. Enqueue:
    // - 5 messages for `cust-alice` (seq 0..5)
    // - 5 messages for `cust-bob` (seq 0..5)
    // - 10 messages across 10 distinct customer keys (`cust-0`..`cust-9`)
    // - 6 unordered messages (`partition_key = ""` -> NULL Kafka key)
    let mut outbox = Vec::new();
    for seq in 0..5u32 {
        for customer in ["cust-alice", "cust-bob"] {
            outbox.push(NewOutboxMessage {
                topic: topic.clone(),
                partition_key: customer.to_owned(),
                source: "/services/order-svc".to_owned(),
                event_type: "test.v1.OrderedEvent".to_owned(),
                subject: Some(format!("ord-{customer}-{seq}")),
                data_schema: None,
                payload: encode_proto(&OrderedTestEvent {
                    customer_id: customer.to_owned(),
                    seq,
                }),
                metadata: Metadata::with_correlation_id(format!("corr-{customer}-{seq}")),
            });
        }
    }
    for i in 0..10u32 {
        let customer = format!("cust-spread-{i}");
        outbox.push(NewOutboxMessage {
            topic: topic.clone(),
            partition_key: customer.clone(),
            source: "/services/order-svc".to_owned(),
            event_type: "test.v1.OrderedEvent".to_owned(),
            subject: Some(format!("ord-spread-{i}")),
            data_schema: None,
            payload: encode_proto(&OrderedTestEvent {
                customer_id: customer,
                seq: i,
            }),
            metadata: Metadata::with_correlation_id(format!("corr-spread-{i}")),
        });
    }
    for i in 0..6u32 {
        outbox.push(NewOutboxMessage {
            topic: topic.clone(),
            partition_key: String::new(), // OrderingKey::Unordered -> NULL Kafka key
            source: "/services/order-svc".to_owned(),
            event_type: "test.v1.OrderedEvent".to_owned(),
            subject: Some(format!("ord-unordered-{i}")),
            data_schema: None,
            payload: encode_proto(&OrderedTestEvent {
                customer_id: "unordered".to_owned(),
                seq: i,
            }),
            metadata: Metadata::with_correlation_id(format!("corr-unordered-{i}")),
        });
    }

    let expected_total = outbox.len();
    store
        .append(
            "order",
            "ordering-batch",
            ExpectedVersion::NoStream,
            vec![],
            outbox,
        )
        .await
        .expect("enqueue ordering batch");

    assert_eq!(relay.drain().await.expect("relay batch"), expected_total);

    // 3. Consume all messages directly from Redpanda and inspect their actual Kafka partitions & keys!
    let consumer: StreamConsumer = ClientConfig::new()
        .set("bootstrap.servers", &brokers)
        .set("group.id", format!("ordering-verifier-{run_id}"))
        .set("auto.offset.reset", "earliest")
        .create()
        .expect("create verifier consumer");
    consumer
        .subscribe(&[topic.as_str()])
        .expect("subscribe 6-partition topic");

    let mut partitions_by_key: HashMap<String, HashSet<i32>> = HashMap::new();
    let mut seqs_by_key: HashMap<String, Vec<u32>> = HashMap::new();
    let mut spread_partitions: HashSet<i32> = HashSet::new();
    let mut unordered_null_key_count = 0usize;

    let mut received = 0usize;
    tokio::time::timeout(Duration::from_secs(15), async {
        while received < expected_total {
            if let Ok(msg) = consumer.recv().await {
                let partition = msg.partition();
                let kafka_key = msg.key().map(|k| String::from_utf8_lossy(k).into_owned());
                let raw_payload = msg.payload().expect("payload bytes");
                let ce: chronos_proto::cloudevents::v1::CloudEvent =
                    chronos_proto::decode_proto(raw_payload).expect("decode CloudEvent");
                let data: OrderedTestEvent = decode_data(&ce).expect("decode OrderedTestEvent");

                if data.customer_id == "unordered" {
                    // Unordered events MUST have a NULL Kafka key and NO CloudEvents partitionkey!
                    assert!(
                        kafka_key.is_none(),
                        "unordered message should have NULL Kafka key, got {kafka_key:?}"
                    );
                    assert_eq!(attr_str(&ce, ATTR_PARTITION_KEY), None);
                    unordered_null_key_count += 1;
                } else {
                    assert_eq!(kafka_key.as_deref(), Some(data.customer_id.as_str()));
                    assert_eq!(
                        attr_str(&ce, ATTR_PARTITION_KEY),
                        Some(data.customer_id.as_str())
                    );
                    partitions_by_key
                        .entry(data.customer_id.clone())
                        .or_default()
                        .insert(partition);
                    seqs_by_key
                        .entry(data.customer_id.clone())
                        .or_default()
                        .push(data.seq);
                    if data.customer_id.starts_with("cust-spread-") {
                        spread_partitions.insert(partition);
                    }
                }
                received += 1;
            }
        }
    })
    .await
    .expect("received all 26 messages within timeout");

    // 4. Verify invariants:
    // - ALL 5 messages for `cust-alice` went to the EXACT SAME partition, in exact order 0..5!
    assert_eq!(
        partitions_by_key["cust-alice"].len(),
        1,
        "all cust-alice messages must route to exactly 1 partition, got {:?}",
        partitions_by_key["cust-alice"]
    );
    assert_eq!(seqs_by_key["cust-alice"], vec![0, 1, 2, 3, 4]);

    // - ALL 5 messages for `cust-bob` went to the EXACT SAME partition, in exact order 0..5!
    assert_eq!(
        partitions_by_key["cust-bob"].len(),
        1,
        "all cust-bob messages must route to exactly 1 partition, got {:?}",
        partitions_by_key["cust-bob"]
    );
    assert_eq!(seqs_by_key["cust-bob"], vec![0, 1, 2, 3, 4]);

    // - Distinct customer keys hash across multiple partitions (proving multi-partition topic works!).
    assert!(
        spread_partitions.len() > 1,
        "10 distinct keys should spread across multiple partitions of the 6-partition topic, got {spread_partitions:?}"
    );

    // - All 6 unordered messages were delivered with NULL Kafka keys.
    assert_eq!(unordered_null_key_count, 6);
}
