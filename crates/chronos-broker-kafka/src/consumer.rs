//! Kafka / Redpanda consumer-group worker wrapping `rdkafka`'s [`StreamConsumer`]
//! with manual offset commits, configurable [`StartOffset`] positioning,
//! in-process multi-worker concurrency, CNCF `CloudEvents` v1.0 decoding, Inbox
//! deduplication, exponential backoff retries, and DLQ routing.

use std::collections::HashSet;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use chronos_core::broker::{
    BrokerPublisher, ConsumerProcessor, DeadLetterRecord, InboxStore, IncomingMessage,
    MessageHandler,
};
use chronos_core::error::ChronosError;
use chronos_proto::cloudevents::CloudEventBuilder;
use chronos_proto::cloudevents::v1::{CloudEvent, cloud_event};
use chronos_proto::{decode_proto, now_timestamp};
use rdkafka::consumer::{CommitMode, Consumer, ConsumerContext, Rebalance, StreamConsumer};
use rdkafka::message::{BorrowedMessage, Message as KafkaMessage};
use rdkafka::{ClientConfig, ClientContext, Offset, TopicPartitionList};
use tokio::sync::watch;
use tokio::task::JoinSet;
use tokio::time::sleep;
use tracing::{debug, error, info, warn};

/// Controls where a [`KafkaConsumerWorker`] begins consuming when it starts.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum StartOffset {
    /// Resume from the consumer group's last committed offset; if no committed
    /// offset exists yet, start from the **end** of the topic (`latest`) so new
    /// services do not accidentally replay years of historical messages. (Default)
    #[default]
    CommittedOrLatest,
    /// Resume from the consumer group's last committed offset; if no committed
    /// offset exists yet, start from the beginning of the topic (`earliest`).
    CommittedOrEarliest,
    /// Force-seek every assigned partition to the **beginning** (`Offset::Beginning`)
    /// on initial assignment, ignoring any previously committed offsets (full replay).
    Earliest,
    /// Force-seek every assigned partition to the **end** (`Offset::End`) on initial
    /// assignment, skipping any backlog and consuming only newly arriving messages.
    Latest,
}

impl StartOffset {
    /// Returns the `librdkafka` `auto.offset.reset` fallback value.
    #[must_use]
    pub const fn auto_offset_reset_str(self) -> &'static str {
        match self {
            Self::CommittedOrEarliest | Self::Earliest => "earliest",
            Self::CommittedOrLatest | Self::Latest => "latest",
        }
    }

    /// Returns the forced seek [`Offset`] if this policy overrides committed offsets.
    #[must_use]
    pub const fn forced_initial_offset(self) -> Option<Offset> {
        match self {
            Self::CommittedOrEarliest | Self::CommittedOrLatest => None,
            Self::Earliest => Some(Offset::Beginning),
            Self::Latest => Some(Offset::End),
        }
    }
}

/// Configuration for [`KafkaConsumerWorker`].
#[derive(Debug, Clone)]
pub struct KafkaConsumerConfig {
    /// Comma-separated Kafka/Redpanda bootstrap servers (e.g., `"localhost:19092"`).
    pub brokers: String,
    /// Kafka consumer group ID (also used as the [`InboxStore`] namespace).
    pub group_id: String,
    /// Topics to subscribe to.
    pub topics: Vec<String>,
    /// Where the consumer should start reading (committed offset, beginning, or end).
    pub start_offset: StartOffset,
    /// Number of independent in-process [`StreamConsumer`] workers to spawn in this
    /// server (defaults to `1`). Each worker joins `group_id` as its own member so
    /// Kafka assigns disjoint partitions, preserving strict per-partition ordering.
    pub workers: usize,
    /// Backoff delay after transient Kafka poll/infrastructure errors.
    pub error_backoff: Duration,
    /// Optional raw `librdkafka` key-value overrides (e.g., SASL/SSL settings).
    pub extra_config: Vec<(String, String)>,
}

impl KafkaConsumerConfig {
    /// Creates a new [`KafkaConsumerConfig`] with `workers = 1` and
    /// [`StartOffset::CommittedOrLatest`].
    #[must_use]
    pub fn new(
        brokers: impl Into<String>,
        group_id: impl Into<String>,
        topics: Vec<String>,
    ) -> Self {
        Self {
            brokers: brokers.into(),
            group_id: group_id.into(),
            topics,
            start_offset: StartOffset::CommittedOrLatest,
            workers: 1,
            error_backoff: Duration::from_millis(500),
            extra_config: Vec::new(),
        }
    }

    /// Sets how the consumer chooses its initial position ([`StartOffset`]).
    #[must_use]
    pub const fn start_offset(mut self, start_offset: StartOffset) -> Self {
        self.start_offset = start_offset;
        self
    }

    /// Sets the number of in-process consumer workers to run concurrently (clamped to `>= 1`).
    ///
    /// Note that Kafka only assigns partitions to at most `P` active consumers per
    /// `group_id` (where `P` is the topic partition count); extra workers stay idle as
    /// hot standbys.
    #[must_use]
    pub fn workers(mut self, workers: usize) -> Self {
        self.workers = workers.max(1);
        self
    }

    /// Convenience helper setting `auto.offset.reset` (`"earliest"` or `"latest"`),
    /// mapping to [`StartOffset::CommittedOrEarliest`] or [`StartOffset::CommittedOrLatest`].
    #[must_use]
    pub fn auto_offset_reset(mut self, policy: impl AsRef<str>) -> Self {
        self.start_offset = if policy.as_ref().eq_ignore_ascii_case("latest") {
            StartOffset::CommittedOrLatest
        } else {
            StartOffset::CommittedOrEarliest
        };
        self
    }

    /// Appends a raw `librdkafka` configuration key-value pair.
    #[must_use]
    pub fn set(mut self, key: impl Into<String>, value: impl Into<String>) -> Self {
        self.extra_config.push((key.into(), value.into()));
        self
    }
}

/// Internal `rdkafka` [`ConsumerContext`] applying forced initial seeks when
/// [`StartOffset::Earliest`] or [`StartOffset::Latest`] is configured.
struct ChronosConsumerContext {
    start_offset: StartOffset,
    initialized_partitions: Mutex<HashSet<(String, i32)>>,
}

impl ChronosConsumerContext {
    fn new(start_offset: StartOffset) -> Self {
        Self {
            start_offset,
            initialized_partitions: Mutex::new(HashSet::new()),
        }
    }
}

impl ClientContext for ChronosConsumerContext {}

impl ConsumerContext for ChronosConsumerContext {
    fn pre_rebalance(
        &self,
        _base_consumer: &rdkafka::consumer::BaseConsumer<Self>,
        rebalance: &Rebalance<'_>,
    ) {
        debug!(?rebalance, "Kafka consumer pre-rebalance");
    }

    fn post_rebalance(
        &self,
        base_consumer: &rdkafka::consumer::BaseConsumer<Self>,
        rebalance: &Rebalance<'_>,
    ) {
        let Some(forced_offset) = self.start_offset.forced_initial_offset() else {
            return;
        };

        if let Rebalance::Assign(tpl) = rebalance {
            let mut initialized = match self.initialized_partitions.lock() {
                Ok(guard) => guard,
                Err(poisoned) => poisoned.into_inner(),
            };

            let mut seek_tpl = TopicPartitionList::new();
            let mut needs_seek = false;

            for elem in tpl.elements() {
                let key = (elem.topic().to_owned(), elem.partition());
                if initialized.insert(key) {
                    if let Err(err) =
                        seek_tpl.add_partition_offset(elem.topic(), elem.partition(), forced_offset)
                    {
                        warn!(
                            topic = elem.topic(),
                            partition = elem.partition(),
                            error = %err,
                            "failed to prepare forced start offset"
                        );
                    } else {
                        needs_seek = true;
                    }
                }
            }

            if needs_seek {
                if let Err(err) = base_consumer.assign(&seek_tpl) {
                    warn!(
                        start_offset = ?self.start_offset,
                        error = %err,
                        "failed to apply forced initial partition offset"
                    );
                } else {
                    info!(
                        start_offset = ?self.start_offset,
                        partitions = seek_tpl.count(),
                        "applied forced initial start offset on assigned partitions"
                    );
                }
            }
        }
    }
}

/// Kafka consumer-group worker (supporting `1..=N` in-process workers) that decodes
/// CNCF `CloudEvents` v1.0 messages, delegates them to [`ConsumerProcessor`] (Inbox
/// dedup + retries + DLQ), and commits Kafka offsets **only** after safe processing
/// or DLQ routing.
pub struct KafkaConsumerWorker<H, I, P> {
    consumers: Vec<Arc<StreamConsumer<ChronosConsumerContext>>>,
    processor: Arc<ConsumerProcessor<H, I, P>>,
    dlq_publisher: Arc<P>,
    dlq_topic_suffix: String,
    topics: Vec<String>,
    start_offset: StartOffset,
    error_backoff: Duration,
}

impl<H, I, P> std::fmt::Debug for KafkaConsumerWorker<H, I, P> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("KafkaConsumerWorker")
            .field("workers", &self.consumers.len())
            .field("topics", &self.topics)
            .field("start_offset", &self.start_offset)
            .field("dlq_topic_suffix", &self.dlq_topic_suffix)
            .field("error_backoff", &self.error_backoff)
            .finish_non_exhaustive()
    }
}

impl<H, I, P> KafkaConsumerWorker<H, I, P>
where
    H: MessageHandler + 'static,
    I: InboxStore + 'static,
    P: BrokerPublisher + 'static,
{
    /// Creates and configures a [`KafkaConsumerWorker`] with `enable.auto.commit = false`
    /// and `config.workers` (at least `1`) underlying [`StreamConsumer`] instances.
    pub fn new(
        config: &KafkaConsumerConfig,
        processor: Arc<ConsumerProcessor<H, I, P>>,
        dlq_publisher: Arc<P>,
        dlq_topic_suffix: impl Into<String>,
    ) -> Result<Self, ChronosError> {
        let worker_count = config.workers.max(1);
        let mut consumers = Vec::with_capacity(worker_count);

        for worker_idx in 0..worker_count {
            let mut client_cfg = ClientConfig::new();
            client_cfg
                .set("bootstrap.servers", &config.brokers)
                .set("group.id", &config.group_id)
                .set("enable.auto.commit", "false")
                .set(
                    "auto.offset.reset",
                    config.start_offset.auto_offset_reset_str(),
                )
                .set("session.timeout.ms", "6000");

            for (key, value) in &config.extra_config {
                client_cfg.set(key, value);
            }

            let consumer: StreamConsumer<ChronosConsumerContext> = client_cfg
                .create_with_context(ChronosConsumerContext::new(config.start_offset))
                .map_err(|err| {
                    ChronosError::Broker(format!(
                        "failed to create Kafka consumer #{worker_idx}: {err}"
                    ))
                })?;
            consumers.push(Arc::new(consumer));
        }

        Ok(Self {
            consumers,
            processor,
            dlq_publisher,
            dlq_topic_suffix: dlq_topic_suffix.into(),
            topics: config.topics.clone(),
            start_offset: config.start_offset,
            error_backoff: config.error_backoff,
        })
    }

    /// Returns the number of configured in-process consumer workers.
    #[must_use]
    pub fn worker_count(&self) -> usize {
        self.consumers.len()
    }

    /// Subscribes all configured consumer workers to the topics and processes incoming
    /// `CloudEvents` concurrently until `shutdown` sends `true` (or the sender is dropped).
    pub async fn run(&self, shutdown: watch::Receiver<bool>) -> Result<(), ChronosError> {
        if self.consumers.len() == 1 {
            return run_single_consumer(
                0,
                Arc::clone(&self.consumers[0]),
                Arc::clone(&self.processor),
                Arc::clone(&self.dlq_publisher),
                self.dlq_topic_suffix.clone(),
                self.topics.clone(),
                self.start_offset,
                self.error_backoff,
                shutdown,
            )
            .await;
        }

        let mut join_set = JoinSet::new();
        for (idx, consumer) in self.consumers.iter().enumerate() {
            let consumer = Arc::clone(consumer);
            let processor = Arc::clone(&self.processor);
            let dlq_publisher = Arc::clone(&self.dlq_publisher);
            let dlq_suffix = self.dlq_topic_suffix.clone();
            let topics = self.topics.clone();
            let start_offset = self.start_offset;
            let error_backoff = self.error_backoff;
            let rx = shutdown.clone();

            join_set.spawn(async move {
                run_single_consumer(
                    idx,
                    consumer,
                    processor,
                    dlq_publisher,
                    dlq_suffix,
                    topics,
                    start_offset,
                    error_backoff,
                    rx,
                )
                .await
            });
        }

        let mut first_err: Option<ChronosError> = None;
        while let Some(joined) = join_set.join_next().await {
            match joined {
                Ok(Ok(())) => {}
                Ok(Err(err)) => {
                    if first_err.is_none() {
                        first_err = Some(err);
                    }
                }
                Err(join_err) => {
                    if first_err.is_none() {
                        first_err = Some(ChronosError::Broker(format!(
                            "Kafka consumer worker task panicked: {join_err}"
                        )));
                    }
                }
            }
        }

        if let Some(err) = first_err {
            return Err(err);
        }
        Ok(())
    }
}

#[allow(clippy::too_many_arguments)]
async fn run_single_consumer<H, I, P>(
    worker_id: usize,
    consumer: Arc<StreamConsumer<ChronosConsumerContext>>,
    processor: Arc<ConsumerProcessor<H, I, P>>,
    dlq_publisher: Arc<P>,
    dlq_topic_suffix: String,
    topics: Vec<String>,
    start_offset: StartOffset,
    error_backoff: Duration,
    mut shutdown: watch::Receiver<bool>,
) -> Result<(), ChronosError>
where
    H: MessageHandler,
    I: InboxStore,
    P: BrokerPublisher,
{
    let topic_refs: Vec<&str> = topics.iter().map(String::as_str).collect();
    consumer.subscribe(&topic_refs).map_err(|err| {
        ChronosError::Broker(format!(
            "worker #{worker_id} failed to subscribe to topics {topic_refs:?}: {err}"
        ))
    })?;

    info!(
        worker_id,
        consumer_group = processor.consumer_group(),
        ?topics,
        ?start_offset,
        "Kafka consumer worker started"
    );

    loop {
        if *shutdown.borrow() {
            break;
        }

        tokio::select! {
            changed = shutdown.changed() => {
                if changed.is_err() || *shutdown.borrow() {
                    break;
                }
            }
            recv_res = consumer.recv() => {
                match recv_res {
                    Ok(msg) => {
                        handle_borrowed_message(
                            &consumer,
                            &processor,
                            &dlq_publisher,
                            &dlq_topic_suffix,
                            &msg,
                        )
                        .await;
                    }
                    Err(err) => {
                        warn!(worker_id, error = %err, "Kafka consumer recv error; backing off");
                        tokio::select! {
                            changed = shutdown.changed() => {
                                if changed.is_err() || *shutdown.borrow() {
                                    break;
                                }
                            }
                            () = sleep(error_backoff) => {}
                        }
                    }
                }
            }
        }
    }

    info!(
        worker_id,
        consumer_group = processor.consumer_group(),
        "Kafka consumer worker stopped cleanly"
    );
    Ok(())
}

async fn handle_borrowed_message<H, I, P>(
    consumer: &StreamConsumer<ChronosConsumerContext>,
    processor: &ConsumerProcessor<H, I, P>,
    dlq_publisher: &P,
    dlq_topic_suffix: &str,
    msg: &BorrowedMessage<'_>,
) where
    H: MessageHandler,
    I: InboxStore,
    P: BrokerPublisher,
{
    let topic = msg.topic().to_owned();
    let partition = msg.partition();
    let offset = msg.offset();
    let key = msg
        .key()
        .map(|bytes| String::from_utf8_lossy(bytes).into_owned());

    let Some(raw_payload) = msg.payload() else {
        warn!(
            topic,
            partition, offset, "skipping empty Kafka tombstone message"
        );
        commit_offset(consumer, msg);
        return;
    };

    let event: CloudEvent = match decode_proto(raw_payload) {
        Ok(ev) => ev,
        Err(decode_err) => {
            // Route undecodable poison-pill bytes straight to DLQ so the partition
            // never stalls indefinitely.
            error!(
                topic,
                partition,
                offset,
                error = %decode_err,
                "failed to decode CloudEvent protobuf; routing poison pill to DLQ"
            );
            let mut fallback_ce = CloudEventBuilder::new(
                format!("kafka:{topic}:{partition}:{offset}"),
                "chronos://kafka-consumer",
                "chronos.v1.UndecodablePayload",
            )
            .time(now_timestamp())
            .build();
            fallback_ce.data = Some(cloud_event::Data::BinaryData(raw_payload.to_vec()));

            let dlq_record = DeadLetterRecord {
                dlq_topic: format!("{topic}{dlq_topic_suffix}"),
                original_topic: topic,
                original_partition: partition,
                original_offset: offset,
                partition_key: key,
                consumer_group: processor.consumer_group().to_owned(),
                error_reason: decode_err.to_string(),
                attempts: 1,
                event: fallback_ce,
            };

            if let Err(dlq_err) = dlq_publisher.publish_dlq(&dlq_record).await {
                error!(
                    error = %dlq_err,
                    "failed to publish poison pill to DLQ; leaving offset uncommitted"
                );
                return;
            }
            commit_offset(consumer, msg);
            return;
        }
    };

    let incoming = IncomingMessage {
        topic,
        partition,
        offset,
        key,
        event,
    };

    match processor.process(&incoming).await {
        Ok(outcome) => {
            debug!(?outcome, offset, "committing Kafka offset after processing");
            commit_offset(consumer, msg);
        }
        Err(err) => {
            error!(
                error = %err,
                topic = incoming.topic,
                partition,
                offset,
                "infrastructure error during message processing; offset NOT committed"
            );
        }
    }
}

fn commit_offset(consumer: &StreamConsumer<ChronosConsumerContext>, msg: &BorrowedMessage<'_>) {
    if let Err(err) = consumer.commit_message(msg, CommitMode::Async) {
        warn!(error = %err, "failed to commit Kafka offset");
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn start_offset_maps_fallback_and_forced_offsets() {
        assert_eq!(
            StartOffset::CommittedOrEarliest.auto_offset_reset_str(),
            "earliest"
        );
        assert_eq!(
            StartOffset::CommittedOrEarliest.forced_initial_offset(),
            None
        );

        assert_eq!(
            StartOffset::CommittedOrLatest.auto_offset_reset_str(),
            "latest"
        );
        assert_eq!(StartOffset::CommittedOrLatest.forced_initial_offset(), None);

        assert_eq!(StartOffset::Earliest.auto_offset_reset_str(), "earliest");
        assert_eq!(
            StartOffset::Earliest.forced_initial_offset(),
            Some(Offset::Beginning)
        );

        assert_eq!(StartOffset::Latest.auto_offset_reset_str(), "latest");
        assert_eq!(
            StartOffset::Latest.forced_initial_offset(),
            Some(Offset::End)
        );
    }

    #[test]
    fn consumer_config_builders_clamp_workers_and_set_start_offset() {
        let default_cfg = KafkaConsumerConfig::new("localhost:19092", "grp", vec!["t".to_owned()]);
        assert_eq!(default_cfg.workers, 1);
        assert_eq!(default_cfg.start_offset, StartOffset::CommittedOrLatest);

        let cfg = default_cfg.workers(0).start_offset(StartOffset::Latest);
        assert_eq!(cfg.workers, 1);
        assert_eq!(cfg.start_offset, StartOffset::Latest);

        let cfg2 = cfg.workers(4).auto_offset_reset("earliest");
        assert_eq!(cfg2.workers, 4);
        assert_eq!(cfg2.start_offset, StartOffset::CommittedOrEarliest);
    }
}
