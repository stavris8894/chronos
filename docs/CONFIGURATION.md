# Chronos Configuration Reference

Complete reference of all configuration structs, policy enums, default values, and available options across every **Chronos** library crate.

---

## 1. `chronos-core`

### `CommandHandler` Builder Options

| Option / Builder | Type | Default | Description |
| :--- | :--- | :--- | :--- |
| `with_compaction_policy(policy)` | `CompactionPolicy` | `CompactionPolicy::Never` | Controls automatic snapshotting and terminal stream compaction. |
| `with_event_source(source)` | `String` | `"chronos://default"` | CNCF CloudEvents `source` URI stamped on outgoing integration events. |
| `with_default_ordering(key)` | `OrderingKey` | `OrderingKey::AggregateId` | Default external broker partition-key strategy when neither the command nor event overrides it. |
| `with_upcasters(chain)` | `Arc<UpcasterChain>` | `None` | Optional event upcasting chain applied to historical events during aggregate stream replay. |

### `CompactionPolicy` (Enum)

| Variant | Default | Behavior |
| :--- | :---: | :--- |
| `CompactionPolicy::Never` | **Default** | Never automatically snapshot or compact (manual `EventStore::compact()` still available). |
| `CompactionPolicy::SnapshotEvery(n)` | — | Writes a non-destructive Protobuf snapshot every `n` aggregate versions (`version % n == 0`). Full event history is preserved. |
| `CompactionPolicy::CompactOnTerminal` | — | When `aggregate.is_terminal()` becomes `true`, collapses the stream down to **1 checkpoint message** — guarded by `CheckpointStore::min_checkpoint()` so unread projections never lose events (falls back to a non-destructive snapshot if projections lag). |
| `CompactionPolicy::SnapshotEveryAndCompactOnTerminal(n)` | — | Combines periodic non-destructive snapshots every `n` versions with safe terminal-state compaction. |

### `OrderingKey` (Enum)

Controls Kafka / broker partition routing and CNCF CloudEvents `partitionkey` (`ce_partitionkey`).

**Precedence (highest to lowest):**
1. Per-command override (`CommandOutcome::with_ordering(...)` / `CommandOutcome::unordered()`)
2. Per-event default (`IntegrationEvent::ordering_key()`)
3. Handler default (`CommandHandler::with_default_ordering(...)`)

| Variant | Default | Kafka Record Key | Behavior |
| :--- | :---: | :--- | :--- |
| `OrderingKey::AggregateId` | **Default** | `aggregate_id` | Strict FIFO ordering per aggregate instance. |
| `OrderingKey::Custom(String)` | — | Custom key (e.g., `customer_id`, `tenant_id`) | Strict FIFO ordering per custom business entity across partitions. |
| `OrderingKey::Unordered` | — | `NULL` (omitted) | Maximum throughput / round-robin distribution across all topic partitions (avoids hot-spotting when ordering is not required). |

### `OutboxRelayConfig`

| Field | Type | Default | Description |
| :--- | :--- | :--- | :--- |
| `batch_size` | `usize` | `100` | Maximum unpublished outbox rows fetched and relayed per batch. |
| `poll_interval` | `Duration` | `250ms` | Sleep interval when no pending outbox rows remain. |
| `error_backoff` | `Duration` | `1s` | Backoff delay after a transient store or broker failure. |

### `RetryPolicy` (Consumer Retries & DLQ)

| Field | Type | Default | Description |
| :--- | :--- | :--- | :--- |
| `max_retries` | `u32` | `3` | Maximum retry attempts after the initial attempt fails (`3` = up to `4` total attempts). Only `HandlerError::Retryable` is retried; `HandlerError::Permanent` routes to DLQ immediately. |
| `initial_backoff` | `Duration` | `200ms` | Delay before the first retry (`initial_backoff * 2^retry_index`, capped at `max_backoff`). |
| `max_backoff` | `Duration` | `10s` | Maximum exponential backoff cap between retries. |
| `dlq_topic_suffix` | `String` | `".dlq"` | Suffix appended to the original topic to build the DLQ topic name (e.g., `orders.events.v1` -> `orders.events.v1.dlq`). |

### `ExpectedVersion` (Optimistic Concurrency Control)

| Variant | Behavior |
| :--- | :--- |
| `ExpectedVersion::NoStream` | Append succeeds only if the stream does not exist yet (version `0`). |
| `ExpectedVersion::Exact(v)` | Append succeeds only if the current stream version equals `v`; otherwise returns `ChronosError::ConcurrencyConflict`. |
| `ExpectedVersion::Any` | Disables optimistic version check (always appends at the latest version). |

### `ProjectionManagerConfig`

Coordinates multiple independent `Projection`s with background polling, graceful shutdown, `rebuild(name)` / `rebuild_all()`, and `lag_report()`.

| Field / Builder | Type | Default | Description |
| :--- | :--- | :--- | :--- |
| `batch_size` / `.with_batch_size(n)` | `usize` | `100` | Maximum events fetched per `sync_once`, `catch_up`, and `rebuild` batch. |
| `poll_interval` / `.with_poll_interval(d)` | `Duration` | `200ms` | Polling interval for `ProjectionManager::run` / `spawn`. |
| `error_backoff` / `.with_error_backoff(d)` | `Duration` | `500ms` | Backoff delay after transient projection sync errors before retrying. |
| `ProjectionManager::with_upcasters(chain)` | `Arc<UpcasterChain>` | `None` | Optional event upcasting chain applied to historical events before dispatching to projections. |

### `UpcasterChain` & `UpcastingEventStore`

Zero-migration schema evolution for immutable append-only event logs (`v1 -> v2 -> v3` chaining with built-in cycle detection; compacted checkpoints pass through untouched).

| Type / Method | Behavior |
| :--- | :--- |
| `UpcasterChain::new().register(u)` | Registers an `EventUpcaster` matching `source_event_type()` (and optional `source_schema_version()`). |
| `UpcastingEventStore::new(store, chain)` | Store-wide `EventStore` decorator that transparently upcasts events on `load_stream` and `read_all_from` for all handlers and projections. |
| `upgrade_envelope(env, type, ver, payload)` | Helper for `EventUpcaster::upcast` that updates event type, schema version, and payload while preserving sequence numbers and metadata. |

---

## 2. `chronos-store-pg`

### `PgEventStoreConfig`

| Field | Type | Default | Description |
| :--- | :--- | :--- | :--- |
| `notify_channel` | `Option<String>` | `Some("chronos_events")` | PostgreSQL `NOTIFY` channel fired inside the `append()` ACID transaction to wake up `PgProjectionWorker`s. Set to `None` to disable `pg_notify`. |

### `PgProjectionWorkerConfig`

| Field | Type | Default | Description |
| :--- | :--- | :--- | :--- |
| `notify_channel` | `String` | `"chronos_events"` | PostgreSQL channel to `LISTEN` on (must match `PgEventStoreConfig::notify_channel`). |
| `batch_size` | `usize` | `100` | Maximum events fetched per `ProjectionRunner::catch_up` batch. |
| `poll_interval` | `Duration` | `2s` | Fallback polling interval in case a `NOTIFY` is missed during a reconnect. |
| `error_backoff` | `Duration` | `500ms` | Backoff delay after transient listener or projection errors. |
| `leader_lock_name` | `Option<String>` | `None` | Optional PostgreSQL advisory lock name (`with_leader_election("...")`) so only 1 pod projects into a shared Read DB #2 at a time (automatic failover). Leave `None` for per-pod `InMemoryReadStore` caches — enabling it with a process-local `InMemoryCheckpointStore` returns `ChronosError::Configuration` at startup. |

### `PgLeaderElectionConfig`

Used by `PgLeaderElection` (`pg_try_advisory_lock`) to run singleton background workers (`OutboxRelay`, `PgProjectionWorker`, pruning tasks) across `N` identical Kubernetes pods.

| Field | Type | Default | Description |
| :--- | :--- | :--- | :--- |
| `retry_interval` | `Duration` | `2s` | How often standby pods poll to acquire leadership. |
| `heartbeat_interval` | `Duration` | `5s` | How often the active leader validates its PostgreSQL advisory-lock session (`SELECT 1`). On disconnect, the leader steps down and PostgreSQL automatically releases the lock. |

### Retention & Table Pruning Methods

| Method | Table | Parameter | Behavior |
| :--- | :--- | :--- | :--- |
| `PgEventStore::prune_published_outbox(older_than)` | `chronos_outbox` | `Duration` | Deletes rows where `published_at IS NOT NULL` and older than `older_than` (unpublished rows are never deleted). |
| `PgEventStore::prune_idempotency_records(older_than)` | `chronos_idempotency` | `Duration` | Deletes write-side deduplication records older than `older_than`. |
| `PgInboxStore::prune_processed(older_than)` | `chronos_inbox` | `Duration` | Deletes processed consumer inbox records older than `older_than`. |

### `PgMaintenanceConfig` (`PgMaintenanceWorker`)

Periodically runs the retention pruning methods above in the background (with `PgLeaderElection` enabled by default so `N` identical pods run a single leader with automatic failover).

| Field / Builder | Type | Default | Description |
| :--- | :--- | :--- | :--- |
| `interval` / `.with_interval(d)` | `Duration` | `1h` | How frequently pruning passes run. |
| `outbox_retention` / `.with_outbox_retention(opt)` | `Option<Duration>` | `Some(7d)` | Retention window for published `chronos_outbox` rows (`None` disables). |
| `idempotency_retention` / `.with_idempotency_retention(opt)` | `Option<Duration>` | `Some(7d)` | Retention window for `chronos_idempotency` rows (`None` disables). |
| `inbox_retention` / `.with_inbox_retention(opt)` | `Option<Duration>` | `Some(7d)` | Retention window for `chronos_inbox` rows when a `PgInboxStore` is attached (`None` disables). |
| `leader_lock_name` / `.with_leader_election(...)` / `.without_leader_election()` | `Option<String>` | `Some("chronos-pg-maintenance")` | Advisory-lock name for single-leader execution across replicas. |

---

## 3. `chronos-broker-kafka`

### `KafkaPublisherConfig`

Built-in `librdkafka` defaults applied automatically (can be overridden via `.set(k, v)`):
- `enable.idempotence = true`
- `acks = all`

| Field / Builder | Type | Default | Description |
| :--- | :--- | :--- | :--- |
| `brokers` | `String` | *(required)* | Comma-separated Kafka / Redpanda bootstrap servers (e.g., `"localhost:19092"`). |
| `client_id` / `.client_id(...)` | `String` | `"chronos-producer"` | Kafka `client.id` for broker-side observability. |
| `delivery_timeout` / `.delivery_timeout(...)` | `Duration` | `5s` | Maximum time to wait for broker delivery acknowledgment per message. |
| `extra_config` / `.set(k, v)` | `Vec<(String, String)>` | `[]` | Raw `librdkafka` key-value overrides (e.g., `security.protocol`, SASL/SSL credentials, compression). |

### `KafkaConsumerConfig`

Built-in `librdkafka` defaults applied automatically (can be overridden via `.set(k, v)`):
- `enable.auto.commit = false` (offsets are committed **only** after successful handling or DLQ publish)
- `session.timeout.ms = 6000`

| Field / Builder | Type | Default | Description |
| :--- | :--- | :--- | :--- |
| `brokers` | `String` | *(required)* | Comma-separated Kafka / Redpanda bootstrap servers. |
| `group_id` | `String` | *(required)* | Kafka consumer group ID (also used as the `InboxStore` namespace). |
| `topics` | `Vec<String>` | *(required)* | List of topics to subscribe to. |
| `start_offset` / `.start_offset(...)` | `StartOffset` | `StartOffset::CommittedOrLatest` | Controls initial offset positioning (see `StartOffset` table below). |
| `workers` / `.workers(n)` | `usize` | `1` *(clamped `>= 1`)* | Number of independent in-process `StreamConsumer` workers spawned in this server. Each worker joins `group_id` as its own member so Kafka assigns disjoint partitions (preserving strict per-partition FIFO ordering). |
| `error_backoff` | `Duration` | `500ms` | Backoff delay after transient Kafka poll/infrastructure errors. |
| `extra_config` / `.set(k, v)` | `Vec<(String, String)>` | `[]` | Raw `librdkafka` key-value overrides (e.g., SASL/SSL, `max.poll.interval.ms`). |

### `StartOffset` (Enum)

| Variant | Default | `auto.offset.reset` | Forced Initial Seek | Behavior |
| :--- | :---: | :--- | :--- | :--- |
| `StartOffset::CommittedOrLatest` | **Default** | `"latest"` | None | Resumes from the group's last committed offset; if brand-new (no committed offset), starts at the **end** of the topic so new services do not accidentally replay years of historical messages. |
| `StartOffset::CommittedOrEarliest` | — | `"earliest"` | None | Resumes from the group's last committed offset; if brand-new, starts from offset `0` (beginning of topic). |
| `StartOffset::Earliest` | — | `"earliest"` | `Offset::Beginning` | Force-seeks all assigned partitions to offset `0` on initial startup, ignoring previously committed offsets (full replay). |
| `StartOffset::Latest` | — | `"latest"` | `Offset::End` | Force-seeks all assigned partitions to the tail on initial startup, skipping any backlog and consuming only new messages. |

---

## 4. `chronos-grpc`

### Propagated gRPC Metadata Headers

Propagated automatically via `ServerMetadataInterceptor`, `ClientMetadataInterceptor`, and `with_metadata_scope`:

| Header Constant | Wire Header Name | Purpose |
| :--- | :--- | :--- |
| `HEADER_CORRELATION_ID` | `x-correlation-id` | End-to-end distributed flow correlation ID. |
| `HEADER_CAUSATION_ID` | `x-causation-id` | ID of the immediate parent command/event that caused this call. |
| `HEADER_TRACEPARENT` | `traceparent` | W3C Trace Context header (`00-<trace_id>-<span_id>-01`). |
| `HEADER_IDEMPOTENCY_KEY` | `x-idempotency-key` | Caller-provided write-side deduplication key. |
| `HEADER_CUSTOM_PREFIX` | `x-chronos-*` | Arbitrary custom key-value attributes propagated in `Metadata::custom`. |

---

## 5. `chronos-saga`

### `SagaStep` Options

| Method / Behavior | Default | Description |
| :--- | :--- | :--- |
| `SagaStep::timeout(&self)` | `None` (no timeout) | Optional `Duration` enforced on both forward `execute()` and rollback `compensate()` calls. On timeout, `SagaRunner` automatically triggers reverse-order compensation. |
| Deterministic step idempotency keys | Automatic | `SagaRunner` automatically derives `saga:{saga_id}:step:{step_name}` (forward) and `saga:{saga_id}:comp:{step_name}` (compensation) so retries and crash `resume()` calls never double-execute side effects. |

### `SagaRecoveryConfig` (`SagaRecoveryWorker`)

Background crash-recovery watchdog that scans the `EventStore` for non-terminal Sagas (`Running` or `Compensating`) left idle after a pod crash and resumes them via `SagaRunner::resume`.

| Field / Builder | Type | Default | Description |
| :--- | :--- | :--- | :--- |
| `stale_after` / `.with_stale_after(d)` | `Duration` | `30s` | Idle duration since a Saga's last journal event before it is considered orphaned and resumed. |
| `scan_interval` / `.with_scan_interval(d)` | `Duration` | `10s` | Interval between background recovery sweeps. |
| `batch_size` / `.with_batch_size(n)` | `usize` | `200` | Maximum events fetched per `EventStore::read_all_from` batch while advancing the cursor. |
| `max_recoveries_per_sweep` / `.with_max_recoveries_per_sweep(n)` | `usize` | `25` | Maximum stale Sagas resumed in a single sweep (prevents thundering-herd recovery bursts). |
