//! Event Upcasting for zero-migration schema evolution in append-only event logs.
//!
//! In Event Sourcing, persisted events in the Write DB are immutable. When a domain
//! event schema evolves (`v1 -> v2 -> v3`), register [`EventUpcaster`] implementations
//! in an [`UpcasterChain`] so historical [`EventEnvelope`]s are transparently upgraded
//! in memory on read — without mutating historical rows or cluttering aggregates and
//! projections with legacy schema branches.
//!
//! # Ways to wire upcasters
//!
//! 1. **Store-wide (recommended)**: wrap your [`EventStore`] once in
//!    [`UpcastingEventStore::new(store, upcasters)`] so every `CommandHandler`,
//!    `ProjectionRunner`, and `ProjectionManager` using that store receives upgraded
//!    events automatically.
//! 2. **Per-component**: call `.with_upcasters(upcasters)` on [`crate::handler::CommandHandler`]
//!    or [`crate::projection::ProjectionRunner`].

use std::sync::Arc;

use async_trait::async_trait;
use chronos_proto::v1::{EventEnvelope, OutboxEnvelope, SnapshotRecord};

use crate::error::ChronosError;
use crate::store::{
    AppendResult, CompactionResult, EventStore, ExpectedVersion, LoadedStream, NewEvent,
    NewOutboxMessage,
};

/// Transforms a historical [`EventEnvelope`] from an older schema into a newer one
/// in memory on read.
///
/// Upcasters are composed sequentially inside [`UpcasterChain`], so you only need
/// to write small step-by-step transformers (`v1 -> v2`, `v2 -> v3`) rather than
/// `N²` direct converters.
pub trait EventUpcaster: Send + Sync {
    /// Fully qualified event type name that this upcaster handles
    /// (e.g. `"ecommerce.order.v1.OrderCreated"`).
    fn source_event_type(&self) -> &'static str;

    /// Optional `schema_version` filter.
    ///
    /// - `Some(v)`: matches only when `envelope.event_type == source_event_type()`
    ///   **and** `envelope.schema_version == v`.
    /// - `None` (default): matches any `schema_version` for [`source_event_type`](Self::source_event_type).
    fn source_schema_version(&self) -> Option<u32> {
        None
    }

    /// Returns `true` if this upcaster should be applied to `envelope`.
    fn matches(&self, envelope: &EventEnvelope) -> bool {
        if envelope.event_type != self.source_event_type() {
            return false;
        }
        self.source_schema_version()
            .is_none_or(|v| envelope.schema_version == v)
    }

    /// Upgrades `envelope` to a newer schema version / event type.
    ///
    /// Use [`upgrade_envelope`] to update `event_type`, `schema_version`, and `payload`
    /// while preserving all sequence numbers, timestamps, and metadata.
    fn upcast(&self, envelope: EventEnvelope) -> Result<EventEnvelope, ChronosError>;
}

/// Convenience helper for [`EventUpcaster::upcast`] implementations that updates
/// `event_type`, `schema_version`, and `payload` while preserving all envelope
/// identity, sequence, timestamp, and correlation metadata.
#[must_use]
pub fn upgrade_envelope(
    mut envelope: EventEnvelope,
    new_event_type: impl Into<String>,
    new_schema_version: u32,
    new_payload: impl Into<Vec<u8>>,
) -> EventEnvelope {
    envelope.event_type = new_event_type.into();
    envelope.schema_version = new_schema_version;
    envelope.payload = new_payload.into();
    envelope
}

/// Ordered chain of [`EventUpcaster`]s that upgrades an [`EventEnvelope`] through
/// as many consecutive versions as match (`v1 -> v2 -> v3`), with built-in cycle
/// detection.
///
/// Compacted aggregate state checkpoints (`envelope.is_compacted == true`) are
/// passed through untouched.
#[derive(Default, Clone)]
pub struct UpcasterChain {
    upcasters: Vec<Arc<dyn EventUpcaster>>,
}

impl std::fmt::Debug for UpcasterChain {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let targets: Vec<(&str, Option<u32>)> = self
            .upcasters
            .iter()
            .map(|u| (u.source_event_type(), u.source_schema_version()))
            .collect();
        f.debug_struct("UpcasterChain")
            .field("upcasters", &targets)
            .finish()
    }
}

impl UpcasterChain {
    /// Creates an empty [`UpcasterChain`].
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Registers an [`EventUpcaster`] in the chain.
    #[must_use]
    pub fn register<U: EventUpcaster + 'static>(mut self, upcaster: U) -> Self {
        self.upcasters.push(Arc::new(upcaster));
        self
    }

    /// Registers an already-`Arc`-wrapped [`EventUpcaster`] in the chain.
    #[must_use]
    pub fn register_arc(mut self, upcaster: Arc<dyn EventUpcaster>) -> Self {
        self.upcasters.push(upcaster);
        self
    }

    /// Returns the number of registered upcasters.
    #[must_use]
    pub fn len(&self) -> usize {
        self.upcasters.len()
    }

    /// Returns `true` if no upcasters are registered.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.upcasters.is_empty()
    }

    /// Runs matching upcasters repeatedly until no more upcasters match `envelope`.
    ///
    /// Compacted checkpoints (`envelope.is_compacted == true`) are returned unchanged.
    ///
    /// # Errors
    ///
    /// - Returns [`ChronosError::Configuration`] if an upcaster produces an unchanged
    ///   `(event_type, schema_version)` pair or exceeds the maximum hop limit (cycle).
    /// - Propagates any error returned by an individual [`EventUpcaster::upcast`].
    pub fn upcast(&self, mut envelope: EventEnvelope) -> Result<EventEnvelope, ChronosError> {
        if self.upcasters.is_empty() || envelope.is_compacted {
            return Ok(envelope);
        }

        let max_hops = self.upcasters.len().saturating_add(1);
        for _ in 0..max_hops {
            let Some(upcaster) = self.upcasters.iter().find(|u| u.matches(&envelope)) else {
                return Ok(envelope);
            };

            let prev_type = envelope.event_type.clone();
            let prev_version = envelope.schema_version;

            envelope = upcaster.upcast(envelope)?;

            if envelope.event_type == prev_type && envelope.schema_version == prev_version {
                return Err(ChronosError::Configuration(format!(
                    "event upcaster for `{prev_type}` (v{prev_version}) returned the same \
                     (event_type, schema_version), which would cause an infinite loop"
                )));
            }
        }

        Err(ChronosError::Configuration(format!(
            "event upcaster cycle detected while upcasting `{}` (v{}) after {max_hops} hops",
            envelope.event_type, envelope.schema_version
        )))
    }

    /// Upcasts a batch of [`EventEnvelope`]s in order.
    pub fn upcast_all(
        &self,
        events: Vec<EventEnvelope>,
    ) -> Result<Vec<EventEnvelope>, ChronosError> {
        if self.upcasters.is_empty() {
            return Ok(events);
        }
        events.into_iter().map(|env| self.upcast(env)).collect()
    }
}

/// [`EventStore`] decorator that transparently applies an [`UpcasterChain`] to all
/// events returned by [`EventStore::load_stream`] and [`EventStore::read_all_from`].
///
/// Write-side methods (`append`, `save_snapshot`, `compact_stream`, outbox, etc.)
/// delegate directly to the underlying store without modification.
#[derive(Debug, Clone)]
pub struct UpcastingEventStore<S> {
    inner: Arc<S>,
    upcasters: Arc<UpcasterChain>,
}

impl<S> UpcastingEventStore<S> {
    /// Wraps `inner` with the provided `upcasters`.
    #[must_use]
    pub fn new(inner: Arc<S>, upcasters: Arc<UpcasterChain>) -> Self {
        Self { inner, upcasters }
    }

    /// Returns a reference to the underlying [`EventStore`].
    #[must_use]
    pub fn inner(&self) -> &Arc<S> {
        &self.inner
    }

    /// Returns a reference to the configured [`UpcasterChain`].
    #[must_use]
    pub fn upcasters(&self) -> &Arc<UpcasterChain> {
        &self.upcasters
    }
}

#[async_trait]
impl<S> EventStore for UpcastingEventStore<S>
where
    S: EventStore,
{
    async fn load_stream(
        &self,
        aggregate_type: &str,
        aggregate_id: &str,
    ) -> Result<LoadedStream, ChronosError> {
        let mut loaded = self.inner.load_stream(aggregate_type, aggregate_id).await?;
        loaded.events = self.upcasters.upcast_all(loaded.events)?;
        Ok(loaded)
    }

    async fn append(
        &self,
        aggregate_type: &str,
        aggregate_id: &str,
        expected_version: ExpectedVersion,
        events: Vec<NewEvent>,
        outbox: Vec<NewOutboxMessage>,
    ) -> Result<AppendResult, ChronosError> {
        self.inner
            .append(
                aggregate_type,
                aggregate_id,
                expected_version,
                events,
                outbox,
            )
            .await
    }

    async fn find_idempotency_record(
        &self,
        aggregate_type: &str,
        aggregate_id: &str,
        idempotency_key: &str,
    ) -> Result<Option<AppendResult>, ChronosError> {
        self.inner
            .find_idempotency_record(aggregate_type, aggregate_id, idempotency_key)
            .await
    }

    async fn read_all_from(
        &self,
        after_global_sequence: u64,
        limit: usize,
    ) -> Result<Vec<EventEnvelope>, ChronosError> {
        let events = self
            .inner
            .read_all_from(after_global_sequence, limit)
            .await?;
        self.upcasters.upcast_all(events)
    }

    async fn head_global_sequence(&self) -> Result<u64, ChronosError> {
        self.inner.head_global_sequence().await
    }

    async fn save_snapshot(&self, snapshot: SnapshotRecord) -> Result<(), ChronosError> {
        self.inner.save_snapshot(snapshot).await
    }

    async fn compact_stream(
        &self,
        snapshot: SnapshotRecord,
        safe_up_to_global_sequence: Option<u64>,
    ) -> Result<CompactionResult, ChronosError> {
        self.inner
            .compact_stream(snapshot, safe_up_to_global_sequence)
            .await
    }

    async fn pending_outbox(&self, limit: usize) -> Result<Vec<OutboxEnvelope>, ChronosError> {
        self.inner.pending_outbox(limit).await
    }

    async fn mark_outbox_published(&self, message_ids: &[String]) -> Result<(), ChronosError> {
        self.inner.mark_outbox_published(message_ids).await
    }
}
