//! Reusable readiness and liveness health-check primitives for Chronos microservices.
//!
//! Services can register any number of [`HealthCheck`] implementations (such as
//! [`ProjectionLagHealthCheck`], database pings, or broker connectivity probes) in a
//! [`HealthRegistry`] and expose the aggregated [`HealthReport`] over HTTP or gRPC.

use std::fmt;
use std::sync::Arc;

use async_trait::async_trait;

use crate::projection::CheckpointStore;
use crate::store::EventStore;

/// Health status reported by a single component or aggregated across a service.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum HealthStatus {
    /// The component or service is operating normally.
    Healthy,
    /// The component or service is still serving traffic, but with degraded performance
    /// or elevated lag.
    Degraded,
    /// The component or service is unable to serve traffic safely.
    Unhealthy,
}

impl HealthStatus {
    /// Returns `true` only when the status is [`HealthStatus::Healthy`].
    #[must_use]
    pub const fn is_healthy(self) -> bool {
        matches!(self, Self::Healthy)
    }

    /// Returns `true` when the component or service can accept traffic
    /// ([`HealthStatus::Healthy`] or [`HealthStatus::Degraded`]).
    #[must_use]
    pub const fn is_ready(self) -> bool {
        matches!(self, Self::Healthy | Self::Degraded)
    }
}

impl fmt::Display for HealthStatus {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Healthy => f.write_str("healthy"),
            Self::Degraded => f.write_str("degraded"),
            Self::Unhealthy => f.write_str("unhealthy"),
        }
    }
}

/// Health result for an individual named component.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ComponentHealth {
    /// Stable component name (e.g., `"postgres"`, `"kafka"`, or a projection name).
    pub name: String,
    /// Current health status of the component.
    pub status: HealthStatus,
    /// Optional human-readable diagnostic detail.
    pub detail: Option<String>,
}

impl ComponentHealth {
    /// Constructs a [`HealthStatus::Healthy`] component report with no extra detail.
    #[must_use]
    pub fn healthy(name: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            status: HealthStatus::Healthy,
            detail: None,
        }
    }

    /// Constructs a [`HealthStatus::Degraded`] component report with a diagnostic detail.
    #[must_use]
    pub fn degraded(name: impl Into<String>, detail: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            status: HealthStatus::Degraded,
            detail: Some(detail.into()),
        }
    }

    /// Constructs a [`HealthStatus::Unhealthy`] component report with a diagnostic detail.
    #[must_use]
    pub fn unhealthy(name: impl Into<String>, detail: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            status: HealthStatus::Unhealthy,
            detail: Some(detail.into()),
        }
    }

    /// Attaches a diagnostic detail message to this component health report.
    #[must_use]
    pub fn with_detail(mut self, detail: impl Into<String>) -> Self {
        self.detail = Some(detail.into());
        self
    }
}

/// Aggregated health report across all registered components.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HealthReport {
    /// Worst-case status across all checked components:
    /// `Unhealthy` if any component is `Unhealthy`, else `Degraded` if any is `Degraded`,
    /// else `Healthy`.
    pub status: HealthStatus,
    /// Individual component check results in registration order.
    pub components: Vec<ComponentHealth>,
}

impl HealthReport {
    /// Aggregates a list of [`ComponentHealth`] results into a [`HealthReport`].
    #[must_use]
    pub fn from_components(components: Vec<ComponentHealth>) -> Self {
        let mut status = HealthStatus::Healthy;
        for component in &components {
            match component.status {
                HealthStatus::Unhealthy => {
                    status = HealthStatus::Unhealthy;
                    break;
                }
                HealthStatus::Degraded => {
                    status = HealthStatus::Degraded;
                }
                HealthStatus::Healthy => {}
            }
        }
        Self { status, components }
    }

    /// Returns `true` if the overall report status is [`HealthStatus::Healthy`].
    #[must_use]
    pub const fn is_healthy(&self) -> bool {
        self.status.is_healthy()
    }

    /// Returns `true` if the overall report status is ready to accept traffic.
    #[must_use]
    pub const fn is_ready(&self) -> bool {
        self.status.is_ready()
    }
}

/// Asynchronous health probe for a single service dependency or background worker.
#[async_trait]
pub trait HealthCheck: Send + Sync {
    /// Unique stable name of this health check.
    fn name(&self) -> &'static str;

    /// Executes the health probe and returns the component's current health.
    async fn check(&self) -> ComponentHealth;
}

/// Registry holding [`HealthCheck`] probes and evaluating them into a [`HealthReport`].
#[derive(Default)]
pub struct HealthRegistry {
    checks: Vec<Arc<dyn HealthCheck>>,
}

impl fmt::Debug for HealthRegistry {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let names: Vec<&str> = self.checks.iter().map(|c| c.name()).collect();
        f.debug_struct("HealthRegistry")
            .field("checks", &names)
            .finish()
    }
}

impl HealthRegistry {
    /// Creates an empty [`HealthRegistry`].
    #[must_use]
    pub fn new() -> Self {
        Self { checks: Vec::new() }
    }

    /// Registers a [`HealthCheck`] probe to be evaluated by [`Self::check_all`].
    pub fn register(&mut self, check: Arc<dyn HealthCheck>) {
        self.checks.push(check);
    }

    /// Returns the number of registered health checks.
    #[must_use]
    pub fn len(&self) -> usize {
        self.checks.len()
    }

    /// Returns `true` if no health checks have been registered.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.checks.is_empty()
    }

    /// Runs every registered [`HealthCheck`] and aggregates the results into a
    /// [`HealthReport`].
    pub async fn check_all(&self) -> HealthReport {
        let mut components = Vec::with_capacity(self.checks.len());
        for check in &self.checks {
            components.push(check.check().await);
        }
        HealthReport::from_components(components)
    }
}

/// Built-in [`HealthCheck`] that monitors a projection's checkpoint lag against the
/// write-side [`EventStore`].
///
/// If the number of unprojected events strictly after the projection's checkpoint exceeds
/// `max_lag`, this check reports [`HealthStatus::Degraded`]. When an optional
/// `unhealthy_lag` threshold is configured and exceeded (or when querying the checkpoint
/// or event store fails), it reports [`HealthStatus::Unhealthy`].
pub struct ProjectionLagHealthCheck<S, C> {
    projection_name: &'static str,
    store: Arc<S>,
    checkpoints: Arc<C>,
    max_lag: usize,
    unhealthy_lag: Option<usize>,
}

impl<S, C> fmt::Debug for ProjectionLagHealthCheck<S, C> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ProjectionLagHealthCheck")
            .field("projection_name", &self.projection_name)
            .field("max_lag", &self.max_lag)
            .field("unhealthy_lag", &self.unhealthy_lag)
            .finish_non_exhaustive()
    }
}

impl<S, C> ProjectionLagHealthCheck<S, C>
where
    S: EventStore,
    C: CheckpointStore,
{
    /// Creates a new [`ProjectionLagHealthCheck`] for `projection_name`.
    ///
    /// - `pending <= max_lag` reports [`HealthStatus::Healthy`].
    /// - `pending > max_lag` reports [`HealthStatus::Degraded`].
    #[must_use]
    pub fn new(
        projection_name: &'static str,
        store: Arc<S>,
        checkpoints: Arc<C>,
        max_lag: usize,
    ) -> Self {
        Self {
            projection_name,
            store,
            checkpoints,
            max_lag,
            unhealthy_lag: None,
        }
    }

    /// Configures an upper lag threshold above which this check reports
    /// [`HealthStatus::Unhealthy`] instead of [`HealthStatus::Degraded`].
    #[must_use]
    pub fn with_unhealthy_lag(mut self, unhealthy_lag: usize) -> Self {
        self.unhealthy_lag = Some(unhealthy_lag);
        self
    }
}

#[async_trait]
impl<S, C> HealthCheck for ProjectionLagHealthCheck<S, C>
where
    S: EventStore + 'static,
    C: CheckpointStore + 'static,
{
    fn name(&self) -> &'static str {
        self.projection_name
    }

    async fn check(&self) -> ComponentHealth {
        let checkpoint = match self.checkpoints.get_checkpoint(self.projection_name).await {
            Ok(cp) => cp,
            Err(err) => {
                return ComponentHealth::unhealthy(
                    self.projection_name,
                    format!("failed to read projection checkpoint: {err}"),
                );
            }
        };

        let probe_limit = self
            .unhealthy_lag
            .unwrap_or(self.max_lag)
            .max(self.max_lag)
            .saturating_add(1);

        let pending = match self.store.read_all_from(checkpoint, probe_limit).await {
            Ok(events) => events.len(),
            Err(err) => {
                return ComponentHealth::unhealthy(
                    self.projection_name,
                    format!("failed to query pending events: {err}"),
                );
            }
        };

        if let Some(unhealthy_limit) = self.unhealthy_lag
            && pending > unhealthy_limit
        {
            return ComponentHealth::unhealthy(
                self.projection_name,
                format!(
                    "projection lag exceeds {unhealthy_limit} events (checkpoint={checkpoint})"
                ),
            );
        }

        if pending > self.max_lag {
            return ComponentHealth::degraded(
                self.projection_name,
                format!(
                    "projection lag exceeds {} events (checkpoint={checkpoint})",
                    self.max_lag
                ),
            );
        }

        ComponentHealth::healthy(self.projection_name).with_detail(format!(
            "within lag budget ({pending}/{} pending, checkpoint={checkpoint})",
            self.max_lag
        ))
    }
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;

    use super::*;
    use crate::event::Metadata;
    use crate::memory::{InMemoryCheckpointStore, InMemoryEventStore};
    use crate::store::{ExpectedVersion, NewEvent};

    struct StaticHealthCheck {
        name: &'static str,
        status: HealthStatus,
        detail: Option<&'static str>,
    }

    #[async_trait]
    impl HealthCheck for StaticHealthCheck {
        fn name(&self) -> &'static str {
            self.name
        }

        async fn check(&self) -> ComponentHealth {
            ComponentHealth {
                name: self.name.to_owned(),
                status: self.status,
                detail: self.detail.map(ToOwned::to_owned),
            }
        }
    }

    #[test]
    fn health_status_helpers_and_display() {
        assert!(HealthStatus::Healthy.is_healthy());
        assert!(HealthStatus::Healthy.is_ready());
        assert_eq!(HealthStatus::Healthy.to_string(), "healthy");

        assert!(!HealthStatus::Degraded.is_healthy());
        assert!(HealthStatus::Degraded.is_ready());
        assert_eq!(HealthStatus::Degraded.to_string(), "degraded");

        assert!(!HealthStatus::Unhealthy.is_healthy());
        assert!(!HealthStatus::Unhealthy.is_ready());
        assert_eq!(HealthStatus::Unhealthy.to_string(), "unhealthy");
    }

    #[tokio::test]
    async fn registry_reports_healthy_when_all_components_healthy() {
        let mut registry = HealthRegistry::new();
        assert!(registry.is_empty());

        registry.register(Arc::new(StaticHealthCheck {
            name: "postgres",
            status: HealthStatus::Healthy,
            detail: None,
        }));
        registry.register(Arc::new(StaticHealthCheck {
            name: "kafka",
            status: HealthStatus::Healthy,
            detail: Some("connected"),
        }));
        assert_eq!(registry.len(), 2);

        let report = registry.check_all().await;
        assert_eq!(report.status, HealthStatus::Healthy);
        assert!(report.is_healthy());
        assert!(report.is_ready());
        assert_eq!(report.components.len(), 2);
        assert_eq!(report.components[0].name, "postgres");
        assert_eq!(report.components[1].detail.as_deref(), Some("connected"));
    }

    #[tokio::test]
    async fn registry_reports_degraded_when_any_component_degraded() {
        let mut registry = HealthRegistry::new();
        registry.register(Arc::new(StaticHealthCheck {
            name: "postgres",
            status: HealthStatus::Healthy,
            detail: None,
        }));
        registry.register(Arc::new(StaticHealthCheck {
            name: "orders_projection",
            status: HealthStatus::Degraded,
            detail: Some("lagging by 120 events"),
        }));

        let report = registry.check_all().await;
        assert_eq!(report.status, HealthStatus::Degraded);
        assert!(!report.is_healthy());
        assert!(report.is_ready());
    }

    #[tokio::test]
    async fn registry_gives_unhealthy_precedence_over_degraded_and_healthy() {
        let mut registry = HealthRegistry::new();
        registry.register(Arc::new(StaticHealthCheck {
            name: "postgres",
            status: HealthStatus::Healthy,
            detail: None,
        }));
        registry.register(Arc::new(StaticHealthCheck {
            name: "orders_projection",
            status: HealthStatus::Degraded,
            detail: Some("lagging"),
        }));
        registry.register(Arc::new(StaticHealthCheck {
            name: "kafka",
            status: HealthStatus::Unhealthy,
            detail: Some("broker unreachable"),
        }));

        let report = registry.check_all().await;
        assert_eq!(report.status, HealthStatus::Unhealthy);
        assert!(!report.is_healthy());
        assert!(!report.is_ready());
    }

    #[tokio::test]
    async fn projection_lag_health_check_transitions_between_statuses() {
        let store = Arc::new(InMemoryEventStore::new());
        let checkpoints = Arc::new(InMemoryCheckpointStore::new());
        checkpoints
            .register_projection("order_summary")
            .await
            .expect("register projection");

        let check = ProjectionLagHealthCheck::new(
            "order_summary",
            Arc::clone(&store),
            Arc::clone(&checkpoints),
            1,
        )
        .with_unhealthy_lag(2);

        // 0 pending events -> Healthy
        let res = check.check().await;
        assert_eq!(res.status, HealthStatus::Healthy);

        // Append 2 events -> exceeds max_lag (1), within unhealthy_lag (2) -> Degraded
        let events = vec![
            NewEvent {
                event_type: "test.v1.Created".to_owned(),
                schema_version: 1,
                payload: Bytes::from_static(b"a"),
                metadata: Metadata::default(),
            },
            NewEvent {
                event_type: "test.v1.Updated".to_owned(),
                schema_version: 1,
                payload: Bytes::from_static(b"b"),
                metadata: Metadata::default(),
            },
        ];
        store
            .append("order", "ord-1", ExpectedVersion::NoStream, events, vec![])
            .await
            .expect("append initial events");

        let res = check.check().await;
        assert_eq!(res.status, HealthStatus::Degraded);

        // Append 1 more event (3 total pending) -> exceeds unhealthy_lag (2) -> Unhealthy
        store
            .append(
                "order",
                "ord-1",
                ExpectedVersion::Exact(2),
                vec![NewEvent {
                    event_type: "test.v1.Shipped".to_owned(),
                    schema_version: 1,
                    payload: Bytes::from_static(b"c"),
                    metadata: Metadata::default(),
                }],
                vec![],
            )
            .await
            .expect("append third event");

        let res = check.check().await;
        assert_eq!(res.status, HealthStatus::Unhealthy);

        // Advance checkpoint to 3 -> back to Healthy
        checkpoints
            .set_checkpoint("order_summary", 3)
            .await
            .expect("advance checkpoint");
        let res = check.check().await;
        assert_eq!(res.status, HealthStatus::Healthy);
    }
}
