//! Saga step contract and ordered Saga workflow definitions.

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use chronos_core::event::Metadata;
use prost::Message;

/// A single forward action + idempotent compensating rollback action inside a Saga.
///
/// The shared `Ctx` type must be a Protobuf [`Message`] so [`crate::SagaRunner`]
/// can persist context snapshots after every step transition for crash recovery.
#[async_trait]
pub trait SagaStep<Ctx: Send + Sync>: Send + Sync {
    /// Stable, unique name for this step within the Saga (e.g., `"reserve_inventory"`).
    fn name(&self) -> &'static str;

    /// Optional timeout applied to forward [`execute`](Self::execute) and
    /// [`compensate`](Self::compensate) calls.
    fn timeout(&self) -> Option<Duration> {
        None
    }

    /// Executes the forward step (e.g., calling a downstream gRPC service or publishing
    /// a command event), updating `ctx` with outputs needed by later steps or rollback.
    async fn execute(&self, ctx: &mut Ctx, metadata: &Metadata) -> Result<(), String>;

    /// Rolls back the side effects of [`execute`](Self::execute) when a later step fails
    /// or times out. Implementations must be idempotent.
    async fn compensate(&self, ctx: &mut Ctx, metadata: &Metadata) -> Result<(), String>;
}

/// Ordered definition of a multi-step Saga workflow over Protobuf context `Ctx`.
pub struct SagaDefinition<Ctx> {
    saga_type: String,
    steps: Vec<Arc<dyn SagaStep<Ctx>>>,
}

impl<Ctx: Send + Sync> std::fmt::Debug for SagaDefinition<Ctx> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let step_names: Vec<&str> = self.steps.iter().map(|s| s.name()).collect();
        f.debug_struct("SagaDefinition")
            .field("saga_type", &self.saga_type)
            .field("steps", &step_names)
            .finish()
    }
}

impl<Ctx> SagaDefinition<Ctx>
where
    Ctx: Message + Default + Clone + Send + Sync + 'static,
{
    /// Starts building a new Saga definition named `saga_type`
    /// (e.g., `"ecommerce_checkout"`).
    #[must_use]
    pub fn new(saga_type: impl Into<String>) -> Self {
        Self {
            saga_type: saga_type.into(),
            steps: Vec::new(),
        }
    }

    /// Appends a forward/compensating step to the Saga in execution order.
    #[must_use]
    pub fn step<S>(mut self, step: S) -> Self
    where
        S: SagaStep<Ctx> + 'static,
    {
        self.steps.push(Arc::new(step));
        self
    }

    /// Appends a pre-wrapped `Arc<dyn SagaStep<Ctx>>` step.
    #[must_use]
    pub fn step_arc(mut self, step: Arc<dyn SagaStep<Ctx>>) -> Self {
        self.steps.push(step);
        self
    }

    /// Returns the logical Saga type name.
    #[must_use]
    pub fn saga_type(&self) -> &str {
        &self.saga_type
    }

    /// Returns the `EventStore` aggregate type prefix (`"saga::<saga_type>"`).
    #[must_use]
    pub fn aggregate_type(&self) -> String {
        format!("saga::{}", self.saga_type)
    }

    /// Returns the ordered slice of steps in this Saga.
    #[must_use]
    pub fn steps(&self) -> &[Arc<dyn SagaStep<Ctx>>] {
        &self.steps
    }
}
