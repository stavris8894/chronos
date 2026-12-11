//! Durable, event-sourced [`SagaRunner`] orchestrating forward steps, per-step
//! timeouts, reverse-order compensation, and crash recovery (`resume`).

use std::sync::Arc;

use chronos_core::error::ChronosError;
use chronos_core::event::{DomainEvent, Metadata};
use chronos_core::store::{EventStore, ExpectedVersion, NewEvent};
use chronos_proto::{decode_proto, encode_proto};
use prost::Message;
use tokio::time::timeout;
use tracing::{debug, error, info, warn};

use crate::definition::{SagaDefinition, SagaStep};
use crate::journal::{
    CompensationFailed, CompensationSucceeded, SagaAborted, SagaCompensated, SagaCompleted,
    SagaJournalEvent, SagaStarted, StepFailed, StepSucceeded, saga_event,
};

/// Lifecycle status of a persisted Saga instance.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SagaStatus {
    /// Forward steps are currently executing (or interrupted mid-flight).
    Running,
    /// A forward step failed; reverse-order compensations are running (or interrupted).
    Compensating,
    /// All forward steps succeeded.
    Completed,
    /// A forward step failed and all prior steps were compensated successfully.
    Compensated,
    /// A compensating action itself failed; requires manual intervention or ops alert.
    Failed,
}

/// Reconstructed state of a persisted Saga loaded from [`EventStore`].
#[derive(Debug, Clone)]
pub struct SagaState<Ctx> {
    /// Unique Saga instance identifier.
    pub saga_id: String,
    /// Logical Saga type name.
    pub saga_type: String,
    /// Current lifecycle status.
    pub status: SagaStatus,
    /// Current stream version in the [`EventStore`].
    pub version: u64,
    /// Latest persisted Protobuf Saga context.
    pub context: Ctx,
    /// Names of forward steps that succeeded, in execution order.
    pub completed_steps: Vec<String>,
    /// Names of steps whose compensating actions succeeded, in rollback order.
    pub compensated_steps: Vec<String>,
    /// Name of the forward step that triggered rollback (if any).
    pub failed_step: Option<String>,
    /// Failure reason recorded when entering compensation (if any).
    pub failure_reason: Option<String>,
    /// Name of the compensation step that failed (only when `status == SagaStatus::Failed`).
    pub failed_compensation_step: Option<String>,
    /// Error message from the failed compensation step.
    pub failed_compensation_reason: Option<String>,
}

/// Final outcome returned by [`SagaRunner::execute`] and [`SagaRunner::resume`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SagaOutcome<Ctx> {
    /// All forward steps succeeded.
    Completed {
        /// Saga instance identifier.
        saga_id: String,
        /// Final Protobuf context after the last step.
        context: Ctx,
        /// Names of all executed steps in order.
        completed_steps: Vec<String>,
    },
    /// A forward step failed or timed out, and every prior completed step was rolled back.
    Compensated {
        /// Saga instance identifier.
        saga_id: String,
        /// Final Protobuf context after compensation.
        context: Ctx,
        /// Forward step that failed.
        failed_step: String,
        /// Reason the forward step failed.
        failure_reason: String,
        /// Names of steps compensated, in reverse execution order.
        compensated_steps: Vec<String>,
    },
    /// A compensating action itself failed; requires operator intervention.
    CompensationFailed {
        /// Saga instance identifier.
        saga_id: String,
        /// Latest persisted Protobuf context.
        context: Ctx,
        /// Original forward step that failed.
        failed_step: String,
        /// Original forward failure reason.
        failure_reason: String,
        /// Compensation step that failed.
        compensation_step: String,
        /// Error from the failing compensation step.
        compensation_error: String,
        /// Steps that *did* compensate before the failure.
        compensated_steps: Vec<String>,
    },
}

/// Orchestrates stateful Sagas backed by any Chronos [`EventStore`].
pub struct SagaRunner<S> {
    store: Arc<S>,
}

impl<S> std::fmt::Debug for SagaRunner<S> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SagaRunner").finish_non_exhaustive()
    }
}

impl<S> SagaRunner<S>
where
    S: EventStore,
{
    /// Creates a new [`SagaRunner`] persisting Saga journals into `store`.
    #[must_use]
    pub fn new(store: Arc<S>) -> Self {
        Self { store }
    }

    /// Loads and replays the persisted [`SagaState`] for `saga_id`, returning `None`
    /// if no Saga with that ID has been started.
    pub async fn load_state<Ctx>(
        &self,
        definition: &SagaDefinition<Ctx>,
        saga_id: &str,
    ) -> Result<Option<SagaState<Ctx>>, ChronosError>
    where
        Ctx: Message + Default + Clone + Send + Sync + 'static,
    {
        let aggregate_type = definition.aggregate_type();
        let loaded = self.store.load_stream(&aggregate_type, saga_id).await?;
        if loaded.current_version == 0 {
            return Ok(None);
        }

        let mut state = SagaState {
            saga_id: saga_id.to_owned(),
            saga_type: definition.saga_type().to_owned(),
            status: SagaStatus::Running,
            version: loaded.current_version,
            context: Ctx::default(),
            completed_steps: Vec::new(),
            compensated_steps: Vec::new(),
            failed_step: None,
            failure_reason: None,
            failed_compensation_step: None,
            failed_compensation_reason: None,
        };

        for envelope in &loaded.events {
            let journal_ev: SagaJournalEvent = decode_proto(&envelope.payload)?;
            apply_journal_event(&mut state, journal_ev)?;
        }

        Ok(Some(state))
    }

    /// Starts a brand-new Saga instance with `saga_id` and `initial_ctx`, executing
    /// forward steps and automatically running reverse-order compensations on failure
    /// or timeout.
    ///
    /// Uses `ExpectedVersion::NoStream` on start so duplicate start requests fail fast
    /// with [`ChronosError::ConcurrencyConflict`].
    pub async fn execute<Ctx>(
        &self,
        definition: &SagaDefinition<Ctx>,
        saga_id: &str,
        initial_ctx: Ctx,
        metadata: Metadata,
    ) -> Result<SagaOutcome<Ctx>, ChronosError>
    where
        Ctx: Message + Default + Clone + Send + Sync + 'static,
    {
        let aggregate_type = definition.aggregate_type();
        let started_event = SagaJournalEvent {
            kind: Some(saga_event::Kind::Started(SagaStarted {
                context_bytes: encode_proto(&initial_ctx).to_vec(),
            })),
        };

        let version = self
            .append_journal_event(
                &aggregate_type,
                saga_id,
                ExpectedVersion::NoStream,
                &started_event,
                &metadata,
            )
            .await?;

        let state = SagaState {
            saga_id: saga_id.to_owned(),
            saga_type: definition.saga_type().to_owned(),
            status: SagaStatus::Running,
            version,
            context: initial_ctx,
            completed_steps: Vec::new(),
            compensated_steps: Vec::new(),
            failed_step: None,
            failure_reason: None,
            failed_compensation_step: None,
            failed_compensation_reason: None,
        };

        info!(
            saga_type = definition.saga_type(),
            saga_id,
            correlation_id = metadata.correlation_id,
            "started new saga"
        );

        self.drive(definition, state, &metadata).await
    }

    /// Idempotently starts a Saga or resumes it if `saga_id` already exists in the
    /// [`EventStore`].
    ///
    /// Useful for retried upstream commands (e.g., a gRPC `PlaceOrder` retried with the
    /// same `order_id` and `x-idempotency-key`):
    /// - If the Saga never started, starts and runs it normally.
    /// - If the Saga is already `Completed`, `Compensated`, or `Failed`, immediately
    ///   returns its persisted terminal [`SagaOutcome`] without re-running any step.
    /// - If the Saga was interrupted mid-flight, finishes driving it from its last
    ///   persisted checkpoint.
    pub async fn execute_or_resume<Ctx>(
        &self,
        definition: &SagaDefinition<Ctx>,
        saga_id: &str,
        initial_ctx: Ctx,
        metadata: Metadata,
    ) -> Result<SagaOutcome<Ctx>, ChronosError>
    where
        Ctx: Message + Default + Clone + Send + Sync + 'static,
    {
        if let Some(existing) = self.load_state(definition, saga_id).await? {
            return self.drive(definition, existing, &metadata).await;
        }

        match self
            .execute(definition, saga_id, initial_ctx, metadata.clone())
            .await
        {
            Ok(outcome) => Ok(outcome),
            Err(ChronosError::ConcurrencyConflict { .. }) => {
                self.resume(definition, saga_id, metadata).await
            }
            Err(err) => Err(err),
        }
    }

    /// Resumes an existing Saga instance from its last persisted step in [`EventStore`].
    ///
    /// - If already `Completed`, `Compensated`, or `Failed`, returns its terminal
    ///   [`SagaOutcome`] idempotently without re-running steps.
    /// - If `Running`, skips already-completed steps and continues forward.
    /// - If `Compensating`, skips already-compensated steps and finishes rolling back.
    pub async fn resume<Ctx>(
        &self,
        definition: &SagaDefinition<Ctx>,
        saga_id: &str,
        metadata: Metadata,
    ) -> Result<SagaOutcome<Ctx>, ChronosError>
    where
        Ctx: Message + Default + Clone + Send + Sync + 'static,
    {
        let state =
            self.load_state(definition, saga_id)
                .await?
                .ok_or_else(|| ChronosError::NotFound {
                    aggregate_type: definition.aggregate_type(),
                    aggregate_id: saga_id.to_owned(),
                })?;

        info!(
            saga_type = definition.saga_type(),
            saga_id,
            status = ?state.status,
            completed = state.completed_steps.len(),
            compensated = state.compensated_steps.len(),
            "resuming persisted saga"
        );

        self.drive(definition, state, &metadata).await
    }

    async fn drive<Ctx>(
        &self,
        definition: &SagaDefinition<Ctx>,
        mut state: SagaState<Ctx>,
        metadata: &Metadata,
    ) -> Result<SagaOutcome<Ctx>, ChronosError>
    where
        Ctx: Message + Default + Clone + Send + Sync + 'static,
    {
        if let Some(terminal) = terminal_outcome_if_done(&state) {
            return Ok(terminal);
        }
        if state.status == SagaStatus::Compensating {
            return self.run_compensations(definition, state, metadata).await;
        }

        let aggregate_type = definition.aggregate_type();

        for step in definition.steps() {
            let step_name = step.name();
            if state.completed_steps.iter().any(|done| done == step_name) {
                debug!(
                    saga_id = state.saga_id,
                    step = step_name,
                    "skipping already-completed saga step on resume"
                );
                continue;
            }

            let step_meta = metadata
                .clone()
                .idempotency_key(format!("saga:{}:step:{step_name}", state.saga_id));

            if let Err(reason) =
                run_step_forward(step.as_ref(), &mut state.context, &step_meta).await
            {
                warn!(
                    saga_id = state.saga_id,
                    step = step_name,
                    reason,
                    "saga step failed; initiating reverse-order compensation"
                );
                let fail_event = SagaJournalEvent {
                    kind: Some(saga_event::Kind::StepFailed(StepFailed {
                        step_name: step_name.to_owned(),
                        reason: reason.clone(),
                    })),
                };
                state.version = self
                    .append_journal_event(
                        &aggregate_type,
                        &state.saga_id,
                        ExpectedVersion::Exact(state.version),
                        &fail_event,
                        metadata,
                    )
                    .await?;
                state.status = SagaStatus::Compensating;
                state.failed_step = Some(step_name.to_owned());
                state.failure_reason = Some(reason);
                return self.run_compensations(definition, state, metadata).await;
            }

            let event = SagaJournalEvent {
                kind: Some(saga_event::Kind::StepSucceeded(StepSucceeded {
                    step_name: step_name.to_owned(),
                    context_bytes: encode_proto(&state.context).to_vec(),
                })),
            };
            state.version = self
                .append_journal_event(
                    &aggregate_type,
                    &state.saga_id,
                    ExpectedVersion::Exact(state.version),
                    &event,
                    metadata,
                )
                .await?;
            state.completed_steps.push(step_name.to_owned());
            debug!(
                saga_id = state.saga_id,
                step = step_name,
                "saga step succeeded"
            );
        }

        let completed_event = SagaJournalEvent {
            kind: Some(saga_event::Kind::Completed(SagaCompleted {
                context_bytes: encode_proto(&state.context).to_vec(),
            })),
        };
        self.append_journal_event(
            &aggregate_type,
            &state.saga_id,
            ExpectedVersion::Exact(state.version),
            &completed_event,
            metadata,
        )
        .await?;

        info!(
            saga_type = definition.saga_type(),
            saga_id = state.saga_id,
            steps = state.completed_steps.len(),
            "saga completed successfully"
        );

        Ok(SagaOutcome::Completed {
            saga_id: state.saga_id,
            context: state.context,
            completed_steps: state.completed_steps,
        })
    }

    async fn run_compensations<Ctx>(
        &self,
        definition: &SagaDefinition<Ctx>,
        mut state: SagaState<Ctx>,
        metadata: &Metadata,
    ) -> Result<SagaOutcome<Ctx>, ChronosError>
    where
        Ctx: Message + Default + Clone + Send + Sync + 'static,
    {
        let aggregate_type = definition.aggregate_type();
        let to_compensate: Vec<String> = state.completed_steps.iter().rev().cloned().collect();

        for step_name in to_compensate {
            if state
                .compensated_steps
                .iter()
                .any(|done| done == &step_name)
            {
                debug!(
                    saga_id = state.saga_id,
                    step = step_name,
                    "skipping already-compensated step on resume"
                );
                continue;
            }

            let step = definition
                .steps()
                .iter()
                .find(|s| s.name() == step_name)
                .ok_or_else(|| {
                    ChronosError::Store(format!(
                        "saga `{}` cannot compensate unknown step `{step_name}`",
                        definition.saga_type()
                    ))
                })?;

            let comp_meta = metadata
                .clone()
                .idempotency_key(format!("saga:{}:comp:{step_name}", state.saga_id));

            if let Err(comp_err) =
                run_step_compensate(step.as_ref(), &mut state.context, &comp_meta).await
            {
                return self
                    .record_compensation_failure(
                        &aggregate_type,
                        state,
                        step_name,
                        comp_err,
                        metadata,
                    )
                    .await;
            }

            let event = SagaJournalEvent {
                kind: Some(saga_event::Kind::CompensationSucceeded(
                    CompensationSucceeded {
                        step_name: step_name.clone(),
                        context_bytes: encode_proto(&state.context).to_vec(),
                    },
                )),
            };
            state.version = self
                .append_journal_event(
                    &aggregate_type,
                    &state.saga_id,
                    ExpectedVersion::Exact(state.version),
                    &event,
                    metadata,
                )
                .await?;
            state.compensated_steps.push(step_name.clone());
            debug!(
                saga_id = state.saga_id,
                step = step_name,
                "saga compensation succeeded"
            );
        }

        let compensated_event = SagaJournalEvent {
            kind: Some(saga_event::Kind::Compensated(SagaCompensated {
                context_bytes: encode_proto(&state.context).to_vec(),
            })),
        };
        self.append_journal_event(
            &aggregate_type,
            &state.saga_id,
            ExpectedVersion::Exact(state.version),
            &compensated_event,
            metadata,
        )
        .await?;

        info!(
            saga_type = definition.saga_type(),
            saga_id = state.saga_id,
            compensated = state.compensated_steps.len(),
            "saga rolled back cleanly"
        );

        Ok(SagaOutcome::Compensated {
            saga_id: state.saga_id,
            context: state.context,
            failed_step: state.failed_step.unwrap_or_default(),
            failure_reason: state.failure_reason.unwrap_or_default(),
            compensated_steps: state.compensated_steps,
        })
    }

    async fn record_compensation_failure<Ctx>(
        &self,
        aggregate_type: &str,
        mut state: SagaState<Ctx>,
        step_name: String,
        comp_err: String,
        metadata: &Metadata,
    ) -> Result<SagaOutcome<Ctx>, ChronosError> {
        error!(
            saga_id = state.saga_id,
            step = step_name,
            error = comp_err,
            "saga compensation failed; aborting saga for manual intervention"
        );
        let comp_fail = SagaJournalEvent {
            kind: Some(saga_event::Kind::CompensationFailed(CompensationFailed {
                step_name: step_name.clone(),
                reason: comp_err.clone(),
            })),
        };
        let aborted = SagaJournalEvent {
            kind: Some(saga_event::Kind::Aborted(SagaAborted {
                step_name: step_name.clone(),
                reason: comp_err.clone(),
            })),
        };

        state.version = self
            .append_journal_event(
                aggregate_type,
                &state.saga_id,
                ExpectedVersion::Exact(state.version),
                &comp_fail,
                metadata,
            )
            .await?;
        self.append_journal_event(
            aggregate_type,
            &state.saga_id,
            ExpectedVersion::Exact(state.version),
            &aborted,
            metadata,
        )
        .await?;

        Ok(SagaOutcome::CompensationFailed {
            saga_id: state.saga_id,
            context: state.context,
            failed_step: state.failed_step.unwrap_or_default(),
            failure_reason: state.failure_reason.unwrap_or_default(),
            compensation_step: step_name,
            compensation_error: comp_err,
            compensated_steps: state.compensated_steps,
        })
    }

    async fn append_journal_event(
        &self,
        aggregate_type: &str,
        saga_id: &str,
        expected: ExpectedVersion,
        event: &SagaJournalEvent,
        metadata: &Metadata,
    ) -> Result<u64, ChronosError> {
        let new_event = NewEvent {
            event_type: event.event_type().to_owned(),
            schema_version: event.schema_version(),
            payload: encode_proto(event),
            // Clear caller's outer idempotency_key on internal Saga journal events:
            // a single Saga stream appends multiple sequential lifecycle events guarded
            // by `ExpectedVersion` (NoStream / Exact(v)), while forward & compensation
            // steps receive deterministic per-step idempotency keys.
            metadata: metadata.clone().without_idempotency_key(),
        };
        let res = self
            .store
            .append(aggregate_type, saga_id, expected, vec![new_event], vec![])
            .await?;
        Ok(res.new_version)
    }
}

fn terminal_outcome_if_done<Ctx: Clone>(state: &SagaState<Ctx>) -> Option<SagaOutcome<Ctx>> {
    match state.status {
        SagaStatus::Completed => Some(SagaOutcome::Completed {
            saga_id: state.saga_id.clone(),
            context: state.context.clone(),
            completed_steps: state.completed_steps.clone(),
        }),
        SagaStatus::Compensated => Some(SagaOutcome::Compensated {
            saga_id: state.saga_id.clone(),
            context: state.context.clone(),
            failed_step: state.failed_step.clone().unwrap_or_default(),
            failure_reason: state.failure_reason.clone().unwrap_or_default(),
            compensated_steps: state.compensated_steps.clone(),
        }),
        SagaStatus::Failed => Some(SagaOutcome::CompensationFailed {
            saga_id: state.saga_id.clone(),
            context: state.context.clone(),
            failed_step: state.failed_step.clone().unwrap_or_default(),
            failure_reason: state.failure_reason.clone().unwrap_or_default(),
            compensation_step: state.failed_compensation_step.clone().unwrap_or_default(),
            compensation_error: state.failed_compensation_reason.clone().unwrap_or_default(),
            compensated_steps: state.compensated_steps.clone(),
        }),
        SagaStatus::Running | SagaStatus::Compensating => None,
    }
}

async fn run_step_forward<Ctx: Send + Sync>(
    step: &dyn SagaStep<Ctx>,
    ctx: &mut Ctx,
    metadata: &Metadata,
) -> Result<(), String> {
    if let Some(limit) = step.timeout() {
        match timeout(limit, step.execute(ctx, metadata)).await {
            Ok(res) => res,
            Err(_) => Err(format!("step `{}` timed out after {limit:?}", step.name())),
        }
    } else {
        step.execute(ctx, metadata).await
    }
}

async fn run_step_compensate<Ctx: Send + Sync>(
    step: &dyn SagaStep<Ctx>,
    ctx: &mut Ctx,
    metadata: &Metadata,
) -> Result<(), String> {
    if let Some(limit) = step.timeout() {
        match timeout(limit, step.compensate(ctx, metadata)).await {
            Ok(res) => res,
            Err(_) => Err(format!(
                "compensation `{}` timed out after {limit:?}",
                step.name()
            )),
        }
    } else {
        step.compensate(ctx, metadata).await
    }
}

fn apply_journal_event<Ctx: Message + Default>(
    state: &mut SagaState<Ctx>,
    event: SagaJournalEvent,
) -> Result<(), ChronosError> {
    match event.kind {
        Some(saga_event::Kind::Started(e)) => {
            state.context = decode_proto(&e.context_bytes)?;
            state.status = SagaStatus::Running;
        }
        Some(saga_event::Kind::StepSucceeded(e)) => {
            state.context = decode_proto(&e.context_bytes)?;
            state.completed_steps.push(e.step_name);
        }
        Some(saga_event::Kind::StepFailed(e)) => {
            state.status = SagaStatus::Compensating;
            state.failed_step = Some(e.step_name);
            state.failure_reason = Some(e.reason);
        }
        Some(saga_event::Kind::CompensationSucceeded(e)) => {
            state.context = decode_proto(&e.context_bytes)?;
            state.compensated_steps.push(e.step_name);
        }
        Some(saga_event::Kind::CompensationFailed(e)) => {
            state.failed_compensation_step = Some(e.step_name);
            state.failed_compensation_reason = Some(e.reason);
        }
        Some(saga_event::Kind::Completed(e)) => {
            state.context = decode_proto(&e.context_bytes)?;
            state.status = SagaStatus::Completed;
        }
        Some(saga_event::Kind::Compensated(e)) => {
            state.context = decode_proto(&e.context_bytes)?;
            state.status = SagaStatus::Compensated;
        }
        Some(saga_event::Kind::Aborted(e)) => {
            state.status = SagaStatus::Failed;
            state.failed_compensation_step = Some(e.step_name);
            state.failed_compensation_reason = Some(e.reason);
        }
        None => {}
    }
    Ok(())
}
