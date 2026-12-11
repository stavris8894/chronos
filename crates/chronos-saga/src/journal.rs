//! Internal Protobuf journal events persisted in [`chronos_core::store::EventStore`]
//! for durable, event-sourced Saga state machines.

use chronos_core::event::DomainEvent;

/// Protobuf-encoded Saga lifecycle event stored in the Write DB's `EventStore`.
#[derive(Clone, PartialEq, prost::Message)]
pub(crate) struct SagaJournalEvent {
    #[prost(oneof = "saga_event::Kind", tags = "1, 2, 3, 4, 5, 6, 7, 8")]
    pub kind: Option<saga_event::Kind>,
}

pub(crate) mod saga_event {
    #[derive(Clone, PartialEq, prost::Oneof)]
    pub enum Kind {
        #[prost(message, tag = "1")]
        Started(super::SagaStarted),
        #[prost(message, tag = "2")]
        StepSucceeded(super::StepSucceeded),
        #[prost(message, tag = "3")]
        StepFailed(super::StepFailed),
        #[prost(message, tag = "4")]
        CompensationSucceeded(super::CompensationSucceeded),
        #[prost(message, tag = "5")]
        CompensationFailed(super::CompensationFailed),
        #[prost(message, tag = "6")]
        Completed(super::SagaCompleted),
        #[prost(message, tag = "7")]
        Compensated(super::SagaCompensated),
        #[prost(message, tag = "8")]
        Aborted(super::SagaAborted),
    }
}

#[derive(Clone, PartialEq, prost::Message)]
pub(crate) struct SagaStarted {
    #[prost(bytes = "vec", tag = "1")]
    pub context_bytes: Vec<u8>,
}

#[derive(Clone, PartialEq, prost::Message)]
pub(crate) struct StepSucceeded {
    #[prost(string, tag = "1")]
    pub step_name: String,
    #[prost(bytes = "vec", tag = "2")]
    pub context_bytes: Vec<u8>,
}

#[derive(Clone, PartialEq, prost::Message)]
pub(crate) struct StepFailed {
    #[prost(string, tag = "1")]
    pub step_name: String,
    #[prost(string, tag = "2")]
    pub reason: String,
}

#[derive(Clone, PartialEq, prost::Message)]
pub(crate) struct CompensationSucceeded {
    #[prost(string, tag = "1")]
    pub step_name: String,
    #[prost(bytes = "vec", tag = "2")]
    pub context_bytes: Vec<u8>,
}

#[derive(Clone, PartialEq, prost::Message)]
pub(crate) struct CompensationFailed {
    #[prost(string, tag = "1")]
    pub step_name: String,
    #[prost(string, tag = "2")]
    pub reason: String,
}

#[derive(Clone, PartialEq, prost::Message)]
pub(crate) struct SagaCompleted {
    #[prost(bytes = "vec", tag = "1")]
    pub context_bytes: Vec<u8>,
}

#[derive(Clone, PartialEq, prost::Message)]
pub(crate) struct SagaCompensated {
    #[prost(bytes = "vec", tag = "1")]
    pub context_bytes: Vec<u8>,
}

#[derive(Clone, PartialEq, prost::Message)]
pub(crate) struct SagaAborted {
    #[prost(string, tag = "1")]
    pub step_name: String,
    #[prost(string, tag = "2")]
    pub reason: String,
}

impl DomainEvent for SagaJournalEvent {
    fn event_type(&self) -> &'static str {
        match &self.kind {
            Some(saga_event::Kind::Started(_)) => "chronos.saga.v1.SagaStarted",
            Some(saga_event::Kind::StepSucceeded(_)) => "chronos.saga.v1.StepSucceeded",
            Some(saga_event::Kind::StepFailed(_)) => "chronos.saga.v1.StepFailed",
            Some(saga_event::Kind::CompensationSucceeded(_)) => {
                "chronos.saga.v1.CompensationSucceeded"
            }
            Some(saga_event::Kind::CompensationFailed(_)) => "chronos.saga.v1.CompensationFailed",
            Some(saga_event::Kind::Completed(_)) => "chronos.saga.v1.SagaCompleted",
            Some(saga_event::Kind::Compensated(_)) => "chronos.saga.v1.SagaCompensated",
            Some(saga_event::Kind::Aborted(_)) => "chronos.saga.v1.SagaAborted",
            None => "chronos.saga.v1.Unknown",
        }
    }
}
