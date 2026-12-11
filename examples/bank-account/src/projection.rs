//! Zero-Extra-DB CQRS projection materializing [`BankAccountState`] into an
//! [`InMemoryReadStore`] warmed automatically on startup from the Event Store.

use std::sync::Arc;

use async_trait::async_trait;
use chronos_core::prelude::*;
use chronos_proto::decode_proto;
use chronos_proto::v1::EventEnvelope;

use crate::domain::BankAccount;
use crate::proto::{BankAccountEvent, BankAccountState, bank_account_event};

/// Canonical projection name used in [`CheckpointStore`].
pub const ACCOUNT_BALANCES_PROJECTION: &str = "bank_account_balances";

/// In-memory CQRS projection guarded by per-row `last_global_sequence` replay checks.
#[derive(Debug, Clone)]
pub struct AccountBalanceProjection {
    views: Arc<InMemoryReadStore<String, BankAccountState>>,
}

impl AccountBalanceProjection {
    /// Creates a new [`AccountBalanceProjection`] writing into `views`.
    #[must_use]
    pub const fn new(views: Arc<InMemoryReadStore<String, BankAccountState>>) -> Self {
        Self { views }
    }
}

#[async_trait]
impl Projection for AccountBalanceProjection {
    fn name(&self) -> &'static str {
        ACCOUNT_BALANCES_PROJECTION
    }

    async fn handle_event(&self, envelope: &EventEnvelope) -> Result<(), ChronosError> {
        if envelope.aggregate_type != BankAccount::AGGREGATE_TYPE {
            return Ok(());
        }

        let event: BankAccountEvent = decode_proto(&envelope.payload)?;
        let seq = envelope.global_sequence;

        let _ = self
            .views
            .apply_at(
                envelope.aggregate_id.clone(),
                seq,
                BankAccountState::default,
                |view| match &event.kind {
                    Some(bank_account_event::Kind::Opened(ev)) => {
                        view.account_id.clone_from(&ev.account_id);
                        view.owner.clone_from(&ev.owner);
                        view.balance_cents = ev.initial_balance_cents;
                        view.opened = true;
                    }
                    Some(bank_account_event::Kind::Deposited(ev)) => {
                        view.balance_cents = view.balance_cents.saturating_add(ev.amount_cents);
                        view.tx_count += 1;
                    }
                    Some(bank_account_event::Kind::Withdrawn(ev)) => {
                        view.balance_cents = view.balance_cents.saturating_sub(ev.amount_cents);
                        view.tx_count += 1;
                    }
                    None => {}
                },
            )
            .await;

        Ok(())
    }

    async fn handle_compacted_state(&self, envelope: &EventEnvelope) -> Result<(), ChronosError> {
        if envelope.aggregate_type != BankAccount::AGGREGATE_TYPE {
            return Ok(());
        }
        let state: BankAccountState = decode_proto(&envelope.payload)?;
        let _ = self
            .views
            .upsert_at(
                envelope.aggregate_id.clone(),
                envelope.global_sequence,
                state,
            )
            .await;
        Ok(())
    }

    async fn reset(&self) -> Result<(), ChronosError> {
        self.views.clear().await;
        Ok(())
    }
}
