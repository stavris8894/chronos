//! Event-sourced `BankAccount` aggregate demonstrating pure command validation,
//! Protobuf event replay, and `SnapshotEvery(5)` non-destructive snapshotting.

use chronos_core::prelude::*;
use thiserror::Error;

use crate::proto::{
    AccountOpened, BankAccountEvent, BankAccountState, FundsDeposited, FundsWithdrawn,
    bank_account_event,
};

impl DomainEvent for BankAccountEvent {
    fn event_type(&self) -> &'static str {
        match &self.kind {
            Some(bank_account_event::Kind::Opened(_)) => "bank.v1.AccountOpened",
            Some(bank_account_event::Kind::Deposited(_)) => "bank.v1.FundsDeposited",
            Some(bank_account_event::Kind::Withdrawn(_)) => "bank.v1.FundsWithdrawn",
            None => "bank.v1.Unknown",
        }
    }
}

/// Commands accepted by [`BankAccount`].
#[derive(Debug, Clone)]
pub enum BankCommand {
    /// Open a new bank account with an optional opening balance.
    Open {
        /// Unique account ID.
        account_id: String,
        /// Account holder name.
        owner: String,
        /// Opening balance in cents.
        initial_balance_cents: u64,
    },
    /// Deposit funds into an open account.
    Deposit {
        /// Amount in cents (must be > 0).
        amount_cents: u64,
    },
    /// Withdraw funds from an open account.
    Withdraw {
        /// Amount in cents (must be > 0 and <= current balance).
        amount_cents: u64,
    },
}

/// Domain validation errors rejected before persisting any events.
#[derive(Debug, Error, PartialEq, Eq)]
pub enum BankError {
    /// Account was already opened.
    #[error("account `{0}` already exists")]
    AlreadyOpened(String),
    /// Operation attempted on a non-existent account.
    #[error("account not opened")]
    NotOpened,
    /// Deposit/withdrawal amount must be positive.
    #[error("amount must be greater than zero")]
    InvalidAmount,
    /// Withdrawal exceeds available balance.
    #[error("insufficient funds: balance is {balance_cents} cents, requested {requested_cents}")]
    InsufficientFunds {
        /// Current available balance in cents.
        balance_cents: u64,
        /// Requested withdrawal in cents.
        requested_cents: u64,
    },
}

/// Event-sourced Bank Account aggregate.
#[derive(Debug, Default, Clone)]
pub struct BankAccount {
    /// Account identifier.
    pub account_id: String,
    /// Owner display name.
    pub owner: String,
    /// Current balance in cents.
    pub balance_cents: u64,
    /// Number of deposits/withdrawals applied.
    pub tx_count: u64,
    /// Whether `AccountOpened` has been applied.
    pub opened: bool,
}

impl Aggregate for BankAccount {
    type Command = BankCommand;
    type Event = BankAccountEvent;
    type ExternalEvent = NoExternalEvent;
    type Snapshot = BankAccountState;
    type Error = BankError;

    const AGGREGATE_TYPE: &'static str = "bank_account";
    const SNAPSHOT_TYPE: &'static str = "bank.v1.BankAccountState";

    fn handle(&self, cmd: Self::Command) -> Result<CommandOutcome<Self>, Self::Error> {
        match cmd {
            BankCommand::Open {
                account_id,
                owner,
                initial_balance_cents,
            } => {
                if self.opened {
                    return Err(BankError::AlreadyOpened(self.account_id.clone()));
                }
                Ok(CommandOutcome::internal(vec![BankAccountEvent {
                    kind: Some(bank_account_event::Kind::Opened(AccountOpened {
                        account_id,
                        owner,
                        initial_balance_cents,
                    })),
                }]))
            }
            BankCommand::Deposit { amount_cents } => {
                if !self.opened {
                    return Err(BankError::NotOpened);
                }
                if amount_cents == 0 {
                    return Err(BankError::InvalidAmount);
                }
                Ok(CommandOutcome::internal(vec![BankAccountEvent {
                    kind: Some(bank_account_event::Kind::Deposited(FundsDeposited {
                        amount_cents,
                    })),
                }]))
            }
            BankCommand::Withdraw { amount_cents } => {
                if !self.opened {
                    return Err(BankError::NotOpened);
                }
                if amount_cents == 0 {
                    return Err(BankError::InvalidAmount);
                }
                if amount_cents > self.balance_cents {
                    return Err(BankError::InsufficientFunds {
                        balance_cents: self.balance_cents,
                        requested_cents: amount_cents,
                    });
                }
                Ok(CommandOutcome::internal(vec![BankAccountEvent {
                    kind: Some(bank_account_event::Kind::Withdrawn(FundsWithdrawn {
                        amount_cents,
                    })),
                }]))
            }
        }
    }

    fn apply(&mut self, event: &Self::Event) {
        match &event.kind {
            Some(bank_account_event::Kind::Opened(ev)) => {
                self.account_id.clone_from(&ev.account_id);
                self.owner.clone_from(&ev.owner);
                self.balance_cents = ev.initial_balance_cents;
                self.opened = true;
            }
            Some(bank_account_event::Kind::Deposited(ev)) => {
                self.balance_cents = self.balance_cents.saturating_add(ev.amount_cents);
                self.tx_count += 1;
            }
            Some(bank_account_event::Kind::Withdrawn(ev)) => {
                self.balance_cents = self.balance_cents.saturating_sub(ev.amount_cents);
                self.tx_count += 1;
            }
            None => {}
        }
    }

    fn to_snapshot(&self) -> Self::Snapshot {
        BankAccountState {
            account_id: self.account_id.clone(),
            owner: self.owner.clone(),
            balance_cents: self.balance_cents,
            tx_count: self.tx_count,
            opened: self.opened,
        }
    }

    fn from_snapshot(state: Self::Snapshot) -> Self {
        Self {
            account_id: state.account_id,
            owner: state.owner,
            balance_cents: state.balance_cents,
            tx_count: state.tx_count,
            opened: state.opened,
        }
    }
}
