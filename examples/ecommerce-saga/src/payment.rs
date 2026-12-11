//! `payment-svc`: Event-sourced payment microservice over `tonic` gRPC.
//! Declines charges above `max_charge_cents` to demonstrate Saga rollback cleanly.

use std::sync::Arc;

use chronos_core::prelude::*;
use chronos_grpc::prelude::*;
use thiserror::Error;
use tonic::{Request, Response, Status};
use tracing::{info, warn};

use crate::pb::payment_domain_event::Kind;
use crate::pb::payment_service_server::PaymentService;
use crate::pb::{
    ChargePaymentRequest, ChargePaymentResponse, PaymentCharged, PaymentDomainEvent,
    PaymentRefunded, PaymentSnapshot, RefundPaymentRequest, RefundPaymentResponse,
};

impl DomainEvent for PaymentDomainEvent {
    fn event_type(&self) -> &'static str {
        match &self.kind {
            Some(Kind::Charged(_)) => "ecommerce.payment.v1.PaymentCharged",
            Some(Kind::Refunded(_)) => "ecommerce.payment.v1.PaymentRefunded",
            None => "ecommerce.payment.v1.Unknown",
        }
    }
}

/// Write-side event-sourced payment aggregate.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct PaymentAggregate {
    /// Order ID paid by this payment.
    pub order_id: String,
    /// Customer ID billed.
    pub customer_id: String,
    /// Amount charged in cents.
    pub amount_cents: u64,
    /// Whether the charge succeeded.
    pub charged: bool,
    /// Whether the charge was later refunded.
    pub refunded: bool,
}

/// Commands accepted by [`PaymentAggregate`].
pub enum PaymentCommand {
    /// Charges a customer up to `limit_cents`.
    Charge {
        /// Order identifier.
        order_id: String,
        /// Customer identifier.
        customer_id: String,
        /// Amount to charge in cents.
        amount_cents: u64,
        /// Maximum permitted charge in cents (charges above this are declined).
        limit_cents: u64,
    },
    /// Refunds a previously charged payment during Saga compensation.
    Refund {
        /// Human-readable refund reason.
        reason: String,
    },
}

/// Domain errors returned by [`PaymentAggregate`].
#[derive(Debug, Error)]
pub enum PaymentError {
    /// Payment exceeded the configured authorization limit.
    #[error("card declined: amount {amount_cents} cents exceeds limit of {limit_cents} cents")]
    Declined {
        /// Requested amount in cents.
        amount_cents: u64,
        /// Configured limit in cents.
        limit_cents: u64,
    },
    /// Payment was already charged.
    #[error("payment already charged")]
    AlreadyCharged,
    /// Cannot refund a payment that was never charged.
    #[error("payment has not been charged")]
    NotCharged,
}

impl Aggregate for PaymentAggregate {
    type Command = PaymentCommand;
    type Event = PaymentDomainEvent;
    type ExternalEvent = NoExternalEvent;
    type Snapshot = PaymentSnapshot;
    type Error = PaymentError;

    const AGGREGATE_TYPE: &'static str = "payment";
    const SNAPSHOT_TYPE: &'static str = "ecommerce.payment.v1.PaymentSnapshot";

    fn handle(&self, command: Self::Command) -> Result<CommandOutcome<Self>, Self::Error> {
        match command {
            PaymentCommand::Charge {
                order_id,
                customer_id,
                amount_cents,
                limit_cents,
            } => {
                if self.charged {
                    return Err(PaymentError::AlreadyCharged);
                }
                if amount_cents > limit_cents {
                    return Err(PaymentError::Declined {
                        amount_cents,
                        limit_cents,
                    });
                }
                Ok(CommandOutcome::internal(vec![PaymentDomainEvent {
                    kind: Some(Kind::Charged(PaymentCharged {
                        order_id,
                        customer_id,
                        amount_cents,
                    })),
                }]))
            }
            PaymentCommand::Refund { reason } => {
                if !self.charged {
                    return Err(PaymentError::NotCharged);
                }
                Ok(CommandOutcome::internal(vec![PaymentDomainEvent {
                    kind: Some(Kind::Refunded(PaymentRefunded { reason })),
                }]))
            }
        }
    }

    fn apply(&mut self, event: &Self::Event) {
        match &event.kind {
            Some(Kind::Charged(e)) => {
                self.order_id.clone_from(&e.order_id);
                self.customer_id.clone_from(&e.customer_id);
                self.amount_cents = e.amount_cents;
                self.charged = true;
            }
            Some(Kind::Refunded(_)) => {
                self.refunded = true;
            }
            None => {}
        }
    }

    fn to_snapshot(&self) -> Self::Snapshot {
        PaymentSnapshot {
            order_id: self.order_id.clone(),
            customer_id: self.customer_id.clone(),
            amount_cents: self.amount_cents,
            charged: self.charged,
            refunded: self.refunded,
        }
    }

    fn from_snapshot(s: Self::Snapshot) -> Self {
        Self {
            order_id: s.order_id,
            customer_id: s.customer_id,
            amount_cents: s.amount_cents,
            charged: s.charged,
            refunded: s.refunded,
        }
    }

    fn is_terminal(&self) -> bool {
        self.refunded
    }
}

/// `tonic` gRPC server for `payment-svc`.
pub struct PaymentGrpcService<S, C> {
    handler: Arc<CommandHandler<PaymentAggregate, S, C>>,
    max_charge_cents: u64,
}

impl<S, C> PaymentGrpcService<S, C>
where
    S: EventStore + 'static,
    C: CheckpointStore + 'static,
{
    /// Creates a new `PaymentGrpcService` rejecting charges above `max_charge_cents`.
    #[must_use]
    pub fn new(
        handler: Arc<CommandHandler<PaymentAggregate, S, C>>,
        max_charge_cents: u64,
    ) -> Self {
        Self {
            handler,
            max_charge_cents,
        }
    }
}

#[tonic::async_trait]
impl<S, C> PaymentService for PaymentGrpcService<S, C>
where
    S: EventStore + 'static,
    C: CheckpointStore + 'static,
{
    async fn charge_payment(
        &self,
        request: Request<ChargePaymentRequest>,
    ) -> Result<Response<ChargePaymentResponse>, Status> {
        let meta = request.chronos_metadata();
        let req = request.into_inner();

        let res = self
            .handler
            .execute(
                &req.payment_id,
                PaymentCommand::Charge {
                    order_id: req.order_id.clone(),
                    customer_id: req.customer_id,
                    amount_cents: req.amount_cents,
                    limit_cents: self.max_charge_cents,
                },
                meta.clone(),
            )
            .await;

        match res {
            Ok(_) => {
                info!(
                    service = "payment-svc",
                    correlation_id = meta.correlation_id,
                    payment_id = req.payment_id,
                    order_id = req.order_id,
                    amount_cents = req.amount_cents,
                    "charged payment"
                );
                Ok(Response::new(ChargePaymentResponse {
                    payment_id: req.payment_id,
                    status: "CHARGED".to_owned(),
                }))
            }
            Err(err) => {
                warn!(
                    service = "payment-svc",
                    correlation_id = meta.correlation_id,
                    payment_id = req.payment_id,
                    error = %err,
                    "payment declined"
                );
                Err(err.into_status())
            }
        }
    }

    async fn refund_payment(
        &self,
        request: Request<RefundPaymentRequest>,
    ) -> Result<Response<RefundPaymentResponse>, Status> {
        let meta = request.chronos_metadata();
        let req = request.into_inner();
        self.handler
            .execute(
                &req.payment_id,
                PaymentCommand::Refund { reason: req.reason },
                meta.clone(),
            )
            .await
            .map_grpc_err()?;

        info!(
            service = "payment-svc",
            correlation_id = meta.correlation_id,
            payment_id = req.payment_id,
            "compensated: refunded payment"
        );

        Ok(Response::new(RefundPaymentResponse {
            payment_id: req.payment_id,
            status: "REFUNDED".to_owned(),
        }))
    }
}
