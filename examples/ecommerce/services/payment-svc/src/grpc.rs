//! `tonic` gRPC transport adapter for `payment-svc`.

use std::sync::Arc;
use std::time::Instant;

use chronos_core::prelude::*;
use chronos_grpc::prelude::*;
use ecommerce_contracts::payment::v1::payment_service_server::PaymentService;
use ecommerce_contracts::payment::v1::{
    ChargePaymentRequest, ChargePaymentResponse, RefundPaymentRequest, RefundPaymentResponse,
};
use tonic::{Request, Response, Status};
use tracing::{info, warn};

use crate::domain::{PaymentAggregate, PaymentCommand};

/// `tonic` gRPC service exposing `PaymentService` backed by a Chronos [`CommandHandler`].
#[derive(Debug)]
pub struct PaymentGrpcService<S, C> {
    handler: Arc<CommandHandler<PaymentAggregate, S, C>>,
    max_charge_cents: u64,
}

impl<S, C> PaymentGrpcService<S, C>
where
    S: EventStore + 'static,
    C: CheckpointStore + 'static,
{
    /// Creates a new [`PaymentGrpcService`] rejecting charges above `max_charge_cents`.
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
        let start = Instant::now();
        let meta = request.chronos_metadata();
        let req = request.into_inner();
        let idem_key = meta.idempotency_key.as_deref().unwrap_or("");

        info!(
            target: "chronos.flow",
            correlation_id = %meta.correlation_id,
            traceparent = %meta.traceparent,
            from = "order-svc",
            to = "payment-svc",
            protocol = "gRPC",
            kind = "request",
            summary = %format!("ChargePayment (${}.{:02})", req.amount_cents / 100, req.amount_cents % 100),
            rpc = "PaymentService/ChargePayment",
            payment_id = %req.payment_id,
            order_id = %req.order_id,
            customer_id = %req.customer_id,
            amount_cents = req.amount_cents,
            limit_cents = self.max_charge_cents,
            idempotency_key = idem_key,
            "received ChargePayment"
        );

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

        let elapsed = u64::try_from(start.elapsed().as_millis()).unwrap_or(u64::MAX);
        match res {
            Ok(exec) => {
                let summary = if exec.append.deduplicated {
                    format!("DEDUP CHARGED ({})", req.payment_id)
                } else {
                    format!("CHARGED ({})", req.payment_id)
                };
                info!(
                    target: "chronos.flow",
                    correlation_id = %meta.correlation_id,
                    traceparent = %meta.traceparent,
                    from = "payment-svc",
                    to = "order-svc",
                    protocol = "gRPC",
                    kind = "response",
                    summary = %summary,
                    duration_ms = elapsed,
                    payment_id = %req.payment_id,
                    status = "CHARGED",
                    amount_cents = req.amount_cents,
                    deduplicated = exec.append.deduplicated,
                    idempotency_key = idem_key,
                    "charged payment"
                );
                Ok(Response::new(ChargePaymentResponse {
                    payment_id: req.payment_id,
                    status: "CHARGED".to_owned(),
                }))
            }
            Err(err) => {
                warn!(
                    target: "chronos.flow",
                    correlation_id = %meta.correlation_id,
                    traceparent = %meta.traceparent,
                    from = "payment-svc",
                    to = "order-svc",
                    protocol = "gRPC",
                    kind = "error",
                    summary = %format!("DECLINED: {err}"),
                    duration_ms = elapsed,
                    payment_id = %req.payment_id,
                    status = "DECLINED",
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
        let start = Instant::now();
        let meta = request.chronos_metadata();
        let req = request.into_inner();
        let idem_key = meta.idempotency_key.as_deref().unwrap_or("");

        info!(
            target: "chronos.flow",
            correlation_id = %meta.correlation_id,
            traceparent = %meta.traceparent,
            from = "order-svc",
            to = "payment-svc",
            protocol = "Saga",
            kind = "compensate",
            summary = %format!("Compensate: RefundPayment ({})", req.payment_id),
            rpc = "PaymentService/RefundPayment",
            payment_id = %req.payment_id,
            reason = %req.reason,
            idempotency_key = idem_key,
            "received RefundPayment compensation"
        );

        let exec = self
            .handler
            .execute(
                &req.payment_id,
                PaymentCommand::Refund { reason: req.reason },
                meta.clone(),
            )
            .await
            .map_grpc_err()?;

        let elapsed = u64::try_from(start.elapsed().as_millis()).unwrap_or(u64::MAX);
        info!(
            target: "chronos.flow",
            correlation_id = %meta.correlation_id,
            traceparent = %meta.traceparent,
            from = "payment-svc",
            to = "order-svc",
            protocol = "gRPC",
            kind = "response",
            summary = %format!("REFUNDED ({})", req.payment_id),
            duration_ms = elapsed,
            payment_id = %req.payment_id,
            status = "REFUNDED",
            deduplicated = exec.append.deduplicated,
            "compensated: refunded payment"
        );

        Ok(Response::new(RefundPaymentResponse {
            payment_id: req.payment_id,
            status: "REFUNDED".to_owned(),
        }))
    }
}
