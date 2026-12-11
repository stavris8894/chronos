//! `CheckoutSaga`: stateful Saga orchestrating `inventory-svc`, `payment-svc`,
//! and `order-svc` over `tonic` gRPC with automatic trace & step-scoped
//! `x-idempotency-key` propagation and reverse-order compensation.

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use chronos_core::prelude::*;
use chronos_grpc::prelude::*;
use chronos_saga::prelude::*;
use ecommerce_contracts::inventory::v1::inventory_service_client::InventoryServiceClient;
use ecommerce_contracts::inventory::v1::{ReleaseStockRequest, ReserveStockRequest};
use ecommerce_contracts::payment::v1::payment_service_client::PaymentServiceClient;
use ecommerce_contracts::payment::v1::{ChargePaymentRequest, RefundPaymentRequest};
use tonic::service::interceptor::InterceptedService;
use tonic::transport::Channel;

use crate::domain::{OrderAggregate, OrderCommand};
use crate::internal_pb::CheckoutSagaContext;

/// `tonic` gRPC client type equipped with Chronos's task-local [`ClientMetadataInterceptor`].
pub type PropagatingChannel = InterceptedService<Channel, ClientMetadataInterceptor>;

/// Step 1: Calls `inventory-svc::ReserveStock` (forward) and `ReleaseStock` (compensate).
pub struct ReserveInventoryStep {
    client: InventoryServiceClient<PropagatingChannel>,
}

impl ReserveInventoryStep {
    /// Creates a new step backed by an intercepted gRPC channel to `inventory-svc`.
    #[must_use]
    pub fn new(channel: Channel) -> Self {
        let intercepted =
            InterceptedService::new(channel, ClientMetadataInterceptor::from_task_local());
        Self {
            client: InventoryServiceClient::new(intercepted),
        }
    }
}

#[async_trait]
impl SagaStep<CheckoutSagaContext> for ReserveInventoryStep {
    fn name(&self) -> &'static str {
        "reserve_inventory"
    }

    fn timeout(&self) -> Option<Duration> {
        Some(Duration::from_secs(5))
    }

    async fn execute(
        &self,
        ctx: &mut CheckoutSagaContext,
        metadata: &Metadata,
    ) -> Result<(), String> {
        let mut client = self.client.clone();
        let req = ReserveStockRequest {
            sku: ctx.sku.clone(),
            order_id: ctx.order_id.clone(),
            quantity: ctx.quantity,
        };
        let resp = with_metadata_scope(metadata.clone(), client.reserve_stock(req))
            .await
            .map_err(|status| status.message().to_owned())?
            .into_inner();
        ctx.reservation_id = resp.reservation_id;
        Ok(())
    }

    async fn compensate(
        &self,
        ctx: &mut CheckoutSagaContext,
        metadata: &Metadata,
    ) -> Result<(), String> {
        let mut client = self.client.clone();
        let req = ReleaseStockRequest {
            sku: ctx.sku.clone(),
            order_id: ctx.order_id.clone(),
            quantity: ctx.quantity,
        };
        with_metadata_scope(metadata.clone(), client.release_stock(req))
            .await
            .map_err(|status| status.message().to_owned())?;
        ctx.reservation_id.clear();
        Ok(())
    }
}

/// Step 2: Calls `payment-svc::ChargePayment` (forward) and `RefundPayment` (compensate).
pub struct ChargePaymentStep {
    client: PaymentServiceClient<PropagatingChannel>,
}

impl ChargePaymentStep {
    /// Creates a new step backed by an intercepted gRPC channel to `payment-svc`.
    #[must_use]
    pub fn new(channel: Channel) -> Self {
        let intercepted =
            InterceptedService::new(channel, ClientMetadataInterceptor::from_task_local());
        Self {
            client: PaymentServiceClient::new(intercepted),
        }
    }
}

#[async_trait]
impl SagaStep<CheckoutSagaContext> for ChargePaymentStep {
    fn name(&self) -> &'static str {
        "charge_payment"
    }

    fn timeout(&self) -> Option<Duration> {
        Some(Duration::from_secs(5))
    }

    async fn execute(
        &self,
        ctx: &mut CheckoutSagaContext,
        metadata: &Metadata,
    ) -> Result<(), String> {
        let payment_id = format!("pay-{}", ctx.order_id);
        let mut client = self.client.clone();
        let req = ChargePaymentRequest {
            payment_id: payment_id.clone(),
            order_id: ctx.order_id.clone(),
            customer_id: ctx.customer_id.clone(),
            amount_cents: ctx.total_cents,
        };
        with_metadata_scope(metadata.clone(), client.charge_payment(req))
            .await
            .map_err(|status| status.message().to_owned())?;
        ctx.payment_id = payment_id;
        Ok(())
    }

    async fn compensate(
        &self,
        ctx: &mut CheckoutSagaContext,
        metadata: &Metadata,
    ) -> Result<(), String> {
        if ctx.payment_id.is_empty() {
            return Ok(());
        }
        let mut client = self.client.clone();
        let req = RefundPaymentRequest {
            payment_id: ctx.payment_id.clone(),
            reason: "checkout saga rollback".to_owned(),
        };
        with_metadata_scope(metadata.clone(), client.refund_payment(req))
            .await
            .map_err(|status| status.message().to_owned())?;
        ctx.payment_id.clear();
        Ok(())
    }
}

/// Step 3: Confirms the `OrderAggregate` (forward) or cancels it (compensate).
pub struct ConfirmOrderStep<S, C> {
    order_handler: Arc<CommandHandler<OrderAggregate, S, C>>,
}

impl<S, C> ConfirmOrderStep<S, C> {
    /// Creates a new step operating on `order_handler`.
    #[must_use]
    pub fn new(order_handler: Arc<CommandHandler<OrderAggregate, S, C>>) -> Self {
        Self { order_handler }
    }
}

#[async_trait]
impl<S, C> SagaStep<CheckoutSagaContext> for ConfirmOrderStep<S, C>
where
    S: EventStore + 'static,
    C: CheckpointStore + 'static,
{
    fn name(&self) -> &'static str {
        "confirm_order"
    }

    async fn execute(
        &self,
        ctx: &mut CheckoutSagaContext,
        metadata: &Metadata,
    ) -> Result<(), String> {
        self.order_handler
            .execute(
                &ctx.order_id,
                OrderCommand::Confirm {
                    order_id: ctx.order_id.clone(),
                    reservation_id: ctx.reservation_id.clone(),
                    payment_id: ctx.payment_id.clone(),
                },
                metadata.clone(),
            )
            .await
            .map(|_| ())
            .map_err(|err| err.to_string())
    }

    async fn compensate(
        &self,
        ctx: &mut CheckoutSagaContext,
        metadata: &Metadata,
    ) -> Result<(), String> {
        self.order_handler
            .execute(
                &ctx.order_id,
                OrderCommand::Cancel {
                    order_id: ctx.order_id.clone(),
                    reason: "checkout saga compensation".to_owned(),
                },
                metadata.clone(),
            )
            .await
            .map(|_| ())
            .map_err(|err| err.to_string())
    }
}

/// Builds the 3-step `ecommerce_checkout` [`SagaDefinition`].
#[must_use]
pub fn build_checkout_saga<S, C>(
    inventory_channel: Channel,
    payment_channel: Channel,
    order_handler: Arc<CommandHandler<OrderAggregate, S, C>>,
) -> SagaDefinition<CheckoutSagaContext>
where
    S: EventStore + 'static,
    C: CheckpointStore + 'static,
{
    SagaDefinition::new("ecommerce_checkout")
        .step(ReserveInventoryStep::new(inventory_channel))
        .step(ChargePaymentStep::new(payment_channel))
        .step(ConfirmOrderStep::new(order_handler))
}
