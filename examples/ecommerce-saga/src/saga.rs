//! `CheckoutSaga` + `OrderGrpcService`: orchestrates `inventory-svc`, `payment-svc`,
//! and `order-svc` over `tonic` gRPC with automatic trace propagation, reverse-order
//! compensation on failure, Read-Model synchronization, and safe terminal compaction.

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use chronos_core::prelude::*;
use chronos_grpc::prelude::*;
use chronos_saga::prelude::*;
use tonic::service::interceptor::InterceptedService;
use tonic::transport::Channel;
use tonic::{Request, Response, Status};
use tracing::info;

use crate::order::{OrderAggregate, OrderCommand, OrderViewStore};
use crate::pb::inventory_service_client::InventoryServiceClient;
use crate::pb::order_service_server::OrderService;
use crate::pb::payment_service_client::PaymentServiceClient;
use crate::pb::{
    ChargePaymentRequest, CheckoutSagaContext, GetOrderRequest, OrderSummaryView,
    PlaceOrderRequest, PlaceOrderResponse, RefundPaymentRequest, ReleaseStockRequest,
    ReserveStockRequest,
};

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
        _metadata: &Metadata,
    ) -> Result<(), String> {
        let mut client = self.client.clone();
        let resp = client
            .reserve_stock(ReserveStockRequest {
                sku: ctx.sku.clone(),
                order_id: ctx.order_id.clone(),
                quantity: ctx.quantity,
            })
            .await
            .map_err(|status| status.message().to_owned())?
            .into_inner();
        ctx.reservation_id = resp.reservation_id;
        Ok(())
    }

    async fn compensate(
        &self,
        ctx: &mut CheckoutSagaContext,
        _metadata: &Metadata,
    ) -> Result<(), String> {
        let mut client = self.client.clone();
        client
            .release_stock(ReleaseStockRequest {
                sku: ctx.sku.clone(),
                order_id: ctx.order_id.clone(),
                quantity: ctx.quantity,
            })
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
        _metadata: &Metadata,
    ) -> Result<(), String> {
        let payment_id = format!("pay-{}", ctx.order_id);
        let mut client = self.client.clone();
        client
            .charge_payment(ChargePaymentRequest {
                payment_id: payment_id.clone(),
                order_id: ctx.order_id.clone(),
                customer_id: ctx.customer_id.clone(),
                amount_cents: ctx.total_cents,
            })
            .await
            .map_err(|status| status.message().to_owned())?;
        ctx.payment_id = payment_id;
        Ok(())
    }

    async fn compensate(
        &self,
        ctx: &mut CheckoutSagaContext,
        _metadata: &Metadata,
    ) -> Result<(), String> {
        if ctx.payment_id.is_empty() {
            return Ok(());
        }
        let mut client = self.client.clone();
        client
            .refund_payment(RefundPaymentRequest {
                payment_id: ctx.payment_id.clone(),
                reason: "checkout saga rollback".to_owned(),
            })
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

/// `tonic` gRPC server for `order-svc` combining CQRS commands, Read Model queries,
/// Saga orchestration, and safe terminal compaction.
pub struct OrderGrpcService<S, C> {
    store: Arc<S>,
    order_handler: Arc<CommandHandler<OrderAggregate, S, C>>,
    projection_runner: Arc<ProjectionRunner<S, C>>,
    views: OrderViewStore,
    saga_runner: Arc<SagaRunner<S>>,
    saga_definition: Arc<SagaDefinition<CheckoutSagaContext>>,
}

impl<S, C> OrderGrpcService<S, C>
where
    S: EventStore + 'static,
    C: CheckpointStore + 'static,
{
    /// Creates a new `OrderGrpcService`.
    #[must_use]
    pub fn new(
        store: Arc<S>,
        order_handler: Arc<CommandHandler<OrderAggregate, S, C>>,
        projection_runner: Arc<ProjectionRunner<S, C>>,
        views: OrderViewStore,
        saga_definition: SagaDefinition<CheckoutSagaContext>,
    ) -> Self {
        let saga_runner = Arc::new(SagaRunner::new(Arc::clone(&store)));
        Self {
            store,
            order_handler,
            projection_runner,
            views,
            saga_runner,
            saga_definition: Arc::new(saga_definition),
        }
    }
}

#[tonic::async_trait]
impl<S, C> OrderService for OrderGrpcService<S, C>
where
    S: EventStore + 'static,
    C: CheckpointStore + 'static,
{
    async fn place_order(
        &self,
        request: Request<PlaceOrderRequest>,
    ) -> Result<Response<PlaceOrderResponse>, Status> {
        let meta = request.chronos_metadata();
        let req = request.into_inner();

        // 1. Create the Order aggregate in PENDING state.
        self.order_handler
            .execute(
                &req.order_id,
                OrderCommand::Create {
                    customer_id: req.customer_id.clone(),
                    sku: req.sku.clone(),
                    quantity: req.quantity,
                    total_cents: req.total_cents,
                },
                meta.clone(),
            )
            .await
            .map_grpc_err()?;

        // 2. Run CheckoutSaga inside `with_metadata_scope` so downstream gRPC calls
        // automatically carry `x-correlation-id` and `traceparent`.
        let saga_id = format!("checkout-{}", req.order_id);
        let initial_ctx = CheckoutSagaContext {
            order_id: req.order_id.clone(),
            customer_id: req.customer_id,
            sku: req.sku,
            quantity: req.quantity,
            total_cents: req.total_cents,
            ..CheckoutSagaContext::default()
        };

        let outcome = with_metadata_scope(
            meta.clone(),
            self.saga_runner
                .execute(&self.saga_definition, &saga_id, initial_ctx, meta.clone()),
        )
        .await
        .map_grpc_err()?;

        let (status, detail) = match outcome {
            SagaOutcome::Completed { context, .. } => (
                "CONFIRMED".to_owned(),
                format!(
                    "reservation={}, payment={}",
                    context.reservation_id, context.payment_id
                ),
            ),
            SagaOutcome::Compensated {
                failed_step,
                failure_reason,
                compensated_steps,
                ..
            } => {
                // Cancel the Order aggregate now that inventory/payment rolled back.
                let cancel_reason = format!("{failed_step} failed: {failure_reason}");
                self.order_handler
                    .execute(
                        &req.order_id,
                        OrderCommand::Cancel {
                            order_id: req.order_id.clone(),
                            reason: cancel_reason.clone(),
                        },
                        meta.clone(),
                    )
                    .await
                    .map_grpc_err()?;
                (
                    "CANCELLED".to_owned(),
                    format!("{cancel_reason} (compensated: {compensated_steps:?})"),
                )
            }
            SagaOutcome::CompensationFailed {
                compensation_step,
                compensation_error,
                ..
            } => (
                "FAILED".to_owned(),
                format!("compensation `{compensation_step}` failed: {compensation_error}"),
            ),
        };

        // 3. Synchronize Read Model projection so checkpoints advance past the terminal event,
        // then safely compact the terminal Order stream down to 1 single checkpoint message!
        self.projection_runner.catch_up(100).await.map_grpc_err()?;
        let _ = self.order_handler.compact(&req.order_id, false).await;

        let loaded = self
            .store
            .load_stream(OrderAggregate::AGGREGATE_TYPE, &req.order_id)
            .await
            .map_grpc_err()?;
        let event_rows = if loaded.snapshot.is_some() {
            1 + loaded.events.len() as u64
        } else {
            loaded.events.len() as u64
        };

        info!(
            service = "order-svc",
            correlation_id = meta.correlation_id,
            order_id = req.order_id,
            status,
            detail,
            "completed PlaceOrder workflow"
        );

        Ok(Response::new(PlaceOrderResponse {
            order_id: req.order_id,
            status,
            detail,
            write_db_event_count: event_rows,
        }))
    }

    async fn get_order(
        &self,
        request: Request<GetOrderRequest>,
    ) -> Result<Response<OrderSummaryView>, Status> {
        let req = request.into_inner();
        let view = self
            .views
            .get(&req.order_id)
            .await
            .map_grpc_err()?
            .ok_or_else(|| {
                Status::not_found(format!("order `{}` not found in read model", req.order_id))
            })?;
        Ok(Response::new(view))
    }
}
