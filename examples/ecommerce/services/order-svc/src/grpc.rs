//! `tonic` gRPC transport adapter for `order-svc`.

use std::sync::Arc;
use std::time::Instant;

use chronos_core::prelude::*;
use chronos_grpc::prelude::*;
use chronos_saga::prelude::*;
use ecommerce_contracts::order::v1::order_service_server::OrderService;
use ecommerce_contracts::order::v1::{
    GetOrderRequest, ListOrdersRequest, ListOrdersResponse, OrderSummaryView, PlaceOrderRequest,
    PlaceOrderResponse, RebuildReadModelRequest, RebuildReadModelResponse,
};
use tonic::{Request, Response, Status};
use tracing::info;

use crate::domain::{OrderAggregate, OrderCommand};
use crate::internal_pb::CheckoutSagaContext;
use crate::projection::{ORDER_SUMMARY_PROJECTION_NAME, OrderViewStore};

/// `tonic` gRPC server for `order-svc` combining CQRS commands, Read Model queries,
/// Saga orchestration, write-side idempotency, and safe terminal compaction.
#[derive(Debug)]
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
    /// Creates a new [`OrderGrpcService`].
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
    #[allow(clippy::too_many_lines)]
    async fn place_order(
        &self,
        request: Request<PlaceOrderRequest>,
    ) -> Result<Response<PlaceOrderResponse>, Status> {
        let start = Instant::now();
        let meta = request.chronos_metadata();
        let req = request.into_inner();
        let idem_key = meta.idempotency_key.as_deref().unwrap_or("");

        info!(
            target: "chronos.flow",
            correlation_id = %meta.correlation_id,
            traceparent = %meta.traceparent,
            from = "client",
            to = "order-svc",
            protocol = "gRPC",
            kind = "request",
            summary = %format!(
                "PlaceOrder ({} x{}, ${}.{:02})",
                req.sku,
                req.quantity,
                req.total_cents / 100,
                req.total_cents % 100
            ),
            rpc = "OrderService/PlaceOrder",
            order_id = %req.order_id,
            customer_id = %req.customer_id,
            sku = %req.sku,
            quantity = req.quantity,
            total_cents = req.total_cents,
            idempotency_key = idem_key,
            "received PlaceOrder"
        );

        // 1. Create the Order aggregate in PENDING state (idempotent if `x-idempotency-key` matches).
        let create_res = self
            .order_handler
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

        let is_dedup_retry = create_res.append.deduplicated;

        if is_dedup_retry {
            info!(
                target: "chronos.flow",
                correlation_id = %meta.correlation_id,
                traceparent = %meta.traceparent,
                from = "order-svc",
                to = "write-db",
                protocol = "Idempotency",
                kind = "compensate",
                summary = %format!("DEDUP Hit: OrderCreated ({} · chronos_idempotency)", req.order_id),
                aggregate = %format!("order/{}", req.order_id),
                idempotency_key = idem_key,
                deduplicated = true,
                original_version = create_res.append.new_version,
                explanation = "Write-side idempotency key already committed — skipping duplicate writes & outbox!",
                "deduplicated OrderCreated"
            );
        } else {
            info!(
                target: "chronos.flow",
                correlation_id = %meta.correlation_id,
                traceparent = %meta.traceparent,
                from = "order-svc",
                to = "write-db",
                protocol = "WriteDB",
                kind = "event",
                summary = %format!("Append OrderCreated ({} v1)", req.order_id),
                aggregate = %format!("order/{}", req.order_id),
                event_type = "ecommerce.order.v1.OrderCreated",
                version = 1u64,
                idempotency_key = idem_key,
                "appended OrderCreated"
            );
        }

        // 2. Run (or idempotently resume) CheckoutSaga inside `with_metadata_scope`.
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
            self.saga_runner.execute_or_resume(
                &self.saga_definition,
                &saga_id,
                initial_ctx,
                meta.clone(),
            ),
        )
        .await
        .map_grpc_err()?;

        let (status, detail) = match outcome {
            SagaOutcome::Completed { context, .. } => {
                if !is_dedup_retry {
                    info!(
                        target: "chronos.flow",
                        correlation_id = %meta.correlation_id,
                        traceparent = %meta.traceparent,
                        from = "order-svc",
                        to = "write-db",
                        protocol = "WriteDB",
                        kind = "event",
                        summary = %format!("Append OrderConfirmed + CloudEvent Outbox ({} v2)", req.order_id),
                        aggregate = %format!("order/{}", req.order_id),
                        event_type = "ecommerce.order.v1.OrderConfirmed",
                        outbox_cloudevent = "ecommerce.integration.v1.OrderConfirmed",
                        reservation_id = %context.reservation_id,
                        payment_id = %context.payment_id,
                        "appended OrderConfirmed"
                    );
                }
                (
                    "CONFIRMED".to_owned(),
                    format!(
                        "reservation={}, payment={}",
                        context.reservation_id, context.payment_id
                    ),
                )
            }
            SagaOutcome::Compensated {
                failed_step,
                failure_reason,
                compensated_steps,
                ..
            } => {
                let cancel_reason = format!("{failed_step} failed: {failure_reason}");
                let cancel_meta = meta
                    .clone()
                    .idempotency_key(format!("order:{}:cancel", req.order_id));
                let cancel_res = self
                    .order_handler
                    .execute(
                        &req.order_id,
                        OrderCommand::Cancel {
                            order_id: req.order_id.clone(),
                            reason: cancel_reason.clone(),
                        },
                        cancel_meta,
                    )
                    .await
                    .map_grpc_err()?;

                if !cancel_res.append.deduplicated {
                    info!(
                        target: "chronos.flow",
                        correlation_id = %meta.correlation_id,
                        traceparent = %meta.traceparent,
                        from = "order-svc",
                        to = "write-db",
                        protocol = "WriteDB",
                        kind = "compensate",
                        summary = %format!("Append OrderCancelled + CloudEvent Outbox ({} v2)", req.order_id),
                        aggregate = %format!("order/{}", req.order_id),
                        event_type = "ecommerce.order.v1.OrderCancelled",
                        outbox_cloudevent = "ecommerce.integration.v1.OrderCancelled",
                        reason = %cancel_reason,
                        compensated_steps = ?compensated_steps,
                        "appended OrderCancelled"
                    );
                }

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

        // 3. Synchronize Read Model projection, then safely compact terminal stream to 1 row.
        let applied = self.projection_runner.catch_up(100).await.map_grpc_err()?;
        if applied > 0 {
            info!(
                target: "chronos.flow",
                correlation_id = %meta.correlation_id,
                traceparent = %meta.traceparent,
                from = "write-db",
                to = "read-db",
                protocol = "Projection",
                kind = "event",
                summary = %format!("Project OrderSummaryView ({status}, +{applied} events)"),
                projection = ORDER_SUMMARY_PROJECTION_NAME,
                order_id = %req.order_id,
                status = %status,
                events_applied = applied,
                "projected OrderSummaryView"
            );
        }

        if !is_dedup_retry
            && let Ok(compacted) = self.order_handler.compact(&req.order_id, false).await
        {
            info!(
                target: "chronos.flow",
                correlation_id = %meta.correlation_id,
                traceparent = %meta.traceparent,
                from = "order-svc",
                to = "write-db",
                protocol = "Compaction",
                kind = "event",
                summary = %format!("Safe Compaction ({} events -> 1 checkpoint)", compacted.events_compacted),
                aggregate = %format!("order/{}", req.order_id),
                compacted_version = compacted.compacted_version,
                events_compacted = compacted.events_compacted,
                remaining_rows = 1u64,
                "compacted terminal order stream"
            );
        }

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

        let elapsed = u64::try_from(start.elapsed().as_millis()).unwrap_or(u64::MAX);
        let resp_kind = if is_dedup_retry || status != "CONFIRMED" {
            "compensate"
        } else {
            "response"
        };
        let resp_summary = if is_dedup_retry {
            format!("DEDUP PlaceOrderResponse: {status} (0 new events, 0 duplicate outbox)")
        } else {
            format!("PlaceOrderResponse: {status} ({event_rows} DB row)")
        };

        info!(
            target: "chronos.flow",
            correlation_id = %meta.correlation_id,
            traceparent = %meta.traceparent,
            from = "order-svc",
            to = "client",
            protocol = "gRPC",
            kind = resp_kind,
            summary = %resp_summary,
            duration_ms = elapsed,
            order_id = %req.order_id,
            status = %status,
            detail = %detail,
            write_db_event_count = event_rows,
            deduplicated = is_dedup_retry,
            idempotency_key = idem_key,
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
        let start = Instant::now();
        let meta = request.chronos_metadata();
        let req = request.into_inner();

        info!(
            target: "chronos.flow",
            correlation_id = %meta.correlation_id,
            traceparent = %meta.traceparent,
            from = "client",
            to = "order-svc",
            protocol = "gRPC",
            kind = "request",
            summary = %format!("GetOrder ({})", req.order_id),
            rpc = "OrderService/GetOrder",
            order_id = %req.order_id,
            path = "CQRS Read Path (queries Read DB #2 directly)",
            "received GetOrder"
        );

        info!(
            target: "chronos.flow",
            correlation_id = %meta.correlation_id,
            traceparent = %meta.traceparent,
            from = "order-svc",
            to = "read-db",
            protocol = "ReadDB",
            kind = "request",
            summary = %format!("SELECT OrderSummaryView ({})", req.order_id),
            table = "chronos_read_views",
            view_name = ORDER_SUMMARY_PROJECTION_NAME,
            key = %req.order_id,
            "querying Read DB #2"
        );

        let view_opt = self.views.get(&req.order_id).await.map_grpc_err()?;
        let elapsed = u64::try_from(start.elapsed().as_millis()).unwrap_or(u64::MAX);

        if let Some(view) = view_opt {
            info!(
                target: "chronos.flow",
                correlation_id = %meta.correlation_id,
                traceparent = %meta.traceparent,
                from = "read-db",
                to = "order-svc",
                protocol = "ReadDB",
                kind = "response",
                summary = %format!("Hit: {} ({})", view.order_id, view.status),
                duration_ms = elapsed,
                order_id = %view.order_id,
                customer_id = %view.customer_id,
                sku = %view.sku,
                quantity = view.quantity,
                total_cents = view.total_cents,
                status = %view.status,
                reservation_id = %view.reservation_id,
                payment_id = %view.payment_id,
                cancel_reason = %view.cancel_reason,
                "read model hit"
            );

            info!(
                target: "chronos.flow",
                correlation_id = %meta.correlation_id,
                traceparent = %meta.traceparent,
                from = "order-svc",
                to = "client",
                protocol = "gRPC",
                kind = "response",
                summary = %format!("OrderSummaryView ({}, ${}.{:02})", view.status, view.total_cents / 100, view.total_cents % 100),
                duration_ms = elapsed,
                order_id = %view.order_id,
                status = %view.status,
                total_cents = view.total_cents,
                "returned OrderSummaryView"
            );

            Ok(Response::new(view))
        } else {
            info!(
                target: "chronos.flow",
                correlation_id = %meta.correlation_id,
                traceparent = %meta.traceparent,
                from = "read-db",
                to = "order-svc",
                protocol = "ReadDB",
                kind = "error",
                summary = %format!("NotFound: {}", req.order_id),
                duration_ms = elapsed,
                order_id = %req.order_id,
                "read model miss"
            );

            Err(Status::not_found(format!(
                "order `{}` not found in read model",
                req.order_id
            )))
        }
    }

    async fn list_orders(
        &self,
        _request: Request<ListOrdersRequest>,
    ) -> Result<Response<ListOrdersResponse>, Status> {
        let orders = self.views.list().await.map_grpc_err()?;
        Ok(Response::new(ListOrdersResponse { orders }))
    }

    async fn rebuild_read_model(
        &self,
        request: Request<RebuildReadModelRequest>,
    ) -> Result<Response<RebuildReadModelResponse>, Status> {
        let start = Instant::now();
        let meta = request.chronos_metadata();

        info!(
            target: "chronos.flow",
            correlation_id = %meta.correlation_id,
            traceparent = %meta.traceparent,
            from = "order-svc",
            to = "read-db",
            protocol = "Projection",
            kind = "compensate",
            summary = "Reset Read DB #2 (wipe views & checkpoint=0)",
            projection = ORDER_SUMMARY_PROJECTION_NAME,
            action = "ProjectionRunner::rebuild",
            "resetting read model"
        );

        let replayed = self
            .projection_runner
            .rebuild(ORDER_SUMMARY_PROJECTION_NAME, 100)
            .await
            .map_grpc_err()?;

        let elapsed = u64::try_from(start.elapsed().as_millis()).unwrap_or(u64::MAX);
        info!(
            target: "chronos.flow",
            correlation_id = %meta.correlation_id,
            traceparent = %meta.traceparent,
            from = "write-db",
            to = "read-db",
            protocol = "Projection",
            kind = "response",
            summary = %format!("Rebuilt Read DB #2 from compacted log ({replayed} events)"),
            duration_ms = elapsed,
            projection = ORDER_SUMMARY_PROJECTION_NAME,
            events_replayed = replayed,
            "rebuilt read model"
        );

        Ok(Response::new(RebuildReadModelResponse {
            replayed_events: replayed as u64,
            duration_ms: elapsed,
        }))
    }
}
