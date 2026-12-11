//! Local 3-microservice gRPC cluster bootstrapper shared by the runnable CLI demo
//! and end-to-end integration tests.

use std::net::SocketAddr;
use std::sync::Arc;

use chronos_core::prelude::*;
use chronos_grpc::prelude::*;
use tokio::net::TcpListener;
use tokio::sync::oneshot;
use tonic::transport::{Channel, Server};

use crate::inventory::{InventoryAggregate, InventoryGrpcService};
use crate::order::{OrderAggregate, OrderSummaryProjection, OrderViewStore};
use crate::payment::{PaymentAggregate, PaymentGrpcService};
use crate::pb::inventory_service_client::InventoryServiceClient;
use crate::pb::inventory_service_server::InventoryServiceServer;
use crate::pb::order_service_client::OrderServiceClient;
use crate::pb::order_service_server::OrderServiceServer;
use crate::pb::payment_service_server::PaymentServiceServer;
use crate::saga::{OrderGrpcService, build_checkout_saga};

/// Running 3-microservice gRPC cluster (`inventory-svc`, `payment-svc`, `order-svc`).
pub struct EcommerceCluster<S, C> {
    /// Connected gRPC client for `inventory-svc`.
    pub inventory_client: InventoryServiceClient<Channel>,
    /// Connected gRPC client for `order-svc`.
    pub order_client: OrderServiceClient<Channel>,
    /// Order service Write DB (`EventStore`) — useful for inspecting outbox & compaction.
    pub order_store: Arc<S>,
    /// Order service projection runner (for verifying Read DB rebuilds).
    pub order_projection_runner: Arc<ProjectionRunner<S, C>>,
    shutdown_senders: Vec<oneshot::Sender<()>>,
}

impl<S, C> EcommerceCluster<S, C>
where
    S: EventStore + 'static,
    C: CheckpointStore + 'static,
{
    /// Starts all 3 `tonic` gRPC servers on ephemeral localhost ports (`127.0.0.1:0`)
    /// wired with [`ServerMetadataInterceptor`] and [`ClientMetadataInterceptor`].
    pub async fn start(
        order_store: Arc<S>,
        order_checkpoints: Arc<C>,
        order_views: OrderViewStore,
        payment_limit_cents: u64,
    ) -> Result<Self, Box<dyn std::error::Error + Send + Sync>> {
        // 1. Start inventory-svc (Zero-Extra-DB In-Memory mode)
        let inv_store = Arc::new(InMemoryEventStore::new());
        let inv_cp = Arc::new(InMemoryCheckpointStore::new());
        let inv_handler = Arc::new(CommandHandler::<InventoryAggregate, _, _>::new(
            inv_store,
            inv_cp,
            CompactionPolicy::Never,
        ));
        let inv_svc = InventoryServiceServer::with_interceptor(
            InventoryGrpcService::new(inv_handler),
            ServerMetadataInterceptor::new(),
        );
        let (inv_addr, inv_tx) = spawn_grpc_server(Server::builder().add_service(inv_svc)).await?;

        // 2. Start payment-svc
        let pay_store = Arc::new(InMemoryEventStore::new());
        let pay_cp = Arc::new(InMemoryCheckpointStore::new());
        let pay_handler = Arc::new(CommandHandler::<PaymentAggregate, _, _>::new(
            pay_store,
            pay_cp,
            CompactionPolicy::Never,
        ));
        let pay_svc = PaymentServiceServer::with_interceptor(
            PaymentGrpcService::new(pay_handler, payment_limit_cents),
            ServerMetadataInterceptor::new(),
        );
        let (pay_addr, pay_tx) = spawn_grpc_server(Server::builder().add_service(pay_svc)).await?;

        // 3. Connect gRPC channels from order-svc -> inventory-svc & payment-svc
        let inv_channel = Channel::from_shared(format!("http://{inv_addr}"))?
            .connect()
            .await?;
        let pay_channel = Channel::from_shared(format!("http://{pay_addr}"))?
            .connect()
            .await?;

        // 4. Start order-svc (CQRS Read Model + Terminal Compaction + CloudEvents Outbox + CheckoutSaga)
        let mut proj_runner =
            ProjectionRunner::new(Arc::clone(&order_store), Arc::clone(&order_checkpoints));
        proj_runner
            .register(Arc::new(OrderSummaryProjection::new(order_views.clone())))
            .await?;
        let proj_runner = Arc::new(proj_runner);

        let order_handler = Arc::new(
            CommandHandler::<OrderAggregate, _, _>::new(
                Arc::clone(&order_store),
                Arc::clone(&order_checkpoints),
                CompactionPolicy::CompactOnTerminal,
            )
            .with_event_source("/services/order-svc"),
        );

        let saga_def =
            build_checkout_saga(inv_channel.clone(), pay_channel, Arc::clone(&order_handler));

        let order_grpc = OrderGrpcService::new(
            Arc::clone(&order_store),
            order_handler,
            Arc::clone(&proj_runner),
            order_views,
            saga_def,
        );
        let order_svc =
            OrderServiceServer::with_interceptor(order_grpc, ServerMetadataInterceptor::new());
        let (order_addr, order_tx) =
            spawn_grpc_server(Server::builder().add_service(order_svc)).await?;

        let order_channel = Channel::from_shared(format!("http://{order_addr}"))?
            .connect()
            .await?;

        Ok(Self {
            inventory_client: InventoryServiceClient::new(inv_channel),
            order_client: OrderServiceClient::new(order_channel),
            order_store,
            order_projection_runner: proj_runner,
            shutdown_senders: vec![order_tx, pay_tx, inv_tx],
        })
    }

    /// Gracefully shuts down all 3 gRPC servers.
    pub fn shutdown(self) {
        for tx in self.shutdown_senders {
            let _ = tx.send(());
        }
    }
}

async fn spawn_grpc_server(
    router: tonic::transport::server::Router,
) -> Result<(SocketAddr, oneshot::Sender<()>), Box<dyn std::error::Error + Send + Sync>> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let addr = listener.local_addr()?;
    let incoming = tonic::transport::server::TcpIncoming::from(listener);
    let (tx, rx) = oneshot::channel::<()>();

    tokio::spawn(async move {
        let _ = router
            .serve_with_incoming_shutdown(incoming, async move {
                let _ = rx.await;
            })
            .await;
    });

    Ok((addr, tx))
}
