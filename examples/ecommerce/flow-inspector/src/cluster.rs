//! Local multi-service cluster composer booting the independent `inventory-svc`,
//! `payment-svc`, and `order-svc` crates on ephemeral localhost ports for local
//! demos, the Flow Inspector Web UI, and end-to-end integration tests.

use std::net::SocketAddr;
use std::sync::Arc;

use chronos_core::prelude::*;
use ecommerce_contracts::inventory::v1::inventory_service_client::InventoryServiceClient;
use ecommerce_contracts::order::v1::order_service_client::OrderServiceClient;
use order_svc::projection::{OrderSummaryProjection, OrderViewStore};
use tokio::net::TcpListener;
use tokio::sync::oneshot;
use tokio::time::{Duration, sleep};
use tonic::transport::{Channel, Server};

/// Running 3-microservice gRPC cluster (`inventory-svc`, `payment-svc`, `order-svc`).
pub struct EcommerceCluster<S, C> {
    /// Connected gRPC client for `inventory-svc`.
    pub inventory_client: InventoryServiceClient<Channel>,
    /// Connected gRPC client for `order-svc`.
    pub order_client: OrderServiceClient<Channel>,
    /// Order service Write DB (`EventStore`) — used by `OutboxRelay` and E2E assertions.
    pub order_store: Arc<S>,
    /// Order service projection runner (for Read DB #2 rebuilds).
    pub order_projection_runner: Arc<ProjectionRunner<S, C>>,
    /// Order service CQRS Read Model store.
    pub order_views: OrderViewStore,
    shutdown_senders: Vec<oneshot::Sender<()>>,
}

impl<S, C> EcommerceCluster<S, C>
where
    S: EventStore + 'static,
    C: CheckpointStore + 'static,
{
    /// Starts all 3 independent `tonic` gRPC microservices (`inventory-svc`,
    /// `payment-svc`, `order-svc`) on ephemeral localhost ports (`127.0.0.1:0`).
    pub async fn start(
        order_store: Arc<S>,
        order_checkpoints: Arc<C>,
        order_views: OrderViewStore,
        payment_limit_cents: u64,
    ) -> Result<Self, Box<dyn std::error::Error + Send + Sync>> {
        // 1. Boot independent `inventory-svc`
        let inv_svc = inventory_svc::build_grpc_server(
            Arc::new(InMemoryEventStore::new()),
            Arc::new(InMemoryCheckpointStore::new()),
        );
        let (inv_addr, inv_tx) = spawn_grpc_server(Server::builder().add_service(inv_svc)).await?;

        // 2. Boot independent `payment-svc`
        let pay_svc = payment_svc::build_grpc_server(
            Arc::new(InMemoryEventStore::new()),
            Arc::new(InMemoryCheckpointStore::new()),
            payment_limit_cents,
        );
        let (pay_addr, pay_tx) = spawn_grpc_server(Server::builder().add_service(pay_svc)).await?;

        // 3. Connect gRPC channels from `order-svc` -> `inventory-svc` & `payment-svc`
        let inv_channel = Channel::from_shared(format!("http://{inv_addr}"))?
            .connect()
            .await?;
        let pay_channel = Channel::from_shared(format!("http://{pay_addr}"))?
            .connect()
            .await?;

        // 4. Boot independent `order-svc`
        let (order_svc, proj_runner) = order_svc::build_grpc_server(
            Arc::clone(&order_store),
            Arc::clone(&order_checkpoints),
            order_views.clone(),
            inv_channel.clone(),
            pay_channel,
        )
        .await?;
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
            order_views,
            shutdown_senders: vec![order_tx, pay_tx, inv_tx],
        })
    }

    /// Connects to already-running remote gRPC microservice containers
    /// (e.g., `inventory-svc:50051` and `order-svc:50053` in Docker Compose).
    pub async fn connect_remote(
        inventory_url: &str,
        order_url: &str,
        order_store: Arc<S>,
        order_checkpoints: Arc<C>,
        order_views: OrderViewStore,
    ) -> Result<Self, Box<dyn std::error::Error + Send + Sync>> {
        let inv_channel = connect_with_retry(inventory_url, 30).await?;
        let order_channel = connect_with_retry(order_url, 30).await?;

        let mut proj_runner =
            ProjectionRunner::new(Arc::clone(&order_store), Arc::clone(&order_checkpoints));
        proj_runner
            .register(Arc::new(OrderSummaryProjection::new(order_views.clone())))
            .await?;

        Ok(Self {
            inventory_client: InventoryServiceClient::new(inv_channel),
            order_client: OrderServiceClient::new(order_channel),
            order_store,
            order_projection_runner: Arc::new(proj_runner),
            order_views,
            shutdown_senders: Vec::new(),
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

async fn connect_with_retry(
    url: &str,
    max_attempts: u32,
) -> Result<Channel, Box<dyn std::error::Error + Send + Sync>> {
    let mut last_err: Option<tonic::transport::Error> = None;
    for attempt in 1..=max_attempts {
        match Channel::from_shared(url.to_owned())?.connect().await {
            Ok(channel) => return Ok(channel),
            Err(err) => {
                last_err = Some(err);
                if attempt < max_attempts {
                    sleep(Duration::from_millis(500)).await;
                }
            }
        }
    }
    Err(Box::new(last_err.expect("at least one attempt")))
}
