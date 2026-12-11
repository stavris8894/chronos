//! Interactive & subcommand **CLI Frontend Client** for the **Chronos E-Commerce**
//! microservices (`inventory-svc`, `payment-svc`, `order-svc`, `notification-svc`).
//!
//! Run against the live Docker Compose stack (`http://localhost:3000` Chronos Inspector,
//! `http://localhost:16686` Jaeger):
//! - Interactive menu:  `cargo run -p ecommerce-demo -- interactive`
//! - Full live demo:    `cargo run -p ecommerce-demo -- demo` (or `--remote`)
//! - Commands (Write):  `seed`, `place-order`, `rebuild-orders`
//! - Queries  (Read):   `stock`, `orders`, `order <id>`, `notifications [customer]`
//! - Standalone (no Docker): `cargo run -p ecommerce-demo -- standalone`

use std::io::{self, Write as _};
use std::sync::Arc;
use std::time::Duration;

use chronos_core::prelude::*;
use chronos_grpc::prelude::*;
use ecommerce_contracts::inventory::v1::inventory_service_client::InventoryServiceClient;
use ecommerce_contracts::inventory::v1::{GetStockRequest, SeedStockRequest};
use ecommerce_contracts::notification::v1::ListNotificationsRequest;
use ecommerce_contracts::notification::v1::notification_service_client::NotificationServiceClient;
use ecommerce_contracts::order::v1::order_service_client::OrderServiceClient;
use ecommerce_contracts::order::v1::{
    GetOrderRequest, ListOrdersRequest, PlaceOrderRequest, RebuildReadModelRequest,
};
use ecommerce_demo::cluster::EcommerceCluster;
use order_svc::projection::OrderViewStore;
use tonic::Request;
use tonic::service::interceptor::InterceptedService;
use tonic::transport::Channel;
use uuid::Uuid;

const PAYMENT_LIMIT_CENTS: u64 = 50_000;

type InvClient = InventoryServiceClient<InterceptedService<Channel, ClientMetadataInterceptor>>;
type OrdClient = OrderServiceClient<InterceptedService<Channel, ClientMetadataInterceptor>>;
type NotifClient =
    NotificationServiceClient<InterceptedService<Channel, ClientMetadataInterceptor>>;

struct RemoteClients {
    inventory: InvClient,
    order: OrdClient,
    notification: NotifClient,
}

impl RemoteClients {
    async fn connect() -> Result<Self, Box<dyn std::error::Error + Send + Sync>> {
        let inventory_url =
            std::env::var("INVENTORY_URL").unwrap_or_else(|_| "http://127.0.0.1:50051".to_owned());
        let order_url =
            std::env::var("ORDER_URL").unwrap_or_else(|_| "http://127.0.0.1:50053".to_owned());
        let notification_url = std::env::var("NOTIFICATION_URL")
            .unwrap_or_else(|_| "http://127.0.0.1:50054".to_owned());

        let inv_ch = Channel::from_shared(inventory_url)?.connect().await?;
        let ord_ch = Channel::from_shared(order_url)?.connect().await?;
        let notif_ch = Channel::from_shared(notification_url)?.connect().await?;

        Ok(Self {
            inventory: InventoryServiceClient::with_interceptor(
                inv_ch,
                ClientMetadataInterceptor::from_task_local(),
            ),
            order: OrderServiceClient::with_interceptor(
                ord_ch,
                ClientMetadataInterceptor::from_task_local(),
            ),
            notification: NotificationServiceClient::with_interceptor(
                notif_ch,
                ClientMetadataInterceptor::from_task_local(),
            ),
        })
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let cmd = args.first().map_or("help", String::as_str);

    match cmd {
        "help" | "-h" | "--help" => {
            print_usage();
            Ok(())
        }
        "standalone" => run_standalone_demo().await,
        "demo" | "--remote" => {
            let mut clients = RemoteClients::connect().await?;
            run_remote_demo(&mut clients).await
        }
        "interactive" | "-i" | "--interactive" => {
            let mut clients = RemoteClients::connect().await?;
            run_interactive(&mut clients).await
        }
        "seed" => {
            let mut clients = RemoteClients::connect().await?;
            let sku = args.get(1).map_or("RUST-BOOK", String::as_str);
            let qty: u32 = args.get(2).and_then(|s| s.parse().ok()).unwrap_or(10);
            cmd_seed(&mut clients, sku, qty).await
        }
        "place-order" => {
            let mut clients = RemoteClients::connect().await?;
            let customer = args.get(1).map_or("cust-alice", String::as_str);
            let sku = args.get(2).map_or("RUST-BOOK", String::as_str);
            let qty: u32 = args.get(3).and_then(|s| s.parse().ok()).unwrap_or(1);
            let cents: u64 = args.get(4).and_then(|s| s.parse().ok()).unwrap_or(2500);
            let idem = args.get(5).map(String::as_str);
            cmd_place_order(&mut clients, customer, sku, qty, cents, idem).await
        }
        "stock" => {
            let mut clients = RemoteClients::connect().await?;
            let sku = args.get(1).map_or("RUST-BOOK", String::as_str);
            query_stock(&mut clients, sku).await
        }
        "orders" => {
            let mut clients = RemoteClients::connect().await?;
            query_orders(&mut clients).await
        }
        "order" => {
            let Some(order_id) = args.get(1) else {
                eprintln!("Usage: ecommerce-demo order <ORDER_ID>");
                return Ok(());
            };
            let mut clients = RemoteClients::connect().await?;
            query_order(&mut clients, order_id).await
        }
        "notifications" => {
            let mut clients = RemoteClients::connect().await?;
            let customer = args.get(1).map_or("", String::as_str);
            query_notifications(&mut clients, customer).await
        }
        "rebuild-orders" => {
            let mut clients = RemoteClients::connect().await?;
            cmd_rebuild_orders(&mut clients).await
        }
        other => {
            eprintln!("Unknown command `{other}`.\n");
            print_usage();
            Ok(())
        }
    }
}

fn print_usage() {
    println!(
        "\
Chronos E-Commerce CLI Frontend Client (gRPC Commands & Queries)

USAGE:
  cargo run -p ecommerce-demo -- <COMMAND> [ARGS]

INTERACTIVE & DEMOS:
  interactive (-i)                                  Interactive menu for commands & queries
  demo (--remote)                                   Run full scripted scenario against Docker
  standalone                                        Run zero-Docker in-memory demo

COMMANDS (Writes):
  seed [SKU=RUST-BOOK] [QTY=10]                     Seed inventory stock (inventory-svc)
  place-order [CUST] [SKU] [QTY] [CENTS] [IDEM_KEY] Place an order through the Saga (order-svc)
  rebuild-orders                                    Rebuild Order CQRS Read DB from Write DB

QUERIES (Reads):
  stock [SKU=RUST-BOOK]                             Query stock levels (inventory-svc)
  orders                                            List all orders from Read DB (order-svc)
  order <ORDER_ID>                                  Fetch a single order view (order-svc)
  notifications [CUSTOMER_ID]                       List sent notifications (notification-svc)

OBSERVABILITY:
  Chronos Flow Inspector UI: http://localhost:3000
  Jaeger Tracing UI:         http://localhost:16686"
    );
}

fn print_interactive_menu() {
    println!(
        "\nCOMMANDS (Writes):\n  \
           [1] Seed stock                  (+10 RUST-BOOK -> inventory-svc)\n  \
           [2] Place Happy-Path order      (cust-alice, $25.00 -> CONFIRMED)\n  \
           [3] Place Declined order        (cust-bob, $999.00 -> Saga Rollback)\n  \
           [4] Replay Idempotent order     (same x-idempotency-key twice -> DEDUP)\n  \
           [5] Rebuild Order Read Model    (replay order_write_db -> order_read_db)\n\n\
         QUERIES (Reads):\n  \
           [6] Check Inventory Stock       (RUST-BOOK -> inventory-svc)\n  \
           [7] List Orders                 (CQRS Read DB -> order-svc)\n  \
           [8] List Sent Notifications     (notification_db -> notification-svc)\n\n\
         OTHER:\n  \
           [h] Help                        (show this menu again)\n  \
           [q] Quit"
    );
}

#[allow(clippy::too_many_lines)]
async fn run_interactive(
    clients: &mut RemoteClients,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    println!("===============================================================");
    println!("  Chronos E-Commerce Interactive CLI Client");
    println!("  Flow Inspector: http://localhost:3000 | Jaeger: :16686");
    println!("===============================================================");
    print_interactive_menu();

    loop {
        let choice = prompt("\nchronos> ")?;
        match choice.as_str() {
            "1" => {
                if let Err(e) = cmd_seed(clients, "RUST-BOOK", 10).await {
                    eprintln!("Error: {e}");
                }
            }
            "2" => {
                if let Err(e) =
                    cmd_place_order(clients, "cust-alice", "RUST-BOOK", 1, 2500, None).await
                {
                    eprintln!("Error: {e}");
                }
            }
            "3" => {
                if let Err(e) =
                    cmd_place_order(clients, "cust-bob", "RUST-BOOK", 1, 99_900, None).await
                {
                    eprintln!("Error: {e}");
                }
            }
            "4" => {
                let order_id = format!("ord-{}", &Uuid::new_v4().simple().to_string()[..6]);
                let idem_key = format!("idem-replay-{order_id}");
                println!("Sending 1st request with idempotency_key={idem_key}...");
                if let Err(e) = cmd_place_order_with_id(
                    clients,
                    &order_id,
                    "cust-alice",
                    "RUST-BOOK",
                    1,
                    2500,
                    &idem_key,
                )
                .await
                {
                    eprintln!("Error: {e}");
                } else {
                    println!(
                        "Sending 2nd (duplicate) request with same idempotency_key={idem_key}..."
                    );
                    if let Err(e) = cmd_place_order_with_id(
                        clients,
                        &order_id,
                        "cust-alice",
                        "RUST-BOOK",
                        1,
                        2500,
                        &idem_key,
                    )
                    .await
                    {
                        eprintln!("Error: {e}");
                    }
                }
            }
            "5" => {
                if let Err(e) = cmd_rebuild_orders(clients).await {
                    eprintln!("Error: {e}");
                }
            }
            "6" => {
                if let Err(e) = query_stock(clients, "RUST-BOOK").await {
                    eprintln!("Error: {e}");
                }
            }
            "7" => {
                if let Err(e) = query_orders(clients).await {
                    eprintln!("Error: {e}");
                }
            }
            "8" => {
                if let Err(e) = query_notifications(clients, "").await {
                    eprintln!("Error: {e}");
                }
            }
            "h" | "help" | "?" => print_interactive_menu(),
            "q" | "quit" | "exit" => {
                println!("Bye!");
                break;
            }
            "" => {}
            _ => println!("Unknown option `{choice}`. Type `h` or `help` to see all options."),
        }
    }
    Ok(())
}

async fn cmd_seed(
    clients: &mut RemoteClients,
    sku: &str,
    qty: u32,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let res = clients
        .inventory
        .seed_stock(with_trace(
            SeedStockRequest {
                sku: sku.to_owned(),
                quantity: qty,
            },
            "cli-seed",
            &format!("seed-{}", Uuid::new_v4()),
        ))
        .await?
        .into_inner();
    println!(
        "[inventory-svc] Seeded {sku} +{qty} -> available: {}, reserved: {}",
        res.available, res.reserved
    );
    Ok(())
}

async fn cmd_place_order(
    clients: &mut RemoteClients,
    customer: &str,
    sku: &str,
    qty: u32,
    total_cents: u64,
    idem_key: Option<&str>,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let order_id = format!("ord-{}", &Uuid::new_v4().simple().to_string()[..6]);
    let key = idem_key.map_or_else(|| format!("place-{order_id}"), ToOwned::to_owned);
    cmd_place_order_with_id(clients, &order_id, customer, sku, qty, total_cents, &key).await
}

async fn cmd_place_order_with_id(
    clients: &mut RemoteClients,
    order_id: &str,
    customer: &str,
    sku: &str,
    qty: u32,
    total_cents: u64,
    key: &str,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let corr = format!("flow-{order_id}");

    let res = clients
        .order
        .place_order(with_trace(
            PlaceOrderRequest {
                order_id: order_id.to_owned(),
                customer_id: customer.to_owned(),
                sku: sku.to_owned(),
                quantity: qty,
                total_cents,
            },
            &corr,
            key,
        ))
        .await?
        .into_inner();

    println!(
        "[order-svc] Order {} -> {} (${}.{:02})\n  detail:          {}\n  correlation_id:  {}\n  idempotency_key: {}",
        res.order_id,
        res.status,
        total_cents / 100,
        total_cents % 100,
        res.detail,
        corr,
        key
    );
    Ok(())
}

async fn cmd_rebuild_orders(
    clients: &mut RemoteClients,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let res = clients
        .order
        .rebuild_read_model(with_trace(
            RebuildReadModelRequest {},
            "cli-rebuild",
            &format!("rebuild-{}", Uuid::new_v4()),
        ))
        .await?
        .into_inner();
    println!(
        "[order-svc] Rebuilt Order CQRS Read DB: replayed {} events from Write DB.",
        res.replayed_events
    );
    Ok(())
}

async fn query_stock(
    clients: &mut RemoteClients,
    sku: &str,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let res = clients
        .inventory
        .get_stock(GetStockRequest {
            sku: sku.to_owned(),
        })
        .await?
        .into_inner();
    println!(
        "[inventory-svc] SKU: {} | available: {} | reserved: {}",
        res.sku, res.available, res.reserved
    );
    Ok(())
}

async fn query_order(
    clients: &mut RemoteClients,
    order_id: &str,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let o = clients
        .order
        .get_order(GetOrderRequest {
            order_id: order_id.to_owned(),
        })
        .await?
        .into_inner();
    println!(
        "[order-svc] {} | customer={} | {} x{} | ${}.{:02} | status={} | res={} | pay={} | cancel={}",
        o.order_id,
        o.customer_id,
        o.sku,
        o.quantity,
        o.total_cents / 100,
        o.total_cents % 100,
        o.status,
        o.reservation_id,
        o.payment_id,
        o.cancel_reason
    );
    Ok(())
}

async fn query_orders(
    clients: &mut RemoteClients,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let list = clients
        .order
        .list_orders(ListOrdersRequest {})
        .await?
        .into_inner();
    if list.orders.is_empty() {
        println!("[order-svc] No orders in Read DB yet.");
        return Ok(());
    }
    println!(
        "\n{:<12} {:<12} {:<11} {:>4} {:>9} {:<10} DETAIL",
        "ORDER ID", "CUSTOMER", "SKU", "QTY", "TOTAL", "STATUS"
    );
    println!("{}", "-".repeat(86));
    for o in list.orders {
        let detail = if o.status == "CONFIRMED" {
            format!("pay={} res={}", o.payment_id, o.reservation_id)
        } else {
            o.cancel_reason
        };
        println!(
            "{:<12} {:<12} {:<11} {:>4} ${:>4}.{:02} {:<10} {}",
            o.order_id,
            o.customer_id,
            o.sku,
            o.quantity,
            o.total_cents / 100,
            o.total_cents % 100,
            o.status,
            detail
        );
    }
    Ok(())
}

async fn query_notifications(
    clients: &mut RemoteClients,
    customer_id: &str,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let res = clients
        .notification
        .list_notifications(with_trace(
            ListNotificationsRequest {
                customer_id: customer_id.to_owned(),
            },
            "cli-list-notifications",
            "",
        ))
        .await?
        .into_inner();

    if res.notifications.is_empty() {
        println!("[notification-svc] No notifications sent yet.");
        return Ok(());
    }

    println!(
        "\n{:<14} {:<11} {:<12} {:<10} {:<10} MESSAGE",
        "NOTIF ID", "ORDER ID", "CUSTOMER", "STATUS", "KAFKA"
    );
    println!("{}", "-".repeat(98));
    for n in res.notifications {
        println!(
            "{:<14} {:<11} {:<12} {:<10} p{:<2}@{:<6} {}",
            n.notification_id,
            n.order_id,
            n.customer_id,
            n.status,
            n.partition,
            n.offset,
            n.message
        );
    }
    Ok(())
}

async fn run_remote_demo(
    clients: &mut RemoteClients,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    println!("=== Running Full E-Commerce Live Scenario ===");
    cmd_seed(clients, "RUST-BOOK", 10).await?;

    let id1 = format!("ord-{}", &Uuid::new_v4().simple().to_string()[..6]);
    let idem1 = format!("place-{id1}");
    cmd_place_order(clients, "cust-alice", "RUST-BOOK", 1, 2500, Some(&idem1)).await?;

    // Replay same order with identical idempotency key
    let dup = clients
        .order
        .place_order(with_trace(
            PlaceOrderRequest {
                order_id: id1.clone(),
                customer_id: "cust-alice".to_owned(),
                sku: "RUST-BOOK".to_owned(),
                quantity: 1,
                total_cents: 2500,
            },
            &format!("flow-{id1}-retry"),
            &idem1,
        ))
        .await?
        .into_inner();
    println!(
        "[order-svc] Idempotent replay for {} -> {} (deduplicated)",
        dup.order_id, dup.status
    );

    // Trigger payment decline & Saga compensation
    cmd_place_order(clients, "cust-bob", "RUST-BOOK", 1, 99_900, None).await?;

    // Give OutboxRelay -> Redpanda -> notification-svc a moment to deliver CloudEvents
    tokio::time::sleep(Duration::from_millis(900)).await;

    query_stock(clients, "RUST-BOOK").await?;
    query_orders(clients).await?;
    query_notifications(clients, "").await?;

    println!("\nInspect live flows at http://localhost:3000 and Jaeger at http://localhost:16686");
    Ok(())
}

async fn run_standalone_demo() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    println!("=== Chronos E-Commerce Standalone Demo (In-Memory, Zero Docker) ===");
    let order_store = Arc::new(InMemoryEventStore::new());
    let checkpoints = Arc::new(InMemoryCheckpointStore::new());
    let views = OrderViewStore::InMemory(Arc::new(InMemoryReadStore::new()));

    let mut cluster = EcommerceCluster::start(
        Arc::clone(&order_store),
        Arc::clone(&checkpoints),
        views,
        PAYMENT_LIMIT_CENTS,
    )
    .await?;

    cluster
        .inventory_client
        .seed_stock(SeedStockRequest {
            sku: "RUST-BOOK".to_owned(),
            quantity: 10,
        })
        .await?;

    let ok = cluster
        .order_client
        .place_order(with_trace(
            PlaceOrderRequest {
                order_id: "ord-demo-1".to_owned(),
                customer_id: "cust-alice".to_owned(),
                sku: "RUST-BOOK".to_owned(),
                quantity: 2,
                total_cents: 2500,
            },
            "demo-happy-1",
            "idem-demo-1",
        ))
        .await?
        .into_inner();
    println!(
        "Happy path: {} -> {} ({})",
        ok.order_id, ok.status, ok.detail
    );

    let declined = cluster
        .order_client
        .place_order(with_trace(
            PlaceOrderRequest {
                order_id: "ord-demo-2".to_owned(),
                customer_id: "cust-bob".to_owned(),
                sku: "RUST-BOOK".to_owned(),
                quantity: 1,
                total_cents: 99_900,
            },
            "demo-rollback-2",
            "idem-demo-2",
        ))
        .await?
        .into_inner();
    println!(
        "Saga rollback: {} -> {} ({})",
        declined.order_id, declined.status, declined.detail
    );

    let stock = cluster
        .inventory_client
        .get_stock(GetStockRequest {
            sku: "RUST-BOOK".to_owned(),
        })
        .await?
        .into_inner();
    println!(
        "Final stock: {} available={}, reserved={}",
        stock.sku, stock.available, stock.reserved
    );
    Ok(())
}

fn prompt(label: &str) -> io::Result<String> {
    print!("{label}");
    io::stdout().flush()?;
    let mut line = String::new();
    io::stdin().read_line(&mut line)?;
    Ok(line.trim().to_owned())
}

fn with_trace<T>(payload: T, correlation_id: &str, idempotency_key: &str) -> Request<T> {
    let trace_id = Uuid::new_v7(uuid::Timestamp::now(uuid::NoContext))
        .simple()
        .to_string();
    let span_id = &trace_id[..16];
    let traceparent = format!("00-{trace_id}-{span_id}-01");

    let mut meta = Metadata::with_correlation_id(correlation_id).traceparent(traceparent);
    if !idempotency_key.is_empty() {
        meta = meta.idempotency_key(idempotency_key);
    }
    let mut req = Request::new(payload);
    let _ = inject_metadata(&meta, req.metadata_mut());
    req
}
