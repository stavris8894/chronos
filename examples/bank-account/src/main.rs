//! Minimal HTTP/REST server for the **Chronos Bank Account Quickstart**.
//!
//! Runs with **zero Docker** (in-memory Event Store) by default, or against a
//! single PostgreSQL Write DB when `BANK_DB_URL` is set — using Zero-Extra-DB
//! CQRS (`InMemoryReadStore` warmed on startup).
//!
//! ```bash
//! cargo run -p bank-account-quickstart
//! # Open account:
//! curl -X POST http://127.0.0.1:8080/accounts \
//!   -H 'content-type: application/json' \
//!   -d '{"account_id":"acc-1","owner":"Alice","initial_balance_cents":10000}'
//! # Deposit with idempotency key:
//! curl -X POST http://127.0.0.1:8080/accounts/acc-1/deposit \
//!   -H 'content-type: application/json' -H 'x-idempotency-key: dep-1' \
//!   -d '{"amount_cents":2500}'
//! # Query fast CQRS Read Model:
//! curl http://127.0.0.1:8080/accounts/acc-1
//! ```

use std::net::SocketAddr;
use std::sync::Arc;

use axum::extract::{Path, State};
use axum::http::{HeaderMap, StatusCode};
use axum::routing::{get, post};
use axum::{Json, Router};
use bank_account_quickstart::domain::{BankAccount, BankCommand};
use bank_account_quickstart::projection::AccountBalanceProjection;
use bank_account_quickstart::proto::BankAccountState;
use chronos_core::prelude::*;
use chronos_store_pg::prelude::*;
use serde::{Deserialize, Serialize};
use serde_json::json;
use sqlx::postgres::PgPoolOptions;
use tokio::net::TcpListener;
use tracing::info;
use uuid::Uuid;

struct AppState<S> {
    handler: CommandHandler<BankAccount, S, InMemoryCheckpointStore>,
    runner: ProjectionRunner<S, InMemoryCheckpointStore>,
    views: Arc<InMemoryReadStore<String, BankAccountState>>,
}

#[derive(Debug, Deserialize)]
struct OpenAccountBody {
    account_id: String,
    owner: String,
    #[serde(default)]
    initial_balance_cents: u64,
}

#[derive(Debug, Deserialize)]
struct AmountBody {
    amount_cents: u64,
}

#[derive(Debug, Serialize)]
struct AccountResponse {
    account_id: String,
    owner: String,
    balance_cents: u64,
    tx_count: u64,
    deduplicated: bool,
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info")),
        )
        .init();

    let addr: SocketAddr = std::env::var("BANK_ADDR")
        .unwrap_or_else(|_| "127.0.0.1:8080".to_owned())
        .parse()?;

    if let Ok(db_url) = std::env::var("BANK_DB_URL")
        && !db_url.is_empty()
    {
        let pool = PgPoolOptions::new()
            .max_connections(5)
            .connect(&db_url)
            .await?;
        let store = Arc::new(PgEventStore::new(pool));
        store.init_schema().await?;
        info!(%addr, storage = "postgres + InMemoryReadStore", "starting Bank Account Quickstart");
        serve(addr, store).await
    } else {
        let store = Arc::new(InMemoryEventStore::new());
        info!(%addr, storage = "in-memory (zero Docker)", "starting Bank Account Quickstart");
        serve(addr, store).await
    }
}

async fn serve<S>(
    addr: SocketAddr,
    store: Arc<S>,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>>
where
    S: EventStore + 'static,
{
    let checkpoints = Arc::new(InMemoryCheckpointStore::new());
    let views = Arc::new(InMemoryReadStore::<String, BankAccountState>::new());

    let mut runner = ProjectionRunner::new(Arc::clone(&store), Arc::clone(&checkpoints));
    runner
        .register(Arc::new(AccountBalanceProjection::new(Arc::clone(&views))))
        .await?;
    // Warm up the Zero-Extra-DB InMemoryReadStore from the Event Store on startup!
    let warmed = runner.catch_up(100).await?;
    info!(
        warmed_events = warmed,
        "warmed InMemoryReadStore from EventStore"
    );

    let handler = CommandHandler::<BankAccount, _, _>::new(
        store,
        checkpoints,
        CompactionPolicy::SnapshotEvery(5),
    )
    .with_event_source("chronos://bank-account-quickstart");

    let state = Arc::new(AppState {
        handler,
        runner,
        views,
    });

    let app = Router::new()
        .route("/accounts", get(list_accounts::<S>).post(open_account::<S>))
        .route("/accounts/{id}", get(get_account::<S>))
        .route("/accounts/{id}/deposit", post(deposit::<S>))
        .route("/accounts/{id}/withdraw", post(withdraw::<S>))
        .with_state(state);

    let listener = TcpListener::bind(addr).await?;
    axum::serve(listener, app).await?;
    Ok(())
}

async fn open_account<S: EventStore>(
    State(state): State<Arc<AppState<S>>>,
    headers: HeaderMap,
    Json(body): Json<OpenAccountBody>,
) -> Result<(StatusCode, Json<AccountResponse>), (StatusCode, Json<serde_json::Value>)> {
    let meta = build_metadata(&headers);
    let res = state
        .handler
        .execute(
            &body.account_id,
            BankCommand::Open {
                account_id: body.account_id.clone(),
                owner: body.owner,
                initial_balance_cents: body.initial_balance_cents,
            },
            meta,
        )
        .await
        .map_err(|e| map_err(&e))?;
    let _ = state.runner.catch_up(100).await;

    Ok((
        StatusCode::CREATED,
        Json(AccountResponse {
            account_id: res.aggregate.account_id,
            owner: res.aggregate.owner,
            balance_cents: res.aggregate.balance_cents,
            tx_count: res.aggregate.tx_count,
            deduplicated: res.append.deduplicated,
        }),
    ))
}

async fn deposit<S: EventStore>(
    State(state): State<Arc<AppState<S>>>,
    Path(id): Path<String>,
    headers: HeaderMap,
    Json(body): Json<AmountBody>,
) -> Result<Json<AccountResponse>, (StatusCode, Json<serde_json::Value>)> {
    let meta = build_metadata(&headers);
    let res = state
        .handler
        .execute(
            &id,
            BankCommand::Deposit {
                amount_cents: body.amount_cents,
            },
            meta,
        )
        .await
        .map_err(|e| map_err(&e))?;
    let _ = state.runner.catch_up(100).await;

    Ok(Json(AccountResponse {
        account_id: res.aggregate.account_id,
        owner: res.aggregate.owner,
        balance_cents: res.aggregate.balance_cents,
        tx_count: res.aggregate.tx_count,
        deduplicated: res.append.deduplicated,
    }))
}

async fn withdraw<S: EventStore>(
    State(state): State<Arc<AppState<S>>>,
    Path(id): Path<String>,
    headers: HeaderMap,
    Json(body): Json<AmountBody>,
) -> Result<Json<AccountResponse>, (StatusCode, Json<serde_json::Value>)> {
    let meta = build_metadata(&headers);
    let res = state
        .handler
        .execute(
            &id,
            BankCommand::Withdraw {
                amount_cents: body.amount_cents,
            },
            meta,
        )
        .await
        .map_err(|e| map_err(&e))?;
    let _ = state.runner.catch_up(100).await;

    Ok(Json(AccountResponse {
        account_id: res.aggregate.account_id,
        owner: res.aggregate.owner,
        balance_cents: res.aggregate.balance_cents,
        tx_count: res.aggregate.tx_count,
        deduplicated: res.append.deduplicated,
    }))
}

async fn get_account<S: EventStore>(
    State(state): State<Arc<AppState<S>>>,
    Path(id): Path<String>,
) -> Result<Json<AccountResponse>, StatusCode> {
    let view = state.views.get(&id).await.ok_or(StatusCode::NOT_FOUND)?;
    Ok(Json(AccountResponse {
        account_id: view.account_id,
        owner: view.owner,
        balance_cents: view.balance_cents,
        tx_count: view.tx_count,
        deduplicated: false,
    }))
}

async fn list_accounts<S: EventStore>(
    State(state): State<Arc<AppState<S>>>,
) -> Json<Vec<AccountResponse>> {
    let items = state
        .views
        .list()
        .await
        .into_iter()
        .map(|view| AccountResponse {
            account_id: view.account_id,
            owner: view.owner,
            balance_cents: view.balance_cents,
            tx_count: view.tx_count,
            deduplicated: false,
        })
        .collect();
    Json(items)
}

fn build_metadata(headers: &HeaderMap) -> Metadata {
    let corr = headers
        .get("x-correlation-id")
        .and_then(|v| v.to_str().ok())
        .map_or_else(|| Uuid::new_v4().to_string(), ToOwned::to_owned);
    let mut meta = Metadata::with_correlation_id(corr);
    if let Some(idem) = headers
        .get("x-idempotency-key")
        .and_then(|v| v.to_str().ok())
        .filter(|s| !s.is_empty())
    {
        meta = meta.idempotency_key(idem);
    }
    meta
}

fn map_err(err: &ChronosError) -> (StatusCode, Json<serde_json::Value>) {
    let status = match err {
        ChronosError::Domain(_) => StatusCode::BAD_REQUEST,
        ChronosError::ConcurrencyConflict { .. } => StatusCode::CONFLICT,
        _ => StatusCode::INTERNAL_SERVER_ERROR,
    };
    (status, Json(json!({ "error": err.to_string() })))
}
