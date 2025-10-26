mod lightspark_integrator;

use axum::{
    extract::{Json, State},
    http::StatusCode,
    response::IntoResponse,
    routing::{get, post},
    Router,
};
use lightspark_integrator::InvoiceReq;
use serde_json::json;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::Mutex;
use tower::ServiceBuilder;
use tower_http::timeout::TimeoutLayer;

type AppState = Arc<Mutex<lightspark_integrator::LightsparkClient>>;

#[derive(serde::Deserialize)]
struct PayInvoiceReq {
    invoice: String,
}

#[derive(serde::Deserialize)]
struct OpenChannelReq {
    node_pubkey: String,
    capacity_sats: u64,
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    // Initialize tracing
    tracing_subscriber::fmt::init();

    // Initialize Lightspark client
    let client = lightspark_integrator::LightsparkClient::new()?;
    let state = Arc::new(Mutex::new(client));

    let middleware_stack = ServiceBuilder::new()
        .layer(TimeoutLayer::new(Duration::from_secs(30)))
        .layer(tower::limit::GlobalConcurrencyLimitLayer::new(100)) // Global concurrency limit
        .into_inner();

    let app = Router::new()
        .route("/", get(root_handler))
        .route("/create_invoice", post(create_invoice_handler))
        .route("/pay_invoice", post(pay_invoice_handler))
        .route("/open_channel", post(open_channel_handler))
        .route("/close_channel/:channel_id", post(close_channel_handler))
        .route("/metrics", get(metrics_handler))
        .with_state(state)
        .layer(middleware_stack);

    let addr = SocketAddr::from(([127, 0, 0, 1], 8080));
    tracing::info!("🚀 Server running on http://{}", addr);

    let listener = tokio::net::TcpListener::bind(addr).await?;
    axum::serve(listener, app).await?;

    Ok(())
}

// ... rest of your handler functions remain the same
async fn root_handler() -> &'static str {
    "Lightspark SDK API running 🚀"
}

async fn create_invoice_handler(
    State(state): State<AppState>,
    Json(req): Json<InvoiceReq>,
) -> impl IntoResponse {
    let client = state.lock().await;
    match client.create_invoice(req).await {
        Ok(invoice) => (StatusCode::OK, Json(json!({ "invoice": invoice }))),
        Err(e) => (
            StatusCode::BAD_REQUEST,
            Json(json!({ "error": e.to_string() })),
        ),
    }
}

async fn pay_invoice_handler(
    State(state): State<AppState>,
    Json(req): Json<PayInvoiceReq>,
) -> impl IntoResponse {
    let client = state.lock().await;
    match client.pay_invoice(&req.invoice).await {
        Ok(result) => (StatusCode::OK, Json(json!({ "result": result }))),
        Err(e) => (
            StatusCode::BAD_REQUEST,
            Json(json!({ "error": e.to_string() })),
        ),
    }
}

async fn open_channel_handler(
    State(state): State<AppState>,
    Json(req): Json<OpenChannelReq>,
) -> impl IntoResponse {
    let client = state.lock().await;
    match client
        .open_channel(&req.node_pubkey, req.capacity_sats)
        .await
    {
        Ok(channel) => (StatusCode::OK, Json(json!({ "channel": channel }))),
        Err(e) => (
            StatusCode::BAD_REQUEST,
            Json(json!({ "error": e.to_string() })),
        ),
    }
}

async fn close_channel_handler(
    State(state): State<AppState>,
    axum::extract::Path(channel_id): axum::extract::Path<String>,
) -> impl IntoResponse {
    let client = state.lock().await;
    match client.close_channel(&channel_id).await {
        Ok(()) => (StatusCode::OK, Json(json!({ "status": "channel closed" }))),
        Err(e) => (
            StatusCode::BAD_REQUEST,
            Json(json!({ "error": e.to_string() })),
        ),
    }
}

async fn metrics_handler() -> impl IntoResponse {
    // Basic metrics endpoint - in production, integrate with Prometheus
    Json(json!({
        "payments_processed": 0,
        "success_rate": 1.0,
        "average_latency_ms": 150
    }))
}
