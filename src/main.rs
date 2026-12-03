//! waveai-proxy — a low-latency, high-stability proxy for api.usewave.ai
//!
//! Serves two API surfaces:
//!   • OpenAI    : POST /v1/chat/completions
//!   • Anthropic : POST /v1/messages   (works with Claude Code)
//!
//! Design principles:
//!   1) the hot path is a byte pass-through — the full JSON body is never re-parsed
//!   2) everything has a deadline (connect / ttfb / idle / total)
//!   3) accept only what we can handle; beyond that answer 503 + Retry-After
//!      (fail fast instead of making every request slow)

mod config;
mod error;
mod relay;
mod routes;
mod state;
mod upstream;

use std::time::Duration;

use axum::extract::DefaultBodyLimit;
use axum::routing::{get, post};
use axum::Router;
use tracing_subscriber::EnvFilter;

use crate::config::Config;
use crate::state::AppState;
use crate::upstream::Keyring;

#[tokio::main]
async fn main() {
    if let Err(err) = run().await {
        eprintln!("[fatal] {err}");
        std::process::exit(1);
    }
}

async fn run() -> Result<(), Box<dyn std::error::Error>> {
    // ── config ────────────────────────────────────────────────────────────
    let cfg_path = std::env::var("WAVE_PROXY_CONFIG")
        .unwrap_or_else(|_| "config/default.toml".to_string());
    let cfg = Config::load(&cfg_path)?;

    // ── telemetry ─────────────────────────────────────────────────────────
    let filter = EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| EnvFilter::new(cfg.telemetry.log_level.clone()));
    tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_target(false)
        .compact()
        .init();

    // ── state (secrets come from the environment only) ────────────────────
    let keyring = Keyring::from_config(&cfg)?;
    let key_count = keyring.len();
    let bind = cfg.server.bind.clone();
    let max_body = cfg.server.max_body_bytes;
    let graceful_ms = cfg.server.graceful_shutdown_ms;

    let state = AppState::new(cfg, keyring)?;

    // ── router ────────────────────────────────────────────────────────────
    let app = Router::new()
        .route("/v1/chat/completions", post(routes::chat))
        .route("/v1/messages", post(routes::messages))
        .route("/v1/models", get(routes::models))
        .route("/healthz", get(routes::healthz))
        .route("/readyz", get(routes::readyz))
        .route("/metrics", get(routes::metrics))
        .fallback(routes::not_found)
        .layer(DefaultBodyLimit::max(max_body))
        .with_state(state.clone());

    let listener = tokio::net::TcpListener::bind(&bind).await?;

    tracing::info!(
        bind = %bind,
        keys = key_count,
        max_body_bytes = max_body,
        config = %cfg_path,
        "waveai-proxy is ready"
    );
    println!();
    println!("  waveai-proxy  ->  http://{bind}");
    println!("  OpenAI    :  POST http://{bind}/v1/chat/completions");
    println!("  Anthropic :  POST http://{bind}/v1/messages");
    println!("  Models    :  GET  http://{bind}/v1/models");
    println!("  Health    :  GET  http://{bind}/healthz  /readyz  /metrics");
    println!();

    serve_with_bounded_drain(listener, app, graceful_ms).await;
    Ok(())
}

/// Serve until Ctrl+C, then drain with a hard time limit
/// (so a long-running stream can never block shutdown forever).
async fn serve_with_bounded_drain(
    listener: tokio::net::TcpListener,
    app: axum::Router,
    graceful_ms: u64,
) {
    use std::future::IntoFuture;

    let (close_tx, close_rx) = tokio::sync::oneshot::channel::<()>();
    let server = axum::serve(listener, app).with_graceful_shutdown(async move {
        let _ = close_rx.await;
    });

    let server_task = tokio::spawn(server.into_future());

    if tokio::signal::ctrl_c().await.is_err() {
        tracing::error!("failed to install the Ctrl+C signal handler");
    }
    tracing::info!(drain_ms = graceful_ms, "shutdown signal received, draining");
    let _ = close_tx.send(());

    match tokio::time::timeout(Duration::from_millis(graceful_ms), server_task).await {
        Ok(Ok(Ok(()))) => tracing::info!("drained cleanly, exiting"),
        Ok(Ok(Err(e))) => tracing::error!(error = %e, "server stopped with an error"),
        Ok(Err(e)) => tracing::error!(error = %e, "server task panicked"),
        Err(_) => tracing::warn!(
            drain_ms = graceful_ms,
            "drain exceeded the deadline, forcing shutdown (in-flight requests are cut)"
        ),
    }
}
