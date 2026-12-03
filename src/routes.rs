//! Route handlers: every HTTP entry point of the proxy.

use std::sync::atomic::Ordering;
use std::time::Duration;

use axum::body::Body;
use axum::extract::State;
use axum::http::{header, HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use bytes::Bytes;

use crate::relay::{self, Surface};
use crate::state::AppState;

/// POST /v1/chat/completions — OpenAI-compatible
pub async fn chat(st: State<AppState>, headers: HeaderMap, body: Bytes) -> Response {
    match relay::relay(st.0.clone(), Surface::OpenAi, headers, body).await {
        Ok(r) => r,
        Err(e) => {
            st.0.stats.errors.fetch_add(1, Ordering::Relaxed);
            e.into_response()
        }
    }
}

/// POST /v1/messages — Anthropic-compatible (Claude Code / Anthropic SDK)
pub async fn messages(st: State<AppState>, headers: HeaderMap, body: Bytes) -> Response {
    match relay::relay(st.0.clone(), Surface::Anthropic, headers, body).await {
        Ok(r) => r,
        Err(e) => {
            st.0.stats.errors.fetch_add(1, Ordering::Relaxed);
            e.into_response()
        }
    }
}

/// GET /v1/models — cached, because this upstream endpoint needs no key at all.
pub async fn models(st: State<AppState>) -> Response {
    let state = st.0;
    let ttl = state.cfg.models_ttl();

    // Fast path.
    {
        let cache = state.models_cache.lock().await;
        if let (Some(body), Some(at)) = (&cache.body, cache.at) {
            if at.elapsed() < ttl {
                return json_response(body.clone(), StatusCode::OK);
            }
        }
    }

    let url = format!("{}/v1/models", state.base_url);
    let mut req = state.http.get(&url).timeout(Duration::from_secs(10));
    if let Some(guard) = state.keyring.pick() {
        req = req.header("authorization", format!("Bearer {}", guard.key().secret()));
    }

    match req.send().await {
        Ok(resp) if resp.status().is_success() => match resp.bytes().await {
            Ok(bytes) => {
                let mut cache = state.models_cache.lock().await;
                cache.body = Some(bytes.clone());
                cache.at = Some(std::time::Instant::now());
                json_response(bytes, StatusCode::OK)
            }
            Err(e) => degraded_or_error(&state, format!("failed to read models: {e}")).await,
        },
        Ok(resp) => {
            // Upstream answered badly -> serve the previous copy if we have one.
            let code = resp.status();
            degraded_or_error(&state, format!("upstream returned {code}")).await
        }
        Err(e) => degraded_or_error(&state, format!("cannot reach upstream: {e}")).await,
    }
}

/// A stale cache entry beats an error, if one exists.
async fn degraded_or_error(state: &AppState, reason: String) -> Response {
    let cache = state.models_cache.lock().await;
    if let Some(body) = &cache.body {
        tracing::warn!(%reason, "serving a stale models cache");
        return json_response(body.clone(), StatusCode::OK);
    }
    drop(cache);
    tracing::error!(%reason, "models unavailable");
    (
        StatusCode::BAD_GATEWAY,
        axum::Json(serde_json::json!({
            "error": { "message": reason, "type": "upstream_unavailable" }
        })),
    )
        .into_response()
}

fn json_response(bytes: Bytes, status: StatusCode) -> Response {
    Response::builder()
        .status(status)
        .header(header::CONTENT_TYPE, "application/json")
        .header(header::CACHE_CONTROL, "no-store")
        .body(Body::from(bytes))
        .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response())
}

/// GET /healthz — the process is alive (touches no network).
pub async fn healthz() -> &'static str {
    "ok"
}

/// GET /readyz — is the upstream actually usable right now?
/// (This upstream endpoint needs no key, so it is a cheap probe.)
pub async fn readyz(st: State<AppState>) -> Response {
    let state = st.0;
    let url = format!("{}/health", state.base_url);
    match state
        .http
        .get(&url)
        .timeout(Duration::from_secs(3))
        .send()
        .await
    {
        Ok(resp) if resp.status().is_success() => (StatusCode::OK, "ready\n").into_response(),
        Ok(resp) => (
            StatusCode::SERVICE_UNAVAILABLE,
            format!("upstream status {}\n", resp.status()),
        )
            .into_response(),
        Err(e) => (
            StatusCode::SERVICE_UNAVAILABLE,
            format!("upstream unreachable: {e}\n"),
        )
            .into_response(),
    }
}

/// GET /metrics — Prometheus text format (no extra exporter dependency needed).
pub async fn metrics(st: State<AppState>) -> Response {
    let state = st.0;
    let inflight = state.inflight_count();
    let snapshot = state.keyring.snapshot();
    let body = state.stats.render_prometheus(inflight, &snapshot);
    let mut out = format!(
        "# TYPE waveai_proxy_uptime_seconds counter\nwaveai_proxy_uptime_seconds {}\n",
        state.started.elapsed().as_secs()
    );
    out.push_str(&body);
    (
        StatusCode::OK,
        [(header::CONTENT_TYPE, "text/plain; version=0.0.4")],
        out,
    )
        .into_response()
}

/// Anything else.
pub async fn not_found() -> Response {
    (
        StatusCode::NOT_FOUND,
        axum::Json(serde_json::json!({
            "error": {
                "message": "no such endpoint (try /v1/chat/completions, /v1/messages, /v1/models)",
                "type": "invalid_request_error"
            }
        })),
    )
        .into_response()
}
