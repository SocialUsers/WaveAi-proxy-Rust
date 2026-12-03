//! The heart of the proxy: forward the request upstream with four layered
//! timeouts, full-jitter retries under a budget, a circuit breaker, and
//! pass-through streaming.

use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::{Duration, Instant};

use axum::body::Body;
use axum::http::{header, HeaderMap, StatusCode};
use axum::response::Response;
use bytes::Bytes;
use futures_util::StreamExt;
use rand::Rng;
use tokio::sync::OwnedSemaphorePermit;

use crate::error::ProxyError;
use crate::state::AppState;
use crate::upstream::{KeyGuard, Stats};

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Surface {
    OpenAi,
    Anthropic,
}

impl Surface {
    fn path(self) -> &'static str {
        match self {
            Surface::OpenAi => "/v1/chat/completions",
            Surface::Anthropic => "/v1/messages",
        }
    }
    fn is_anthropic(self) -> bool {
        matches!(self, Surface::Anthropic)
    }
}

/// Reads only the metadata we need; the body itself is left untouched.
#[derive(serde::Deserialize)]
struct BodyPeek {
    #[serde(default)]
    model: Option<String>,
    #[serde(default)]
    stream: Option<bool>,
}

pub async fn relay(
    state: AppState,
    surface: Surface,
    client_headers: HeaderMap,
    body: Bytes,
) -> Result<Response, ProxyError> {
    let stats = Arc::clone(&state.stats);
    stats.on_request();

    // ── 1) Cheap metadata read ───────────────────────────────────────────
    let peek: BodyPeek = serde_json::from_slice(&body)
        .map_err(|e| ProxyError::BadRequest(format!("body must be a JSON object: {e}")))?;
    let is_stream = peek.stream.unwrap_or(false);
    let client_model = peek.model.unwrap_or_default();
    if client_model.is_empty() {
        return Err(ProxyError::BadRequest("missing required field 'model'".into()));
    }

    // ── 2) Model aliasing (rewrite the body only when actually needed) ───
    let upstream_model = state.resolve_model(&client_model, surface.is_anthropic());
    let body = if upstream_model != client_model {
        rewrite_model(&body, &upstream_model)?
    } else {
        body
    };

    // ── 3) Admission control: take only what we can handle, fail fast ────
    let permit = match tokio::time::timeout(
        Duration::from_millis(250),
        Arc::clone(&state.inflight).acquire_owned(),
    )
    .await
    {
        Ok(Ok(p)) => p,
        Ok(Err(_)) => return Err(ProxyError::Busy),
        Err(_) => {
            stats.rejected.fetch_add(1, Ordering::Relaxed);
            return Err(ProxyError::Busy);
        }
    };

    // ── 4) Upstream headers (built once) ─────────────────────────────────
    let accept: &'static str = if is_stream {
        "text/event-stream"
    } else {
        "application/json"
    };
    let anthropic_version = client_headers
        .get("anthropic-version")
        .and_then(|v| v.to_str().ok())
        .map(|s| s.to_owned())
        .unwrap_or_else(|| state.cfg.upstream.anthropic_version.clone());
    let anthropic_beta = client_headers
        .get("anthropic-beta")
        .and_then(|v| v.to_str().ok())
        .map(|s| s.to_owned());

    let url = format!("{}{}", state.base_url, surface.path());
    let max_attempts = state.cfg.retry.max_attempts.max(1);
    let base_backoff_ms = state.cfg.retry.base_backoff_ms;
    let budget_ratio = state.cfg.retry.budget_ratio;

    // ── 5) Attempt loop ──────────────────────────────────────────────────
    let mut attempt: u32 = 0;
    loop {
        attempt += 1;

        // Every breaker open = the upstream is down -> fail fast with 503 so the
        // client backs off. (A missing key is a startup error, caught much earlier.)
        let guard = match state.keyring.pick() {
            Some(g) => g,
            None => {
                stats.rejected.fetch_add(1, Ordering::Relaxed);
                return Err(ProxyError::CircuitOpen);
            }
        };

        let mut req = state
            .http
            .post(&url)
            .header(header::CONTENT_TYPE, "application/json")
            .header(header::ACCEPT, accept)
            .header("authorization", format!("Bearer {}", guard.key().secret()))
            .body(body.clone());
        if surface.is_anthropic() {
            req = req
                .header("x-api-key", guard.key().secret())
                .header("anthropic-version", anthropic_version.clone());
            if let Some(beta) = &anthropic_beta {
                req = req.header("anthropic-beta", beta.clone());
            }
        }

        // TTFB timeout: wait for the first byte (the response headers).
        let sent = tokio::time::timeout(state.cfg.ttfb_timeout(), req.send()).await;

        let resp = match sent {
            Ok(Ok(r)) => r,
            Ok(Err(e)) => {
                // Network failure / refused / TLS error.
                guard.key().breaker.record(false);
                if attempt < max_attempts && stats.allow_retry(budget_ratio) {
                    stats.retries.fetch_add(1, Ordering::Relaxed);
                    tracing::warn!(attempt, error = %e, "upstream network error, retrying");
                    tokio::time::sleep(backoff(attempt, None, base_backoff_ms)).await;
                    continue;
                }
                stats.errors.fetch_add(1, Ordering::Relaxed);
                return Err(ProxyError::Unreachable(e.to_string()));
            }
            Err(_) => {
                guard.key().breaker.record(false);
                if attempt < max_attempts && stats.allow_retry(budget_ratio) {
                    stats.retries.fetch_add(1, Ordering::Relaxed);
                    tracing::warn!(attempt, "upstream ttfb timeout, retrying");
                    tokio::time::sleep(backoff(attempt, None, base_backoff_ms)).await;
                    continue;
                }
                stats.errors.fetch_add(1, Ordering::Relaxed);
                return Err(ProxyError::Timeout("ttfb"));
            }
        };

        let status = resp.status();

        // ── Success ──────────────────────────────────────────────────────
        if status.is_success() {
            guard.key().breaker.record(true);
            if is_stream {
                return Ok(build_stream(state.clone(), resp, guard, permit));
            }
            return build_plain(state.clone(), resp, permit).await;
        }

        // ── Failure: read the body so the client sees the real reason ─────
        let retry_after = parse_retry_after(&resp);
        let body_bytes = read_limited(resp, 64 * 1024).await;
        let code = status.as_u16();

        // 401/403/5xx = the upstream (or key) is in trouble;
        // any other 4xx = the client sent something bad, which is not the upstream's fault.
        guard.key().breaker.record(!is_key_failure(code));

        if status.is_server_error() {
            stats.upstream_5xx.fetch_add(1, Ordering::Relaxed);
        }

        let key_dead = matches!(code, 401 | 403) && state.keyring.len() == 1;
        let retryable = matches!(
            code,
            408 | 409 | 425 | 429 | 500 | 502 | 503 | 504 | 522 | 524 | 529
        );

        // If upstream asks us to come back in a long time, sleeping here would
        // stall the client for that long and still end in the same error.
        // Forward the response (with its Retry-After) immediately instead.
        let slow_down = retry_after
            .map(|d| d >= Duration::from_secs(5))
            .unwrap_or(false);

        if retryable
            && !key_dead
            && !slow_down
            && attempt < max_attempts
            && stats.allow_retry(budget_ratio)
        {
            stats.retries.fetch_add(1, Ordering::Relaxed);
            tracing::warn!(
                attempt,
                status = code,
                wait_ms = backoff(attempt, retry_after, base_backoff_ms).as_millis() as u64,
                "upstream returned a retryable status"
            );
            tokio::time::sleep(backoff(attempt, retry_after, base_backoff_ms)).await;
            continue;
        }

        stats.errors.fetch_add(1, Ordering::Relaxed);
        tracing::warn!(status = code, attempts = attempt, "upstream rejected the request");
        return Ok(forward_upstream_error(
            status,
            body_bytes,
            attempt,
            retry_after,
        ));
    }
}

// ─────────────────────────── response builders ───────────────────────────

/// Non-stream: read the whole body under the total timeout, then forward it.
async fn build_plain(
    state: AppState,
    resp: reqwest::Response,
    _permit: OwnedSemaphorePermit,
) -> Result<Response, ProxyError> {
    let content_type = resp
        .headers()
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("application/json")
        .to_owned();

    let upstream_req_id = resp
        .headers()
        .get("x-request-id")
        .and_then(|v| v.to_str().ok())
        .map(|s| s.to_owned());

    let bytes = match tokio::time::timeout(state.cfg.total_timeout(), resp.bytes()).await {
        Err(_) => return Err(ProxyError::Timeout("total")),
        Ok(Err(e)) => return Err(ProxyError::Unreachable(e.to_string())),
        Ok(Ok(b)) => b,
    };

    let mut builder = Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_TYPE, content_type)
        .header(header::CONTENT_LENGTH, bytes.len());
    if let Some(id) = upstream_req_id {
        builder = builder.header("x-upstream-request-id", id);
    }
    builder
        .body(Body::from(bytes))
        .map_err(|e| ProxyError::Unreachable(e.to_string()))
}

/// Stream: raw byte pass-through + heartbeat + idle timeout + early cancel
/// when the client goes away.
fn build_stream(
    state: AppState,
    resp: reqwest::Response,
    guard: KeyGuard,
    permit: OwnedSemaphorePermit,
) -> Response {
    let upstream_req_id = resp
        .headers()
        .get("x-request-id")
        .and_then(|v| v.to_str().ok())
        .map(|s| s.to_owned());

    let inner = resp.bytes_stream();
    let heartbeat = state.cfg.heartbeat();
    let idle_timeout = state.cfg.idle_stream_timeout();
    let stats = Arc::clone(&state.stats);

    let body_stream = async_stream::stream! {
        // Hold the in-flight slots for the entire lifetime of the stream,
        // and keep the active-stream gauge accurate.
        let _keep = (guard, permit);
        let _active = ActiveStream::new(Arc::clone(&stats));

        futures_util::pin_mut!(inner);
        let mut ticker = tokio::time::interval(heartbeat);
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        ticker.reset();
        let mut last_data = Instant::now();

        loop {
            tokio::select! {
                item = inner.next() => {
                    match item {
                        Some(Ok(chunk)) => {
                            last_data = Instant::now();
                            ticker.reset();
                            yield Ok::<Bytes, std::io::Error>(chunk);
                        }
                        Some(Err(e)) => {
                            yield Err(io_err(e));
                            break;
                        }
                        None => break,
                    }
                }
                _ = ticker.tick() => {
                    if last_data.elapsed() >= idle_timeout {
                        yield Err(io_err("upstream stream idle timeout"));
                        break;
                    }
                    // An SSE comment line: keeps intermediates from cutting the connection.
                    yield Ok(Bytes::from_static(b": proxy-heartbeat\n\n"));
                }
            }
        }
    };

    let mut builder = Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_TYPE, "text/event-stream; charset=utf-8")
        .header(header::CACHE_CONTROL, "no-cache")
        .header(header::CONNECTION, "keep-alive")
        .header("x-accel-buffering", "no");
    if let Some(id) = upstream_req_id {
        builder = builder.header("x-upstream-request-id", id);
    }
    builder
        .body(Body::from_stream(body_stream))
        .unwrap_or_else(|_| {
            Response::builder()
                .status(StatusCode::INTERNAL_SERVER_ERROR)
                .body(Body::empty())
                .expect("static response")
        })
}

struct ActiveStream(Arc<Stats>);

impl ActiveStream {
    fn new(stats: Arc<Stats>) -> Self {
        stats.stream_active.fetch_add(1, Ordering::Relaxed);
        Self(stats)
    }
}

impl Drop for ActiveStream {
    fn drop(&mut self) {
        self.0.stream_active.fetch_sub(1, Ordering::Relaxed);
    }
}

// ─────────────────────────── helpers ───────────────────────────

fn io_err(e: impl std::fmt::Display) -> std::io::Error {
    std::io::Error::new(std::io::ErrorKind::Other, e.to_string())
}

/// Failures that are genuinely worth opening the breaker for.
///
/// 429 is deliberately excluded: it means "slow down", or that *this model's*
/// budget is exhausted (e.g. opus running out of quota). It does not mean the
/// key or the upstream is broken. Counting it would let a single exhausted
/// model open the breaker for the whole key and take down models that are fine.
fn is_key_failure(code: u16) -> bool {
    matches!(code, 401 | 403) || (500..=599).contains(&code)
}

/// Full-jitter backoff, honouring `retry-after`.
fn backoff(attempt: u32, retry_after: Option<Duration>, base_ms: u64) -> Duration {
    let exp = base_ms.saturating_mul(1u64 << (attempt.saturating_sub(1)).min(5));
    let capped = exp.min(3_000);
    let jittered = if capped == 0 {
        0
    } else {
        rand::thread_rng().gen_range(0..=capped)
    };
    let mut d = Duration::from_millis(jittered);
    if let Some(ra) = retry_after {
        d = d.max(ra.min(Duration::from_secs(10)));
    }
    d
}

fn parse_retry_after(resp: &reqwest::Response) -> Option<Duration> {
    let raw = resp.headers().get("retry-after")?.to_str().ok()?;
    raw.trim().parse::<u64>().ok().map(Duration::from_secs)
}

/// Read a size-capped body (used only on the error path).
async fn read_limited(resp: reqwest::Response, limit: usize) -> Bytes {
    let mut stream = resp.bytes_stream();
    let mut buf: Vec<u8> = Vec::with_capacity(1024);
    while let Some(chunk) = stream.next().await {
        let Ok(chunk) = chunk else { break };
        let remaining = limit.saturating_sub(buf.len());
        if remaining == 0 {
            break;
        }
        buf.extend_from_slice(&chunk[..chunk.len().min(remaining)]);
        if buf.len() >= limit {
            break;
        }
    }
    Bytes::from(buf)
}

/// Rewrite only the `model` field, preserving every other field as-is.
fn rewrite_model(body: &Bytes, model: &str) -> Result<Bytes, ProxyError> {
    let mut value: serde_json::Value = serde_json::from_slice(body)
        .map_err(|e| ProxyError::BadRequest(format!("body must be JSON: {e}")))?;
    let obj = value
        .as_object_mut()
        .ok_or_else(|| ProxyError::BadRequest("body must be a JSON object".into()))?;
    obj.insert("model".into(), serde_json::Value::String(model.to_string()));
    serde_json::to_vec(&value)
        .map(Bytes::from)
        .map_err(|e| ProxyError::BadRequest(format!("failed to serialize the body: {e}")))
}

/// Forward the upstream error as-is (transparent), so it can actually be debugged.
fn forward_upstream_error(
    status: StatusCode,
    body: Bytes,
    attempts: u32,
    retry_after: Option<Duration>,
) -> Response {
    let mut builder = Response::builder()
        .status(status)
        .header(header::CONTENT_TYPE, "application/json")
        .header("x-proxy-attempts", attempts.to_string());
    if let Some(ra) = retry_after {
        builder = builder.header(header::RETRY_AFTER, ra.as_secs().to_string());
    }
    builder.body(Body::from(body)).unwrap_or_else(|_| {
        Response::builder()
            .status(StatusCode::BAD_GATEWAY)
            .body(Body::empty())
            .expect("static response")
    })
}
