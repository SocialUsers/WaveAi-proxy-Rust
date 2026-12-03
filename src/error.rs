//! The single error type used across the program, rendered as an
//! OpenAI-compatible HTTP response so existing SDKs can parse it normally.

use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::Json;

#[derive(Debug, thiserror::Error)]
pub enum ProxyError {
    #[error("proxy is at capacity: too many in-flight requests")]
    Busy,

    #[error("upstream circuit breaker is open: backing off, retry shortly")]
    CircuitOpen,

    #[error("upstream unreachable: {0}")]
    Unreachable(String),

    #[error("upstream timeout ({0})")]
    Timeout(&'static str),

    #[error("bad request: {0}")]
    BadRequest(String),
}

impl ProxyError {
    pub fn status(&self) -> StatusCode {
        match self {
            ProxyError::Busy => StatusCode::SERVICE_UNAVAILABLE,
            ProxyError::CircuitOpen => StatusCode::SERVICE_UNAVAILABLE,
            ProxyError::Unreachable(_) => StatusCode::BAD_GATEWAY,
            ProxyError::Timeout(_) => StatusCode::GATEWAY_TIMEOUT,
            ProxyError::BadRequest(_) => StatusCode::BAD_REQUEST,
        }
    }

    fn kind(&self) -> &'static str {
        match self {
            ProxyError::Busy => "proxy_overloaded",
            ProxyError::CircuitOpen => "upstream_circuit_open",
            ProxyError::Unreachable(_) => "upstream_unreachable",
            ProxyError::Timeout(_) => "upstream_timeout",
            ProxyError::BadRequest(_) => "invalid_request_error",
        }
    }
}

impl IntoResponse for ProxyError {
    fn into_response(self) -> Response {
        let status = self.status();
        let body = serde_json::json!({
            "error": {
                "message": self.to_string(),
                "type": self.kind(),
                "code": self.kind(),
            }
        });
        let mut resp = (status, Json(body)).into_response();
        if status == StatusCode::SERVICE_UNAVAILABLE {
            // Tell the client how long to wait before retrying:
            // fail fast, but keep it from hammering us.
            resp.headers_mut()
                .insert("retry-after", "2".parse().expect("static value"));
        }
        resp
    }
}
