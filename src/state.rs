//! AppState plus construction of the upstream HTTP client.
//!
//! Rationale: a generous connection pool, keepalive on, tcp_nodelay on, and
//! **no single overall timeout on the client** — timeouts are layered explicitly
//! (connect / ttfb / idle / total) in the relay instead.

use std::sync::Arc;
use std::time::{Duration, Instant};

use bytes::Bytes;
use tokio::sync::{Mutex, Semaphore};

use crate::config::Config;
use crate::upstream::{Keyring, Stats};

#[derive(Clone)]
pub struct AppState(pub Arc<Inner>);

pub struct Inner {
    pub cfg: Config,
    pub http: reqwest::Client,
    pub keyring: Arc<Keyring>,
    pub inflight: Arc<Semaphore>,
    pub stats: Arc<Stats>,
    pub models_cache: Mutex<ModelsCache>,
    pub started: Instant,
    pub base_url: String,
}

#[derive(Default)]
pub struct ModelsCache {
    pub body: Option<Bytes>,
    pub at: Option<Instant>,
}

impl AppState {
    pub fn new(cfg: Config, keyring: Keyring) -> Result<Self, String> {
        let http = reqwest::Client::builder()
            .connect_timeout(cfg.connect_timeout())
            .pool_max_idle_per_host(cfg.upstream.pool_max_idle_per_host)
            .pool_idle_timeout(Duration::from_secs(90))
            .tcp_keepalive(Duration::from_secs(cfg.upstream.tcp_keepalive_secs.max(1)))
            .tcp_nodelay(true)
            .user_agent(concat!("waveai-proxy/", env!("CARGO_PKG_VERSION")))
            .build()
            .map_err(|e| format!("failed to build the HTTP client: {e}"))?;

        let base_url = cfg.upstream.base_url.trim_end_matches('/').to_string();
        let permits = cfg.limits.global_max_inflight.max(1);

        Ok(Self(Arc::new(Inner {
            http,
            keyring: Arc::new(keyring),
            inflight: Arc::new(Semaphore::new(permits)),
            stats: Arc::new(Stats::default()),
            models_cache: Mutex::new(ModelsCache::default()),
            started: Instant::now(),
            base_url,
            cfg,
        })))
    }

    /// Number of requests actually in flight right now (used as a gauge).
    pub fn inflight_count(&self) -> usize {
        self.0.cfg.limits.global_max_inflight - self.0.inflight.available_permits()
    }

    /// Map a client-supplied model name to one the upstream actually knows.
    pub fn resolve_model(&self, model: &str, anthropic_surface: bool) -> String {
        let models = &self.0.cfg.models;
        if let Some(mapped) = models.aliases.get(model) {
            return mapped.clone();
        }
        // The upstream uses vendor/model ids — anything containing "/" is already valid.
        if model.contains('/') {
            return model.to_string();
        }
        let looks_anthropic = model.starts_with("claude");
        if (anthropic_surface || looks_anthropic) && models.default_anthropic.is_some() {
            return models.default_anthropic.clone().unwrap_or_else(|| model.to_string());
        }
        model.to_string()
    }
}

impl std::ops::Deref for AppState {
    type Target = Inner;
    fn deref(&self) -> &Inner {
        &self.0
    }
}
