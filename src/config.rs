//! Configuration: parse + validate, failing fast.
//!
//! Every field has a default so an empty config file still runs.
//! `deny_unknown_fields` turns a typo into an immediate startup error
//! instead of a silently ignored setting.

use serde::Deserialize;
use std::collections::HashMap;
use std::time::Duration;

#[derive(Debug, Clone, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Config {
    pub server: ServerCfg,
    pub upstream: UpstreamCfg,
    pub limits: LimitsCfg,
    pub retry: RetryCfg,
    pub breaker: BreakerCfg,
    pub stream: StreamCfg,
    pub cache: CacheCfg,
    pub telemetry: TelemetryCfg,
    pub models: ModelsCfg,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            server: ServerCfg::default(),
            upstream: UpstreamCfg::default(),
            limits: LimitsCfg::default(),
            retry: RetryCfg::default(),
            breaker: BreakerCfg::default(),
            stream: StreamCfg::default(),
            cache: CacheCfg::default(),
            telemetry: TelemetryCfg::default(),
            models: ModelsCfg::default(),
        }
    }
}

#[derive(Debug, Clone, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct ServerCfg {
    pub bind: String,
    pub max_body_bytes: usize,
    pub graceful_shutdown_ms: u64,
}

impl Default for ServerCfg {
    fn default() -> Self {
        Self {
            bind: "127.0.0.1:8787".into(),
            max_body_bytes: 4 * 1024 * 1024,
            graceful_shutdown_ms: 10_000,
        }
    }
}

#[derive(Debug, Clone, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct UpstreamCfg {
    pub base_url: String,
    pub connect_timeout_ms: u64,
    pub ttfb_timeout_ms: u64,
    pub idle_stream_timeout_ms: u64,
    pub total_timeout_ms: u64,
    pub pool_max_idle_per_host: usize,
    pub tcp_keepalive_secs: u64,
    pub anthropic_version: String,
    pub keys: Vec<KeyCfg>,
}

impl Default for UpstreamCfg {
    fn default() -> Self {
        Self {
            base_url: "https://api.usewave.ai".into(),
            connect_timeout_ms: 3_000,
            ttfb_timeout_ms: 180_000,
            idle_stream_timeout_ms: 90_000,
            total_timeout_ms: 600_000,
            pool_max_idle_per_host: 64,
            tcp_keepalive_secs: 30,
            anthropic_version: "2023-06-01".into(),
            keys: vec![KeyCfg::default()],
        }
    }
}

#[derive(Debug, Clone, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct KeyCfg {
    pub id: String,
    pub secret_env: String,
    pub max_inflight: usize,
}

impl Default for KeyCfg {
    fn default() -> Self {
        Self {
            id: "k1".into(),
            secret_env: "WAVE_KEY_1".into(),
            max_inflight: 32,
        }
    }
}

#[derive(Debug, Clone, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct LimitsCfg {
    pub global_max_inflight: usize,
    pub queue_depth: usize,
}

impl Default for LimitsCfg {
    fn default() -> Self {
        Self {
            global_max_inflight: 128,
            queue_depth: 256,
        }
    }
}

#[derive(Debug, Clone, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct RetryCfg {
    pub max_attempts: u32,
    pub base_backoff_ms: u64,
    pub budget_ratio: f64,
}

impl Default for RetryCfg {
    fn default() -> Self {
        Self {
            max_attempts: 3,
            base_backoff_ms: 150,
            budget_ratio: 0.10,
        }
    }
}

#[derive(Debug, Clone, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct BreakerCfg {
    pub error_ratio_threshold: f64,
    pub window_secs: u64,
    pub min_samples: usize,
    pub open_for_secs: u64,
}

impl Default for BreakerCfg {
    fn default() -> Self {
        Self {
            error_ratio_threshold: 0.5,
            window_secs: 30,
            min_samples: 20,
            open_for_secs: 15,
        }
    }
}

#[derive(Debug, Clone, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct StreamCfg {
    pub heartbeat_ms: u64,
}

impl Default for StreamCfg {
    fn default() -> Self {
        Self { heartbeat_ms: 15_000 }
    }
}

#[derive(Debug, Clone, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct CacheCfg {
    pub models_ttl_secs: u64,
}

impl Default for CacheCfg {
    fn default() -> Self {
        Self { models_ttl_secs: 300 }
    }
}

#[derive(Debug, Clone, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct TelemetryCfg {
    pub log_level: String,
}

impl Default for TelemetryCfg {
    fn default() -> Self {
        Self { log_level: "info".into() }
    }
}

#[derive(Debug, Clone, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct ModelsCfg {
    pub default_anthropic: Option<String>,
    pub aliases: HashMap<String, String>,
}

impl Default for ModelsCfg {
    fn default() -> Self {
        Self { default_anthropic: None, aliases: HashMap::new() }
    }
}

impl Config {
    /// Load from a file (a missing file means "pure defaults").
    pub fn load(path: &str) -> Result<Self, String> {
        let text = match std::fs::read_to_string(path) {
            Ok(t) => t,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                return Ok(Config::default());
            }
            Err(e) => return Err(format!("cannot read config '{path}': {e}")),
        };
        let cfg: Config =
            toml::from_str(&text).map_err(|e| format!("config '{path}' is malformed: {e}"))?;
        cfg.validate()?;
        Ok(cfg)
    }

    /// Reject values that would only blow up later, silently, at runtime.
    pub fn validate(&self) -> Result<(), String> {
        if self.upstream.keys.is_empty() {
            return Err("at least one [[upstream.keys]] entry is required".into());
        }
        if self.retry.max_attempts == 0 {
            return Err("retry.max_attempts must be >= 1".into());
        }
        if !(0.0..=1.0).contains(&self.retry.budget_ratio) {
            return Err("retry.budget_ratio must be between 0.0 and 1.0".into());
        }
        if !(0.0..=1.0).contains(&self.breaker.error_ratio_threshold) {
            return Err("breaker.error_ratio_threshold must be between 0.0 and 1.0".into());
        }
        if self.server.max_body_bytes < 1024 {
            return Err("server.max_body_bytes is too small".into());
        }
        if self.limits.global_max_inflight == 0 {
            return Err("limits.global_max_inflight must be > 0".into());
        }
        if !self.upstream.base_url.starts_with("http") {
            return Err("upstream.base_url must start with http:// or https://".into());
        }
        for k in &self.upstream.keys {
            if k.max_inflight == 0 {
                return Err(format!("key '{}': max_inflight must be > 0", k.id));
            }
        }
        Ok(())
    }

    pub fn connect_timeout(&self) -> Duration {
        Duration::from_millis(self.upstream.connect_timeout_ms)
    }
    pub fn ttfb_timeout(&self) -> Duration {
        Duration::from_millis(self.upstream.ttfb_timeout_ms)
    }
    pub fn idle_stream_timeout(&self) -> Duration {
        Duration::from_millis(self.upstream.idle_stream_timeout_ms)
    }
    pub fn total_timeout(&self) -> Duration {
        Duration::from_millis(self.upstream.total_timeout_ms)
    }
    pub fn heartbeat(&self) -> Duration {
        Duration::from_millis(self.stream.heartbeat_ms)
    }
    pub fn models_ttl(&self) -> Duration {
        Duration::from_secs(self.cache.models_ttl_secs)
    }
}
