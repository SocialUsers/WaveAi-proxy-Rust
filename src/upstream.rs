//! Upstream plumbing: keyring (multiple keys + health), circuit breaker, stats.

use parking_lot::Mutex;
use std::collections::VecDeque;
use std::ops::Deref;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use crate::config::{BreakerCfg, Config};

// ─────────────────────────── Circuit breaker ───────────────────────────

#[derive(Debug, Default)]
struct BrkInner {
    /// Sliding window of outcomes: (when, succeeded?)
    window: VecDeque<(Instant, bool)>,
    open_until: Option<Instant>,
    probe_inflight: bool,
}

pub struct Breaker {
    threshold: f64,
    window: Duration,
    min_samples: usize,
    open_for: Duration,
    inner: Mutex<BrkInner>,
}

impl Breaker {
    pub fn new(cfg: &BreakerCfg) -> Self {
        Self {
            threshold: cfg.error_ratio_threshold,
            window: Duration::from_secs(cfg.window_secs.max(1)),
            min_samples: cfg.min_samples.max(1),
            open_for: Duration::from_secs(cfg.open_for_secs.max(1)),
            inner: Mutex::new(BrkInner::default()),
        }
    }

    /// Ask permission for one attempt (HalfOpen lets exactly one probe through).
    pub fn allow(&self) -> bool {
        let mut g = self.inner.lock();
        let now = Instant::now();
        match g.open_until {
            None => true,
            Some(until) if now < until => false,
            Some(_) => {
                if g.probe_inflight {
                    false
                } else {
                    g.probe_inflight = true;
                    true
                }
            }
        }
    }

    /// Record the outcome of one attempt.
    pub fn record(&self, ok: bool) {
        let mut g = self.inner.lock();
        let now = Instant::now();

        if g.probe_inflight {
            g.probe_inflight = false;
            if ok {
                // Recovered.
                g.open_until = None;
                g.window.clear();
            } else {
                g.open_until = Some(now + self.open_for);
            }
            return;
        }

        g.window.push_back((now, ok));
        let cutoff = now.checked_sub(self.window).unwrap_or(now);
        while let Some((t, _)) = g.window.front() {
            if *t < cutoff {
                g.window.pop_front();
            } else {
                break;
            }
        }

        if g.open_until.is_none() && g.window.len() >= self.min_samples {
            let fails = g.window.iter().filter(|(_, ok)| !ok).count();
            let ratio = fails as f64 / g.window.len() as f64;
            if ratio >= self.threshold {
                g.open_until = Some(now + self.open_for);
            }
        }
    }

    pub fn state_name(&self) -> &'static str {
        let g = self.inner.lock();
        match g.open_until {
            None => "closed",
            Some(until) if Instant::now() < until => "open",
            Some(_) => "half_open",
        }
    }
}

// ─────────────────────────── Keyring ───────────────────────────

pub struct Key {
    pub id: String,
    secret: String,
    max_inflight: usize,
    inflight: AtomicU64,
    pub breaker: Breaker,
}

impl Key {
    pub fn secret(&self) -> &str {
        &self.secret
    }
}

pub struct Keyring {
    keys: Vec<Key>,
}

/// Holds the "in-flight slot" of one key and returns it on drop.
/// Holds an `Arc` internally so it can be moved into a stream (must be `'static`).
pub struct KeyGuard {
    ring: Arc<Keyring>,
    idx: usize,
}

impl KeyGuard {
    pub fn key(&self) -> &Key {
        &self.ring.keys[self.idx]
    }
}

impl Deref for KeyGuard {
    type Target = Key;
    fn deref(&self) -> &Key {
        &self.ring.keys[self.idx]
    }
}

impl Drop for KeyGuard {
    fn drop(&mut self) {
        self.ring.keys[self.idx]
            .inflight
            .fetch_sub(1, Ordering::Relaxed);
    }
}

impl Keyring {
    /// Secrets are read from environment variables only (never from a file or a log).
    pub fn from_config(cfg: &Config) -> Result<Self, String> {
        let mut keys = Vec::with_capacity(cfg.upstream.keys.len());
        for kc in &cfg.upstream.keys {
            let secret = std::env::var(&kc.secret_env).map_err(|_| {
                format!(
                    "environment variable '{}' is not set — set it first: $env:{} = \"Your Wave Key\"",
                    kc.secret_env, kc.secret_env
                )
            })?;
            let secret = secret.trim().to_string();
            if secret.is_empty() {
                return Err(format!("environment variable '{}' is empty", kc.secret_env));
            }
            keys.push(Key {
                id: kc.id.clone(),
                secret,
                max_inflight: kc.max_inflight,
                inflight: AtomicU64::new(0),
                breaker: Breaker::new(&cfg.breaker),
            });
        }
        Ok(Self { keys })
    }

    /// Pick the least-loaded key whose breaker allows a request.
    pub fn pick(self: &Arc<Self>) -> Option<KeyGuard> {
        let mut order: Vec<usize> = (0..self.keys.len())
            .filter(|&i| {
                (self.keys[i].inflight.load(Ordering::Relaxed) as usize) < self.keys[i].max_inflight
            })
            .collect();
        // Least in-flight first.
        order.sort_by_key(|&i| self.keys[i].inflight.load(Ordering::Relaxed));

        for i in order {
            if self.keys[i].breaker.allow() {
                self.keys[i].inflight.fetch_add(1, Ordering::Relaxed);
                return Some(KeyGuard {
                    ring: Arc::clone(self),
                    idx: i,
                });
            }
        }
        None
    }

    pub fn len(&self) -> usize {
        self.keys.len()
    }

    pub fn snapshot(&self) -> Vec<(String, u64, usize, &'static str)> {
        self.keys
            .iter()
            .map(|k| {
                (
                    k.id.clone(),
                    k.inflight.load(Ordering::Relaxed),
                    k.max_inflight,
                    k.breaker.state_name(),
                )
            })
            .collect()
    }
}

// ─────────────────────────── Stats / retry budget ───────────────────────────

#[derive(Default)]
pub struct Stats {
    pub requests: AtomicU64,
    pub errors: AtomicU64,
    pub retries: AtomicU64,
    pub upstream_5xx: AtomicU64,
    pub stream_active: AtomicU64,
    pub rejected: AtomicU64,
}

impl Stats {
    pub fn on_request(&self) {
        self.requests.fetch_add(1, Ordering::Relaxed);
    }

    /// Retry budget: never retry more than the configured share of traffic
    /// (plus a burst of 10), which prevents a retry storm.
    pub fn allow_retry(&self, ratio: f64) -> bool {
        let total = self.requests.load(Ordering::Relaxed) as f64;
        let retries = self.retries.load(Ordering::Relaxed) as f64;
        retries < ratio * total + 10.0
    }

    pub fn render_prometheus(&self, inflight: usize, keys: &[(String, u64, usize, &'static str)]) -> String {
        let mut out = String::with_capacity(2048);
        let counter = |name: &str, value: u64| {
            format!("# TYPE {name} counter\n{name} {value}\n")
        };
        out.push_str(&counter("waveai_proxy_requests_total", self.requests.load(Ordering::Relaxed)));
        out.push_str(&counter("waveai_proxy_errors_total", self.errors.load(Ordering::Relaxed)));
        out.push_str(&counter("waveai_proxy_retries_total", self.retries.load(Ordering::Relaxed)));
        out.push_str(&counter(
            "waveai_proxy_upstream_5xx_total",
            self.upstream_5xx.load(Ordering::Relaxed),
        ));
        out.push_str(&counter("waveai_proxy_rejected_total", self.rejected.load(Ordering::Relaxed)));
        out.push_str("# TYPE waveai_proxy_stream_active gauge\n");
        out.push_str(&format!(
            "waveai_proxy_stream_active {}\n",
            self.stream_active.load(Ordering::Relaxed)
        ));
        out.push_str("# TYPE waveai_proxy_inflight gauge\n");
        out.push_str(&format!("waveai_proxy_inflight {inflight}\n"));
        out.push_str("# TYPE waveai_proxy_key_inflight gauge\n");
        out.push_str("# TYPE waveai_proxy_key_health gauge\n");
        for (id, inflight, max, state) in keys {
            out.push_str(&format!(
                "waveai_proxy_key_inflight{{key=\"{id}\",max=\"{max}\"}} {inflight}\n"
            ));
            let health = match *state {
                "closed" => 1.0,
                "half_open" => 0.5,
                _ => 0.0,
            };
            out.push_str(&format!(
                "waveai_proxy_key_health{{key=\"{id}\",state=\"{state}\"}} {health}\n"
            ));
        }
        out
    }
}
