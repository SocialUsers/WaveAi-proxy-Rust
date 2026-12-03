# waveai-proxy

A low-latency, high-stability proxy for `api.usewave.ai`, written in Rust (Tokio + Axum).

Serves two API surfaces at once:

| Client | Endpoint |
|---|---|
| OpenAI SDK / anything that speaks the OpenAI format | `POST /v1/chat/completions` |
| Claude Code / Anthropic SDK | `POST /v1/messages` |
| List models (29 of them) | `GET /v1/models` |
| Health & metrics | `GET /healthz`, `/readyz`, `/metrics` |

---

## Quick start (Windows)

```powershell
cd C:\Users\zone0\waveai-proxy
.\run.ps1
```

To set the key permanently instead of relying on a file:

```powershell
setx WAVE_KEY_1 "wave-xxxxxxxxxxxx"
# open a new terminal, then run .\run.ps1
```

---

## Connecting clients

### OpenAI SDK (Python)

```python
from openai import OpenAI
client = OpenAI(base_url="http://127.0.0.1:8787/v1", api_key="anything")  # dummy key is fine
r = client.chat.completions.create(
    model="deepseek/deepseek-v4.1-flash-1017",
    messages=[{"role": "user", "content": "hi"}],
)
print(r.choices[0].message.content)
```

### OpenAI SDK (Node.js)

```js
import OpenAI from "openai";
const client = new OpenAI({ baseURL: "http://127.0.0.1:8787/v1", apiKey: "anything" });
```

### Claude Code

```powershell
$env:ANTHROPIC_BASE_URL = "http://127.0.0.1:8787"
$env:ANTHROPIC_API_KEY  = "anything"     # the proxy injects the real key
claude
```

> Whatever key the client sends is **discarded** and replaced with the real upstream
> key. So the real key never reaches a client, and any dummy value works.

### curl

```powershell
curl.exe -X POST http://127.0.0.1:8787/v1/chat/completions `
  -H "Content-Type: application/json" `
  -d '{\"model\":\"zhipu/glm-5.3-flash\",\"messages\":[{\"role\":\"user\",\"content\":\"hi\"}],\"stream\":true}'
```

---

## Tunables (`config/default.toml`)

| Setting | Value | Meaning |
|---|---|---|
| `server.bind` | `127.0.0.1:8787` | Bind to localhost only (personal use) |
| `server.max_body_bytes` | `4194304` | Largest accepted body (blocks giant payloads) |
| `upstream.connect_timeout_ms` | `3000` | TCP/TLS connect budget |
| `upstream.ttfb_timeout_ms` | `180000` | Wait for the first byte (reasoning models are slow) |
| `upstream.idle_stream_timeout_ms` | `90000` | Silence mid-stream longer than this = dead |
| `upstream.total_timeout_ms` | `600000` | Overall cap for non-stream requests |
| `limits.global_max_inflight` | `128` | Max concurrent requests |
| `retry.max_attempts` | `3` | Attempts (only before the first byte is sent) |
| `retry.budget_ratio` | `0.10` | Retries capped at 10% of traffic (no retry storms) |
| `breaker.*` | | Open the circuit when errors exceed 50% over 30 s |
| `stream.heartbeat_ms` | `15000` | Emit `: proxy-heartbeat` so the connection is not cut |
| `models.default_anthropic` | `anthropic/claude-haiku-5.5` | Fallback model when Claude Code sends an unknown name |

### Multiple keys (optional)

```toml
[[upstream.keys]]
id = "k1"
secret_env = "WAVE_KEY_1"
max_inflight = 32

[[upstream.keys]]
id = "k2"
secret_env = "WAVE_KEY_2"
max_inflight = 32
```

The least-loaded key is preferred; if one key starts failing, its breaker benches it
and traffic shifts to the others.

---

## Behaviour when the upstream misbehaves

| Situation | What the proxy does | What the client sees |
|---|---|---|
| Transient upstream 5xx/429 | Retry with full-jitter backoff, respecting `retry-after` | The normal answer, if a retry succeeds |
| A real upstream error | Forward the upstream status and message verbatim | `404`, `400`, `429` with the real reason |
| Upstream down repeatedly | Breaker opens, answers immediately without waiting | `503` + `Retry-After: 2` in ~2 ms |
| Long `retry-after` (quota exhausted) | Does **not** sleep; forwards the response at once | `429` + `Retry-After` immediately |
| Over capacity | Waits up to 250 ms in the queue, then sheds | `503` + `Retry-After: 2` |
| Client disconnects mid-stream | Cancels the upstream request immediately | — (saves quota) |

---

## Metrics

```powershell
curl.exe http://127.0.0.1:8787/metrics
```

Worth watching: `waveai_proxy_requests_total`, `errors_total`, `retries_total`,
`stream_active`, `inflight`, `key_health{state="closed|open|half_open"}`.

---

## Troubleshooting

| Symptom | Cause / fix |
|---|---|
| `environment variable 'WAVE_KEY_1' is not set` | No key configured → run `.\run.ps1` or `setx WAVE_KEY_1 "..."` |
| `429 ... has used its shared token budget` | **That model's quota on the shared key is exhausted.** Not a bug — switch model or wait for a reset |
| `503 upstream_circuit_open` | The breaker is open because the upstream just failed; it is backing off — wait ~15 s |
| `401` from upstream | The key was banned or expired → replace the key |
| First response takes 2–3 s | Normal for this upstream (reasoning before answering); judge by `total_time`, not by the proxy |
| `run.ps1` fails with `The string is missing the terminator` | `run.ps1` must stay **pure ASCII**. Windows PowerShell 5.1 reads BOM-less files as ANSI, so characters like `—` (em dash) or box-drawing lines corrupt string parsing. If you edit it, keep it ASCII. |
| `An instance is already listening on ...` | It is already running — nothing to do. Stop it with `Stop-Process -Id <pid>` to restart |

---

## Code layout

```
src/
├─ main.rs      bootstrap, router, bounded graceful shutdown
├─ config.rs    parse + validate (fail fast, deny_unknown_fields)
├─ state.rs     AppState, reqwest client (pool/keepalive), model aliases
├─ relay.rs     the core: 4 timeouts, retry + budget, breaker, SSE pass-through
├─ routes.rs    all route handlers
├─ upstream.rs  keyring + circuit breaker + metrics
└─ error.rs     errors → HTTP (OpenAI-compatible)
```

## Verified against the live upstream

| Test | Result |
|---|---|
| Non-stream chat completion | ✅ 200, correct answer |
| Streaming SSE | ✅ 72 events, `: keep-alive` passed through intact, `[DONE]` present |
| Anthropic `/v1/messages` (non-stream + stream) | ✅ both 200 |
| Model alias (`claude-sonnet-4-5-*` → real model) | ✅ |
| Dummy key from the client is replaced | ✅ |
| Error forwarding (nonexistent model) | ✅ 404 with the real upstream message |
| Breaker opens when the upstream is dead | ✅ 1.0 s → 2 ms (~500× faster) |
| `inflight` returns to 0 after a stream ends | ✅ no leaked permits |
