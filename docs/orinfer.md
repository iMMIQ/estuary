# Orinfer Provider

[Documentation Index](README.md) | [Configuration & Security](configuration.md) | [Architecture](architecture.md)

The `orinfer` provider integrates Estuary with single-model [Orinfer](https://github.com/iMMIQ/orinfer) servers via readiness/restart detection, Prometheus telemetry scraping, strict-schema request compatibility, and per-request engine timing observation.

---

## Requirements & Readiness Gate

Estuary targets single-model `orinfer serve <model_dir>` instances exposing `/health` and `/metrics`.

During preflight and periodic monitoring (every 30 monitor ticks), Estuary probes the node's configured `health_path` (typically `/health`) and checks:

- `status == "ready"`;
- `lazy_loading` is not `true` (Orinfer's multi-model manager mode does not expose per-engine scheduling metrics; use single-model `orinfer serve` for `provider.type = "orinfer"`, or configure manager endpoints with `provider.type = "openai"`).

When `/health` reports `version` or `instance_id` (falling back to a hash of `frontend_assets` when `instance_id` is absent), any change increments the node's provider generation, invalidates cached prefix ownership for that node, and resets engine telemetry baselines cleanly across restarts.

---

## Provider Interfaces & Telemetry

Provider paths are resolved against the **upstream origin** (not the `/v1` base path) and must remain on the same origin without query strings or fragments.

| Interface | Estuary use |
| --- | --- |
| `GET /health` (`health_path`) | Active health probing, readiness gate (`status == "ready"`), and restart detection (`version` / `instance_id`). |
| `GET /metrics` (`metrics_path`) | Scraped every `monitor_interval_ms` for load gauges and engine counters. |
| `POST /v1/chat/completions/render` | Used when forwarding Anthropic `/v1/messages/count_tokens`. |

### Telemetry Signals Scraped from `/metrics`

Estuary parses scalar `orinfer_*` samples into the unified provider telemetry model:

- **Routing load gauges**: `orinfer_requests_running` (summed across labels), `orinfer_requests_waiting` (summed), and `orinfer_kv_cache_usage_ratio` (maximum across labels, clamped to `0.0`–`1.0`).
- **Observability counters**:
  - Prefill / decode token throughput prefers step-level `orinfer_prefill_tokens_total` and `orinfer_decode_tokens_total`, falling back to completion-level `orinfer_prompt_tokens_total` and `orinfer_generated_tokens_total` on older Orinfer builds;
  - Prefix cache hit rate derives from `orinfer_cached_prompt_tokens_total` over `orinfer_prompt_tokens_total`;
  - Completed requests and admission deferrals read `orinfer_request_latency_seconds_count` and `orinfer_admission_deferrals_total`.

Scheduling uses `observed_load = max(local_active, upstream_running + upstream_waiting)` and feeds `kv_cache_usage_ratio` into the KV-pressure preemption barrier. When fresh `upstream_waiting >= provider.waiting_threshold`, the node is temporarily removed from admission until telemetry recovers.

---

## Configuration

Select `provider.type = "orinfer"` on the node. Recommended single-model node configuration:

```json
{
  "id": "orinfer-node-1",
  "base_url": "http://10.0.0.12:8088/v1",
  "models": {
    "gateway-chat": "*"
  },
  "max_concurrency": 16,
  "weight": 1.0,
  "health_path": "/health",
  "provider": {
    "type": "orinfer",
    "metrics_path": "/metrics",
    "monitor_interval_ms": 1000,
    "request_timeout_ms": 2000,
    "telemetry_stale_ms": 5000,
    "waiting_threshold": 8
  }
}
```

Validation rules:

- `metrics_path` must stay on the same origin without query strings or fragments.
- `monitor_interval_ms >= 100`
- `telemetry_stale_ms >= monitor_interval_ms`
- `request_timeout_ms >= 1`, `waiting_threshold >= 1`
- `kv_events` is rejected for `orinfer` nodes (ZMQ KV events are specific to `vllm`).

---

## Request Compatibility & Engine Timings

- **Strict-schema request stripping**: Orinfer validates `/v1/chat/completions` payloads with `deny_unknown_fields`. Before dispatching to an `orinfer` node, Estuary temporarily strips router-only or no-op default fields (`cache_salt`, `priority`, `return_mm_kwargs: false/null` on non-render requests, `add_generation_prompt: true/null`, `continue_final_message: false/null`, and `min_p: 0.0/null`), restoring them in place if a retry selects a different provider. Non-default semantic values are preserved unchanged.
- **Token counting (`/v1/messages/count_tokens`)**: Estuary omits `stream_options` when rewriting token-count requests onto `/v1/chat/completions/render`.
- **Per-request engine measurements**: When Orinfer attaches `metrics` (`queue_time_ms`, `time_to_first_token_ms`, `generation_time_ms`, `mean_itl_ms`) on buffered responses or terminal SSE chunks, Estuary records them in [Session Logging](session-logging.md#timings-usage-and-outcomes) and feeds `mean_itl_ms` into per-request TPOT in [Observability](observability.md).
