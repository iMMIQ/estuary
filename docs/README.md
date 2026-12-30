# Estuary Documentation

[README](../README.md) ([简体中文](../README.zh-CN.md) | [日本語](../README.ja.md))

Each topic lives in one guide, grouped by task:

## Operate & Deploy

| Document | Covers |
| --- | --- |
| [Deployment](deployment.md) | Static Linux binaries, Docker builds, Docker Compose setup, volumes, shutdown, and rolling updates. |
| [Configuration & Security](configuration.md) | CLI flags and environment variables, SQLite node schema, live node updates, auth, rate limits, and credential encryption. |
| [Observability & Metrics](observability.md) | Dashboard sampling/histograms, `/admin/api/observability`, and OpenMetrics `/metrics`. |
| [Session Logging](session-logging.md) | Independent SQLite conversation logging, deduplication, redaction, retention, and query limits. |

## Integrate Clients & Engines

| Document | Covers |
| --- | --- |
| [API & Clients](api.md) | Public inference routes, shared Chat Completions protocol bridge, compatibility boundaries, Claude Code / Codex / OpenCode setup, and the Admin API. |
| [vLLM Provider](vllm.md) | vLLM 0.25+ version check, Prometheus telemetry, shared tokenization cache, ZMQ KV events, exact routing, and per-request engine timings. |
| [Orinfer Provider](orinfer.md) | Orinfer single-model `/health` readiness & restart detection, `orinfer_*` telemetry, strict-schema compatibility, and per-request engine timings. |

## Understand & Contribute

| Document | Covers |
| --- | --- |
| [Architecture](architecture.md) | Request pipeline, backpressure, scheduling, prefix/KV directories, live node replacement, and design boundaries. |
| [Contributing](../CONTRIBUTING.md) | Local toolchains, build & CI commands, Rust/TypeScript config contract generation, local coding-agent E2E suites, and benchmarks. |

## Runtime Reference

- Process flags and defaults (except `ESTUARY_CONFIG_ENCRYPTION_KEY`, which is environment-only): run `estuary --help`.
- Persisted node configurations and IP connection limits: stored in SQLite and managed via `/admin/` or `/admin/api/*`.
