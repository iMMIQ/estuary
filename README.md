English | [简体中文](README.zh-CN.md) | [日本語](README.ja.md)

# Estuary

[![CI](https://github.com/iMMIQ/estuary/actions/workflows/ci.yml/badge.svg)](https://github.com/iMMIQ/estuary/actions/workflows/ci.yml)
[![Release](https://github.com/iMMIQ/estuary/actions/workflows/release.yml/badge.svg)](https://github.com/iMMIQ/estuary/actions/workflows/release.yml)

Estuary is a self-hosted Rust gateway for OpenAI-compatible model servers (such as vLLM, Orinfer, llama.cpp, or Ollama). It exposes OpenAI and Anthropic client APIs on one port, routes traffic across multiple backend nodes using concurrency, latency, KV-cache usage, and prompt-prefix locality, and ships as a single binary with an embedded management UI.

## What It Does

- **One gateway for OpenAI & Anthropic clients**: Serves Chat Completions, Responses, Completions, Embeddings, Models, and Anthropic Messages (including `count_tokens`), translating generation endpoints onto upstream `/v1/chat/completions`.
- **Load- and prefix-aware routing**: Scores nodes using active concurrency, pending prefill/decode tokens, recent TTFT/TPOT latency, KV pressure, and prefix cache affinity (approximate radix tree for any backend, plus exact KV-block tracking for vLLM 0.25+).
- **Native engine telemetry**: Reads live queue depth, KV usage, and throughput metrics directly from `vllm` (0.25+, optional ZMQ KV events) and `orinfer`, alongside generic `openai` backends.
- **SQLite control plane**: Add, edit, drain, or remove nodes live without interrupting in-flight requests, with revision conflict checks, active health probes, circuit breakers, and optional retries.
- **Access & secret controls**: Optional static public API keys, per-key/IP RPM limits, per-IP TCP connection caps, admin token auth, and optional BLAKE3 encryption at rest for stored upstream credentials.
- **Metrics & optional session logs**: Built-in metrics dashboard, OpenMetrics `/metrics`, and optional deduplicated request/conversation logging in a separate SQLite database.
- **Single binary**: Enforces connection, queue, buffer, and streaming backpressure limits with clean drain on shutdown; available as static Linux binaries or an Alpine Docker image.

## Quick Start

### Docker

Build the image (auto-picking the fastest reachable registry mirror) and start with Docker Compose:

```bash
export ESTUARY_ADMIN_TOKEN="$(openssl rand -hex 32)"
./deploy/docker-build.sh
docker compose up -d
```

- Inference API: `http://127.0.0.1:8080`
- Admin UI: `http://127.0.0.1:9090/admin/` (HTTP Basic Auth: any username, password = `ESTUARY_ADMIN_TOKEN`)

See [Deployment](docs/deployment.md) for prebuilt static Linux binaries, build versions, volumes, and rolling updates.

### From Source

Install the Rust toolchain from [rust-toolchain.toml](rust-toolchain.toml) with LLD (`ld.lld`), plus Node.js ([.node-version](.node-version)) and Bun. Build the web UI once, then run Estuary:

```bash
(cd web && bun install --frozen-lockfile && bun run build)
mkdir -p data
cargo run --release -- \
  --database ./data/estuary.db \
  --listen 0.0.0.0:8080 \
  --admin-listen 127.0.0.1:9090
```

## Add a Node & Verify

Open `http://127.0.0.1:9090/admin/` and add a backend node with:

- a unique node ID;
- an absolute OpenAI-compatible `base_url` (typically ending in `/v1`);
- at least one public-to-upstream model mapping (`*` forwards the requested model name as-is);
- a positive `max_concurrency` limit and provider type (`openai`, `vllm`, or `orinfer`).

Estuary starts cleanly with an empty database and returns `503` on `/health/ready` until at least one node is routable.

Verify the model list and send a test request:

```bash
curl -sS http://127.0.0.1:8080/v1/models

curl -sS http://127.0.0.1:8080/v1/chat/completions \
  -H 'content-type: application/json' \
  -d '{
    "model": "gateway-chat",
    "messages": [{"role": "user", "content": "Hello"}]
  }'
```

For Claude Code, Codex, OpenCode, and protocol details, see [API & Clients](docs/api.md).

## Documentation

| Guide | Covers |
| --- | --- |
| [Documentation Index](docs/README.md) | Map of all guides by task. |
| [Deployment](docs/deployment.md) | Static Linux binaries, Docker builds, Compose setup, shutdown, and rolling updates. |
| [Configuration & Security](docs/configuration.md) | CLI flags/env vars, node schema, live updates, auth, rate limiting, and secret encryption. |
| [API & Clients](docs/api.md) | Public endpoints, protocol translation limits, Claude Code / Codex / OpenCode setup, and Admin API. |
| [vLLM Provider](docs/vllm.md) | vLLM 0.25+ version check, telemetry, shared tokenization cache, ZMQ KV events, and exact routing. |
| [Orinfer Provider](docs/orinfer.md) | Orinfer readiness/restart detection, `orinfer_*` telemetry, strict-schema handling, and engine timings. |
| [Observability & Metrics](docs/observability.md) | Dashboard sampling/histograms, `/admin/api/observability`, and OpenMetrics `/metrics`. |
| [Session Logging](docs/session-logging.md) | Separate SQLite request/session capture, deduplication, redaction, retention, and query limits. |
| [Architecture](docs/architecture.md) | Request pipeline, scheduling, prefix/KV directories, live updates, and design boundaries. |
| [Contributing](CONTRIBUTING.md) | Local dev setup, CI checks, Rust/TS config contract generation, E2E suites, and benchmarks. |

## License

[Apache License 2.0](LICENSE)
