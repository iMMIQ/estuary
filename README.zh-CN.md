[English](README.md) | 简体中文 | [日本語](README.ja.md)

# Estuary

[![CI](https://github.com/iMMIQ/estuary/actions/workflows/ci.yml/badge.svg)](https://github.com/iMMIQ/estuary/actions/workflows/ci.yml)
[![Release](https://github.com/iMMIQ/estuary/actions/workflows/release.yml/badge.svg)](https://github.com/iMMIQ/estuary/actions/workflows/release.yml)

Estuary 是一个用 Rust 编写的自托管 LLM 推理网关，面向 vLLM、Orinfer、llama.cpp、Ollama 等 OpenAI 兼容服务。它在单个端口上同时接入 OpenAI 和 Anthropic 客户端，按并发负载、延迟、KV 显存占用和提示词前缀命中把请求路由到合适的后端节点，并内置中英文管理控制台，单二进制即可运行。

## 主要功能

- **协议统一**：提供 OpenAI Chat Completions、Responses、Completions、Embeddings、Models 和 Anthropic Messages（含 `count_tokens`），所有生成接口统一转换到上游 `/v1/chat/completions`。
- **负载与前缀感知调度**：综合每节点并发上限、待处理 prefill/decode token 数、近期 TTFT/TPOT 延迟、KV 显存压力与前缀亲和度进行路由；对任意后端支持近似基数树前缀匹配，对 vLLM 0.25+ 支持基于 KV 事件的精确块路由。
- **原生引擎遥测**：除通用 `openai` 兼容后端外，直接对接 `vllm`（0.25+ 及可选 ZMQ KV 事件）与 `orinfer` 的指标接口，获取上游排队深度、KV 占用和吞吐数据。
- **热更新控制面**：节点配置存储在 SQLite 中，支持不中断在途请求的在线修改与排空，带版本冲突检查、主动健康探测、熔断器与可选重试。
- **安全与限流**：可选公开端静态 API Key 鉴权、按 Key/IP 的 RPM 限流、持久化单 IP TCP 连接数限制、管理端 Token 认证，以及基于 BLAKE3 的落盘上游凭证加密。
- **监控与可选会话日志**：内置实时监控界面、OpenMetrics `/metrics` 导出，以及基于独立 SQLite 数据库的去重会话日志。
- **轻量部署**：连接数、排队、响应缓冲与流式转发均有明确上限，支持停机优雅排空；提供静态 Linux 二进制和 Alpine Docker 镜像。

## 快速开始

### Docker 部署

构建镜像（脚本会自动选择最快的官方或国内镜像源）并用 Docker Compose 启动：

```bash
export ESTUARY_ADMIN_TOKEN="$(openssl rand -hex 32)"
./deploy/docker-build.sh
docker compose up -d
```

- 公开推理 API：`http://127.0.0.1:8080`
- 管理控制台：`http://127.0.0.1:9090/admin/`（HTTP Basic 认证：用户名任意，密码为 `ESTUARY_ADMIN_TOKEN`）

预构建静态 Linux 二进制、构建版本号、数据卷和滚动升级见 [Deployment](docs/deployment.md)。

### 从源码运行

按 [rust-toolchain.toml](rust-toolchain.toml) 安装 Rust 与 LLD 链接器（`ld.lld`），并按 [.node-version](.node-version) 准备 Node.js 与 Bun。先构建一次内置前端资源，再启动网关：

```bash
(cd web && bun install --frozen-lockfile && bun run build)
mkdir -p data
cargo run --release -- \
  --database ./data/estuary.db \
  --listen 0.0.0.0:8080 \
  --admin-listen 127.0.0.1:9090
```

## 添加节点并验证

打开 `http://127.0.0.1:9090/admin/` 添加后端节点，填写：

- 唯一节点 ID；
- OpenAI 兼容的绝对 `base_url`（通常以 `/v1` 结尾）；
- 至少一条公开模型到上游模型的映射（填 `*` 表示透传原模型名）；
- 正整数 `max_concurrency` 并发上限与提供方类型（`openai`、`vllm` 或 `orinfer`）。

空数据库可以正常启动，但在至少有一个可路由节点之前，`/health/ready` 会返回 `503`。

保存节点后，检查模型列表并发送一条测试请求：

```bash
curl -sS http://127.0.0.1:8080/v1/models

curl -sS http://127.0.0.1:8080/v1/chat/completions \
  -H 'content-type: application/json' \
  -d '{
    "model": "gateway-chat",
    "messages": [{"role": "user", "content": "Hello"}]
  }'
```

Claude Code、Codex、OpenCode 的接入方式与协议说明见 [API & Clients](docs/api.md)。

## 文档导航

主技术文档统一使用英文维护：

| 文档 | 内容 |
| --- | --- |
| [Documentation Index](docs/README.md) | 按使用场景整理的文档索引。 |
| [Deployment](docs/deployment.md) | 静态 Linux 二进制、Docker 构建、Compose 运行、停机排空与滚动更新。 |
| [Configuration & Security](docs/configuration.md) | 进程参数与环境变量、节点配置模型、在线热更新、鉴权、限流与凭证加密。 |
| [API & Clients](docs/api.md) | 公开推理路由、协议转换边界、Claude Code / Codex / OpenCode 接入及管理端 API。 |
| [vLLM Provider](docs/vllm.md) | vLLM 0.25+ 版本检查、指标遥测、共享分词缓存、ZMQ KV 事件与精确路由。 |
| [Orinfer Provider](docs/orinfer.md) | Orinfer 就绪与重启检测、`orinfer_*` 指标遥测、严格 Schema 兼容与引擎耗时。 |
| [Observability & Metrics](docs/observability.md) | 仪表盘采样与直方图口径、`/admin/api/observability` 与 `/metrics` 指标说明。 |
| [Session Logging](docs/session-logging.md) | 独立 SQLite 请求/会话日志、去重存储、脱敏边界、保留清理与查询限制。 |
| [Architecture](docs/architecture.md) | 请求流水线、调度逻辑、前缀/KV 目录、在线更新与设计边界。 |
| [Contributing](CONTRIBUTING.md) | 本地开发、CI 检查、共享配置契约生成、本地 E2E 测试与压测工具。 |

## 开源协议

[Apache License 2.0](LICENSE)
