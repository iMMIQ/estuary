[English](README.md) | [简体中文](README.zh-CN.md) | 日本語

# Estuary

[![CI](https://github.com/iMMIQ/estuary/actions/workflows/ci.yml/badge.svg)](https://github.com/iMMIQ/estuary/actions/workflows/ci.yml)
[![Release](https://github.com/iMMIQ/estuary/actions/workflows/release.yml/badge.svg)](https://github.com/iMMIQ/estuary/actions/workflows/release.yml)

Estuary は vLLM、Orinfer、llama.cpp、Ollama などの OpenAI 互換モデルサーバー向けセルフホスト型 Rust ゲートウェイです。単一ポートで OpenAI と Anthropic のクライアント API を提供し、同時実行数・レイテンシ・KV キャッシュ使用率・プロンプトプレフィックスの局所性をもとにバックエンドへ振り分けます。英語・中国語対応の管理 UI を内蔵した単一バイナリとして動作します。

## 主な機能

- **OpenAI / Anthropic プロトコル統一**: Chat Completions、Responses、Completions、Embeddings、Models、Anthropic Messages（`count_tokens` を含む）を提供し、生成系リクエストを上流の `/v1/chat/completions` に変換して転送します。
- **負荷・プレフィックス考慮ルーティング**: 同時実行上限、処理待ちトークン量、直近の TTFT/TPOT レイテンシ、KV 圧迫度、プレフィックスキャッシュ親和性でノードを選択します。汎用バックエンド向けの近似 Radix Tree に加え、vLLM 0.25+ では KV イベントを使った厳密なブロックルーティングに対応します。
- **推論エンジン連携**: 汎用 `openai` 互換バックエンドに加え、`vllm`（0.25+・任意で ZMQ KV イベント）と `orinfer` のメトリクスを直接取得します。
- **SQLite ベースの管理機能**: 実行中リクエストを中断せずにノード設定を追加・更新・ドレインでき、リビジョン競合検出・ヘルスチェック・サーキットブレーカー・リトライを備えています。
- **認証と保護機能**: 公開 API キー認証（任意）、キー/IP ごとの RPM 制限、IP 別 TCP 接続数上限、管理トークン認証、BLAKE3 による保存時上流資格情報の暗号化に対応します。
- **メトリクスとセッションログ**: リアルタイム監視画面、OpenMetrics `/metrics`、別 SQLite ファイルへの重複排除セッションログ記録（任意）を備えています。
- **単一バイナリ配布**: 接続数・キュー・レスポンスバッファ・ストリーミングに上限を設け、終了時は安全にドレインします。静的 Linux バイナリと Alpine Docker イメージを提供します。

## クイックスタート

### Docker での起動

イメージをビルド（最速のレジストリミラーを自動選択）し、Docker Compose で起動します。

```bash
export ESTUARY_ADMIN_TOKEN="$(openssl rand -hex 32)"
./deploy/docker-build.sh
docker compose up -d
```

- 推論 API: `http://127.0.0.1:8080`
- 管理 UI: `http://127.0.0.1:9090/admin/`（HTTP Basic 認証：ユーザー名は任意、パスワードに `ESTUARY_ADMIN_TOKEN` を入力）

静的 Linux バイナリ、ビルドバージョン、データボリューム、ローリングアップデートは [Deployment](docs/deployment.md) を参照してください。

### ソースからのビルド

[rust-toolchain.toml](rust-toolchain.toml) の Rust ツールチェーンと LLD（`ld.lld`）、および [.node-version](.node-version) の Node.js と Bun を用意し、Web UI をビルドしてから起動します。

```bash
(cd web && bun install --frozen-lockfile && bun run build)
mkdir -p data
cargo run --release -- \
  --database ./data/estuary.db \
  --listen 0.0.0.0:8080 \
  --admin-listen 127.0.0.1:9090
```

## ノード追加と動作確認

`http://127.0.0.1:9090/admin/` を開き、以下を入力してバックエンドノードを追加します。

- 一意なノード ID
- OpenAI 互換の絶対 `base_url`（通常は `/v1` で終わる URL）
- 1 つ以上の公開モデルから上流モデルへのマッピング（`*` はリクエストされたモデル名をそのまま転送）
- 正の整数 `max_concurrency` とプロバイダー種別（`openai`、`vllm`、または `orinfer`）

空のデータベースでも起動でき、ルーティング可能なノードが 1 つ以上になるまで `/health/ready` は `503` を返します。

保存後、モデル一覧と Chat Completion の応答を確認します。

```bash
curl -sS http://127.0.0.1:8080/v1/models

curl -sS http://127.0.0.1:8080/v1/chat/completions \
  -H 'content-type: application/json' \
  -d '{
    "model": "gateway-chat",
    "messages": [{"role": "user", "content": "Hello"}]
  }'
```

Claude Code、Codex、OpenCode の設定とプロトコル仕様の詳細は [API & Clients](docs/api.md) を参照してください。

## ドキュメント

技術ドキュメント本文は英語で管理されています。

| ドキュメント | 内容 |
| --- | --- |
| [Documentation Index](docs/README.md) | 目的別のドキュメント一覧。 |
| [Deployment](docs/deployment.md) | 静的 Linux バイナリ、Docker ビルド、Compose 運用、終了処理とローリングアップデート。 |
| [Configuration & Security](docs/configuration.md) | CLI オプション・環境変数、ノードスキーマ、ライブ更新、認証・レート制限・暗号化。 |
| [API & Clients](docs/api.md) | 公開 API、プロトコル変換の境界、Claude Code / Codex / OpenCode 設定、管理 API。 |
| [vLLM Provider](docs/vllm.md) | vLLM 0.25+ バージョン確認、メトリクス、共有トークナイズキャッシュ、ZMQ KV イベントと厳密ルーティング。 |
| [Orinfer Provider](docs/orinfer.md) | Orinfer の起動/再起動検知、`orinfer_*` メトリクス、厳密スキーマ対応、エンジン計測値。 |
| [Observability & Metrics](docs/observability.md) | ダッシュボードの集計仕様、`/admin/api/observability`、OpenMetrics `/metrics`。 |
| [Session Logging](docs/session-logging.md) | 別 SQLite へのリクエスト/セッション記録、重複排除、マスク処理、保持期間とクエリ上限。 |
| [Architecture](docs/architecture.md) | リクエスト処理、スケジューリング、プレフィックス/KV ディレクトリ、設計上の前提。 |
| [Contributing](CONTRIBUTING.md) | 開発環境、CI チェック、設定コントラクト生成、E2E テストとベンチマーク。 |

## ライセンス

[Apache License 2.0](LICENSE)
