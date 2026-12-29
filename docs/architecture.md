# Architecture

[Documentation Index](README.md) | [Configuration & Security](configuration.md) | [vLLM Provider](vllm.md) | [Orinfer Provider](orinfer.md)

Estuary runs a public inference data plane and a private management control plane in one process. Both share an in-memory `Scheduler`; SQLite (`node_configs`, `ip_limits`, `control_state`) is the sole durable store for configuration.

```mermaid
flowchart LR
    Client --> Public["Public Listener"]
    Public --> Auth["Optional Auth / RPM"]
    Auth --> Admission["Ingress Count & Byte Budget"]
    Admission --> Bridge["Protocol Normalize & Chat Bridge"]
    Bridge --> Scheduler["Scheduler"]
    Health["Health & Circuit State"] --> Scheduler
    Prefix["Sharded Prefix Directory"] --> Scheduler
    VLLM["Provider Telemetry, Tokenize & KV Events"] --> Scheduler
    Scheduler --> Lease["Node Lease"]
    Lease --> Upstream["Upstream Model Server"]
    Upstream --> Delivery["Bounded Buffer or Cap-1 Stream Pump"]
    Delivery --> Client
    Admin["Management Listener"] --> SQLite["SQLite (WAL)"]
    SQLite --> Reconciler["Control Reconciler"]
    Reconciler --> Scheduler
```

---

## Public Request Pipeline

1. **TCP accept & connection caps**: `BoundedTcpListener` enforces `ESTUARY_MAX_CONNECTIONS` and persisted per-IP connection limits (`ip_limits`), tracking accepted connections until their first request begins so graceful shutdown cannot race socket handoffs.
2. **Response tracking & request ID**: `track_public_response` installs a single `ObservedStream` wrapper for observability, session logging, and graceful-shutdown in-flight tracking; `assign_request_id` sets `x-request-id` (and `request-id` for Anthropic paths).
3. **Optional public auth & RPM**: When `ESTUARY_PUBLIC_API_KEYS` or `ESTUARY_PUBLIC_RPM_LIMIT` is set, requests are verified in constant time and checked against a bounded per-key/IP fixed-window limiter.
4. **Ingress admission**: Before reading the body of any `POST /v1/*`, Estuary acquires one request slot (`queue_max_requests`) and KiB-rounded byte permits (`queue_max_bytes`), reserving `Content-Length` (or `max_request_body_bytes` for chunked uploads). Exhaustion waits and applies transport backpressure instead of spawning unbounded work.
5. **Body read & budget shrink**: The request body is read under idle, total, and size limits, after which `adjust_bytes` immediately returns any over-reserved ingress byte permits.
6. **Compatibility & protocol bridge**: Estuary rejects unsupported stateful/lossy inputs, strips Claude Code billing blocks and no-op context edits, replaces images on `multimodal: false` models, and converts `/v1/messages*` and `/v1/responses` once into upstream `/v1/chat/completions` JSON.
7. **Prefix & exact tokenization**: Extracts canonical routing material and token workload estimates. For vLLM pools with authoritative exact KV directories and an approximate prefix match above `cache_threshold`, queries the shared tokenization LRU cache (`Arc<[u64]>` with zero-clone keys and singleflight coalescing) via `control_client` (separate from the inference HTTP pool), preferring healthy nodes with per-node error cooldowns.
8. **Scheduling & cache-aware bounded queueing**: Ranks eligible nodes via PSKS v2 and atomically acquires a node concurrency permit. When all eligible nodes are busy, the request registers with `WaiterDispatcher`, which selects among a bounded window of oldest eligible waiters on each permit release: warm cache hits can overtake cold waiters up to a strict skip cap so cache locality improves without starving cold requests. Independent model pools share no global head-of-line lock, and registry/health/provider/circuit changes wake waiters.
9. **Fast-path dispatch & early byte release**: For simple model aliasing, splices only the top-level `"model"` bytes directly in raw JSON without re-serializing large prompts; otherwise patches only top-level fields in place (`model`, `return_mm_kwargs`/`stream`/`stream_options` for `count_tokens`, and strict-schema Orinfer hints) and restores them afterwards for retries. Scrubs inbound credentials/hop-by-hop headers, injects node credentials, and forwards with redirects disabled and `TCP_NODELAY`/keepalive enabled. Once headers arrive, `release_bytes` returns the ingress byte reservation.
10. **Delivery & cleanup**: Non-streaming successes reserve exact or incrementally sized response-buffer budgets (`ResponseBufferBudget`); streaming responses flow through a capacity-one `mpsc` pump with pinned timers and zero-allocation observation owning the node lease until EOF, error, client cancel, or upstream/downstream timeout. Successful responses record approximate prefix ownership before releasing the lease.

---

## Scheduling Model (PSKS v2)

Each node's `max_concurrency` is a hard per-process cap. Eligible nodes (matching model, not draining, routable health/provider/circuit state, not excluded by retries, and fresh `vllm`/`orinfer` `waiting < waiting_threshold`) are evaluated from a unified lock-minimal snapshot; **lower scores win**.

When `ESTUARY_ADAPTIVE_PHYSICS=true` (default), Estuary uses the **Physics-Grounded, SLO-Aware KV Scheduler (PSKS v2)**:

- **Unified load & workload**: Combines normalized concurrency (`max(local_active, upstream_running + upstream_waiting)`), pending + incoming uncached prefill tokens, and pending + estimated decode tokens scaled by node `weight`.
- **Online latency & TPOT SLO physics**: Tracks per-node prefill ms/token and TPOT EWMA (using optimistic UCB exploration priors on stale idle nodes), applies an avoidable TPOT SLO hinge against `ESTUARY_TARGET_TPOT_MS`, adds a TPOT spread penalty, and detects fleet-median stragglers to divert traffic rapidly from degraded/overloaded nodes without perturbing healthy homogeneous fleets.
- **KV-memory barrier & eviction protection**: Applies a smooth preemption barrier and convex active-KV pressure term (`ESTUARY_KV_PRESSURE_WEIGHT`), a surge-compensated pre-watermark waiting ramp, and high-water eviction risk (`ESTUARY_EVICTION_WEIGHT`) for large uncached prefills.
- **Cache affinity, straggler suppression & hot-prefix expansion**:
  - Authoritative exact vLLM token matches (including `0`) override approximate character history and receive full credit even below `cache_threshold`.
  - Approximate matches above `cache_threshold` receive up to `50%` credit, halving every `prefix.approximate_half_life_ms`, and decay continuously under load imbalance (`balance_abs_threshold`, `balance_rel_threshold`).
  - Unhealthy, degraded, high-error, 429-overloaded, or straggling nodes have cache affinity suppressed so stale warm prefixes cannot trap traffic on failing workers.
  - Hot prefixes exceeding single-node capacity expand smoothly across a bounded HRW replica set, while short-TTL in-flight cold-start shadow tracking avoids redundant parallel prefills of the same new prefix.
- **Workload accounting & tie-breaking**: Each lease tracks assigned prefill and estimated output work; the first observed generation event clears pending prefill while keeping concurrency and decode reservations until completion. Ties within equal-score candidate subsets rotate round-robin via an atomic tie-breaker.

Setting `ESTUARY_ADAPTIVE_PHYSICS=false` selects the legacy linear weighted formula (`load_weight`, `prefill_weight`, `decode_weight`, `latency_weight`, `error_weight`).

---

## Prefix & Exact KV Directories

- **Approximate `PrefixDirectory`**: Sharded in-memory compressed radix trees keyed by `(endpoint, public_model)` indexing canonical prompt-affecting fields (system/instructions, messages, tools, tool choice, response format, parallel tool calls, reasoning settings). Bounded globally by `max_trees` and `max_directory_chars`, per request by `max_request_chars`, and per node by `max_tree_chars_per_node` with recency eviction. Streaming requests record ownership after observed generation (with EOF fallback).
- **Exact `ExactCacheDirectory`**: Sharded per-node token-block directory maintained from vLLM ZMQ KV events; see [vLLM Provider](vllm.md#exact-kv-block-routing).

---

## Health, Circuit Breakers & Bounded Retries

- **Health monitor**: Runs jittered active HTTP probes against `health_path` (using `control_client` and node credentials). States are `starting`, `healthy`, `degraded`, and `unhealthy`. The first successful startup probe transitions `starting -> healthy`; failures degrade and then mark `unhealthy` after `unhealthy_threshold` active or `passive_failure_threshold` passive inference failures; recovery requires `healthy_threshold` consecutive probe successes. Upstream `429` signals overload rather than a health failure.
- **Circuit breaker**: Independent of health. Consecutive transport, 5xx, or body failures open the circuit for `circuit_open_ms`; afterwards up to `circuit_half_open_max_requests` real inference requests probe half-open state until `circuit_half_open_success_threshold` consecutive successes close it (any half-open failure reopens it).
- **Retries**: Bounded to `1`–`3` total attempts (`ESTUARY_RETRY_MAX_ATTEMPTS`), always choosing a different untried eligible node. Eligible before downstream commit on connect errors, configured `ESTUARY_RETRY_STATUSES`, or non-streaming body read/validation failures. Streaming responses never retry once upstream headers are accepted.

---

## Persistence, Live Updates & Control-Plane Reconciliation

SQLite runs in WAL mode with transactional migrations (`node_configs`, `ip_limits`, `control_state`). Triggers bump `control_state.revision` on every insert, update, or delete:

- **Live node replacement**: Updating a node creates a new configuration snapshot sharing the node's live resizable capacity semaphore, active count, and workload counters across generations. In-flight requests finish on their original immutable snapshot while new requests route to the updated snapshot. Health, request stats, and circuit state are preserved when the upstream engine configuration is unchanged; prefix/KV ownership is invalidated and vLLM monitors restart cleanly for the new generation.
- **Multi-process reconciliation**: Local processes sharing one SQLite database poll `control_state.revision` every `ESTUARY_CONTROL_SYNC_INTERVAL_MS` and reconcile added/updated/deleted nodes and `ip_limits` into their local runtime state. Every local change or reconciliation also broadcasts on `/admin/api/events` (SSE).

---

## Design Boundaries

- **Process-local runtime state**: Concurrency leases, queues, health, circuits, observability histories, RPM buckets, and prefix/KV directories are not replicated across separate hosts or containers.
- **Stateless Responses**: Background execution, `previous_response_id`, `conversation`, and `/v1/responses/{id}` are rejected because Estuary does not persist response-to-node state.
- **At-least-once retries**: Enabling retries can repeat upstream token generation or billing.
- **Separate data & control HTTP clients**: Inference traffic uses an unbounded-idle pool (`client`); health probes, vLLM scraping, and tokenization use a dedicated pool (`control_client`) so inference bursts cannot starve control operations.
