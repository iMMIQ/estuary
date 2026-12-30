# Architecture

[Documentation Index](README.md) | [Configuration & Security](configuration.md) | [vLLM Provider](vllm.md) | [Orinfer Provider](orinfer.md)

Estuary runs a public inference data plane and a private management control plane in one process. Both share an in-memory `Scheduler`; SQLite (`node_configs`, `ip_limits`, `control_state`) is the only durable configuration store.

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

## Public Request Pipeline

1. **TCP accept & connection caps**: `BoundedTcpListener` enforces `ESTUARY_MAX_CONNECTIONS` and persisted per-IP limits (`ip_limits`), tracking accepted sockets until their first request starts so shutdown does not race socket handoffs.
2. **Response tracking & request ID**: `track_public_response` wraps responses in a single `ObservedStream` for observability, session logging, and shutdown tracking; `assign_request_id` sets `x-request-id` (and `request-id` for Anthropic paths).
3. **Optional public auth & RPM**: When `ESTUARY_PUBLIC_API_KEYS` or `ESTUARY_PUBLIC_RPM_LIMIT` is set, requests are verified in constant time and checked against a per-key/IP fixed-window limiter.
4. **Ingress admission**: Before reading any `POST /v1/*` body, Estuary reserves a request slot (`queue_max_requests`) and KiB-rounded byte permits (`queue_max_bytes`), using `Content-Length` (or `max_request_body_bytes` for chunked uploads). When full, requests wait and apply transport backpressure instead of spawning unbounded work.
5. **Body read & budget shrink**: The request body is read under idle, total, and size limits, after which `adjust_bytes` returns any over-reserved byte permits.
6. **Compatibility & protocol bridge**: Estuary rejects unsupported stateful/lossy inputs, strips Claude Code billing blocks and no-op context edits, replaces images on `multimodal: false` models, and converts `/v1/messages*` and `/v1/responses` once into upstream `/v1/chat/completions` JSON.
7. **Prefix & exact tokenization**: Extracts routing material and token estimates. For vLLM pools with synced exact KV directories and an approximate prefix match above `cache_threshold`, queries the shared tokenization LRU cache (`Arc<[u64]>` with singleflight coalescing) via `control_client` (separate from the inference HTTP pool), preferring healthy nodes with per-node error cooldowns.
8. **Scheduling & cache-aware queueing**: Ranks eligible nodes and atomically acquires a node concurrency permit. When all eligible nodes are busy, the request registers with `WaiterDispatcher`, which inspects a small window of the oldest eligible waiters on each permit release: warm cache hits can overtake cold waiters up to a fixed skip limit so cache locality improves without starving cold requests. Independent model pools share no global head-of-line lock, and registry/health/provider/circuit changes wake waiters.
9. **Dispatch & early byte release**: For simple model aliasing, splices only the top-level `"model"` bytes directly in raw JSON without re-serializing large prompts; otherwise patches only top-level fields in place (`model`, `return_mm_kwargs`/`stream`/`stream_options` for `count_tokens`, and Orinfer strict-schema cleanup) and restores them for retries. Strips inbound credentials/hop-by-hop headers, injects node credentials, and forwards with redirects disabled and `TCP_NODELAY`/keepalive enabled. Once headers arrive, `release_bytes` returns the ingress byte reservation.
10. **Delivery & cleanup**: Non-streaming successes reserve exact or incrementally sized response-buffer budgets (`ResponseBufferBudget`); streaming responses pass through a capacity-1 `mpsc` pump with pinned timers holding the node lease until EOF, error, client cancel, or timeout. Successful responses record approximate prefix ownership before releasing the lease.

## Scheduling

Each node's `max_concurrency` is a hard per-process cap. Eligible nodes (matching model, not draining, routable health/provider/circuit state, not excluded by retries, and fresh `vllm`/`orinfer` `waiting < waiting_threshold`) are scored from a unified node snapshot; **lower scores win**.

When `ESTUARY_ADAPTIVE_SCORING=true` (default), Estuary combines six signals:

- **Load & token workload**: Normalized concurrency (`max(local_active, upstream_running + upstream_waiting)`), pending + incoming uncached prefill tokens, and pending + estimated decode tokens scaled by node `weight`.
- **Latency & slow-node detection**: Tracks per-node prefill ms/token, TTFT, and TPOT EWMA (letting idle slow nodes decay back toward the fleet median after a grace period so recovered nodes are re-probed), penalizes TPOT above `ESTUARY_TARGET_TPOT_MS`, adds a TPOT spread term, and diverts traffic away from slow nodes without disturbing healthy homogeneous pools.
- **KV pressure & waiting ramp**: Penalizes high projected KV-cache usage (`ESTUARY_KV_PRESSURE_WEIGHT`), engine preemptions, growing upstream wait queues, and cold-request eviction risk (`ESTUARY_EVICTION_WEIGHT`) on heavily utilized, high-hit-rate nodes.
- **Cache affinity & hot-prefix expansion**:
  - Synced exact vLLM token matches (including `0`) override approximate character history and receive full credit even below `cache_threshold`.
  - Approximate matches above `cache_threshold` receive up to `50%` credit, halving every `prefix.approximate_half_life_ms`, and decay continuously under load imbalance (`balance_abs_threshold`, `balance_rel_threshold`).
  - Degraded, erroring, 429-overloaded, or slow nodes have cache affinity suppressed so stale warm prefixes do not pull traffic into impaired nodes.
  - High-rate hot prefixes exceeding single-node capacity expand onto a rendezvous-hashed subset of replicas, while short-TTL in-flight shadow tracking avoids duplicate parallel prefills of the same cold prefix.
- **Workload accounting & tie-breaking**: Each lease tracks assigned prefill and estimated output work; the first observed generation event clears pending prefill while keeping concurrency and decode reservations until completion. Equal-score ties rotate round-robin via an atomic counter.

Setting `ESTUARY_ADAPTIVE_SCORING=false` uses the simpler linear weighted sum (`load_weight`, `prefill_weight`, `decode_weight`, `latency_weight`, `error_weight`).

## Prefix & Exact KV Directories

- **Approximate `PrefixDirectory`**: Sharded in-memory compressed radix trees keyed by `(endpoint, public_model)` indexing canonical prompt-affecting fields (system/instructions, messages, tools, tool choice, response format, parallel tool calls, reasoning settings). Capped globally by `max_trees` and `max_directory_chars`, per request by `max_request_chars`, and per node by `max_tree_chars_per_node` with recency eviction. Streaming requests record ownership after observed generation (with EOF fallback).
- **Exact `ExactCacheDirectory`**: Sharded per-node token-block directory maintained from vLLM ZMQ KV events; see [vLLM Provider](vllm.md#exact-kv-block-routing).

## Health, Circuit Breakers & Retries

- **Health monitor**: Runs jittered active HTTP probes against `health_path` (using `control_client` and node credentials). States are `starting`, `healthy`, `degraded`, and `unhealthy`. The first successful startup probe moves `starting -> healthy`; failures degrade and then mark `unhealthy` after `unhealthy_threshold` active or `passive_failure_threshold` passive inference failures; recovery requires `healthy_threshold` consecutive probe successes. Upstream `429` signals overload rather than a health failure.
- **Circuit breaker**: Independent of health. Consecutive transport, 5xx, or body failures open the circuit for `circuit_open_ms`; afterwards up to `circuit_half_open_max_requests` real requests probe half-open state until `circuit_half_open_success_threshold` consecutive successes close it (any half-open failure reopens it).
- **Retries**: Capped at `1`–`3` total attempts (`ESTUARY_RETRY_MAX_ATTEMPTS`), always picking an untried eligible node. Allowed before downstream commit on connect errors, configured `ESTUARY_RETRY_STATUSES`, or non-streaming body failures. Streaming responses never retry once upstream headers are accepted.

## Persistence & Live Updates

SQLite runs in WAL mode with transactional migrations (`node_configs`, `ip_limits`, `control_state`). Triggers increment `control_state.revision` on every write:

- **Live node replacement**: Updating a node creates a new configuration snapshot sharing the node's live resizable concurrency semaphore, active count, and workload counters across generations. In-flight requests finish on their original immutable snapshot while new requests route to the updated snapshot. Health, request stats, and circuit state carry over when upstream engine settings are unchanged; prefix/KV ownership is cleared and provider monitors restart for the new generation.
- **Multi-process reconciliation**: Local processes sharing one SQLite database poll `control_state.revision` every `ESTUARY_CONTROL_SYNC_INTERVAL_MS` and reconcile added/updated/deleted nodes and `ip_limits` into local state. Every local change or reconciliation also broadcasts on `/admin/api/events` (SSE).

## Design Boundaries

- **Process-local runtime state**: Concurrency leases, queues, health, circuits, observability histories, RPM buckets, and prefix/KV directories are not replicated across separate hosts or containers.
- **Stateless Responses**: Background execution, `previous_response_id`, `conversation`, and `/v1/responses/{id}` are rejected because Estuary does not persist response-to-node state.
- **At-least-once retries**: Enabling retries can repeat upstream token generation or billing.
- **Separate data & control HTTP clients**: Inference traffic uses an unbounded-idle pool (`client`); health probes, telemetry scraping, and tokenization use a dedicated pool (`control_client`) so inference bursts cannot starve control operations.
