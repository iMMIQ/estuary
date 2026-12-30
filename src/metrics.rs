use std::{
    collections::HashSet,
    sync::{Arc, atomic::AtomicU64},
};

use anyhow::Result;
use parking_lot::RwLock;
use prometheus_client::{
    encoding::{EncodeLabelSet, text::encode},
    metrics::{
        counter::Counter,
        family::Family,
        gauge::Gauge,
        histogram::{Histogram, exponential_buckets},
    },
    registry::Registry,
};

use crate::{
    node::{CircuitState, HealthState, LifecycleState, ProviderState},
    observability::Observability,
    scheduler::Scheduler,
    session_log::LogSink,
};

#[derive(Clone, Debug, Eq, Hash, PartialEq, EncodeLabelSet)]
struct RequestLabels {
    endpoint: String,
    status: String,
}

#[derive(Clone, Debug, Eq, Hash, PartialEq, EncodeLabelSet)]
struct AttemptLabels {
    node: String,
    outcome: String,
}

#[derive(Clone, Debug, Eq, Hash, PartialEq, EncodeLabelSet)]
struct NodeLabels {
    node: String,
}

#[derive(Clone, Debug, Eq, Hash, PartialEq, EncodeLabelSet)]
struct TokenizationLabels {
    outcome: String,
}

#[derive(Clone, Debug, Eq, Hash, PartialEq, EncodeLabelSet)]
struct ScopeLabels {
    scope: String,
    name: String,
}

#[derive(Debug)]
pub struct Metrics {
    registry: Registry,
    requests: Family<RequestLabels, Counter>,
    attempts: Family<AttemptLabels, Counter>,
    retries: Family<AttemptLabels, Counter>,
    tokenizations: Family<TokenizationLabels, Counter>,
    stream_cancellations: Family<NodeLabels, Counter>,
    stream_errors: Family<NodeLabels, Counter>,
    node_active: Family<NodeLabels, Gauge>,
    node_pending_prefill_tokens: Family<NodeLabels, Gauge>,
    node_pending_decode_tokens: Family<NodeLabels, Gauge>,
    node_health: Family<NodeLabels, Gauge>,
    node_accepting_requests: Family<NodeLabels, Gauge>,
    node_circuit_state: Family<NodeLabels, Gauge>,
    node_provider_ready: Family<NodeLabels, Gauge>,
    node_provider_state: Family<NodeLabels, Gauge>,
    node_upstream_running: Family<NodeLabels, Gauge>,
    node_upstream_waiting: Family<NodeLabels, Gauge>,
    node_kv_cache_usage: Family<NodeLabels, Gauge<f64, AtomicU64>>,
    node_prefix_cache_hit_ratio: Family<NodeLabels, Gauge<f64, AtomicU64>>,
    node_preemptions_per_minute: Family<NodeLabels, Gauge<f64, AtomicU64>>,
    node_exact_kv_blocks: Family<NodeLabels, Gauge>,
    node_exact_kv_bytes: Family<NodeLabels, Gauge>,
    node_exact_kv_ready: Family<NodeLabels, Gauge>,
    queue_requests: Gauge,
    queue_bytes: Gauge,
    admission_waiters: Gauge,
    public_connections: Gauge,
    response_buffer_bytes: Gauge,
    response_buffer_waiters: Gauge,
    request_duration: Histogram,
    queue_duration: Histogram,
    tokenization_duration: Histogram,
    prefix_match_chars: Histogram,
    prefix_match_tokens: Histogram,
    first_token_duration: Histogram,
    gateway_ttft_duration: Histogram,
    tpot_duration: Histogram,
    ingress_wait_duration: Histogram,
    input_tokens: Histogram,
    cached_tokens: Histogram,
    output_tokens: Histogram,
    gateway_started: Family<ScopeLabels, Counter>,
    gateway_success: Family<ScopeLabels, Counter>,
    gateway_failed: Family<ScopeLabels, Counter>,
    gateway_cancelled: Family<ScopeLabels, Counter>,
    gateway_unknown: Family<ScopeLabels, Counter>,
    gateway_retries: Family<ScopeLabels, Counter>,
    gateway_input_tokens: Family<ScopeLabels, Counter>,
    gateway_output_tokens: Family<ScopeLabels, Counter>,
    gateway_cached_tokens: Family<ScopeLabels, Counter>,
    session_log_enabled: Gauge,
    session_log_available: Gauge,
    session_log_queued: Gauge,
    session_log_content_bytes: Gauge,
    session_log_dropped: Counter,
    session_log_truncated: Counter,
    session_log_write_errors: Counter,
    session_log_committed: Counter,
    session_log_last_commit_timestamp_ms: Gauge,
    node_labels: RwLock<HashSet<NodeLabels>>,
    attempt_labels: RwLock<HashSet<AttemptLabels>>,
    retry_labels: RwLock<HashSet<AttemptLabels>>,
    scope_labels: RwLock<HashSet<ScopeLabels>>,
}

fn sync_counter(family: &Family<ScopeLabels, Counter>, labels: &ScopeLabels, target: u64) {
    let current = family.get_or_create(labels).get();
    if target > current {
        family.get_or_create(labels).inc_by(target - current);
    } else if target < current {
        family.remove(labels);
        if target > 0 {
            family.get_or_create(labels).inc_by(target);
        }
    }
}

fn sync_standalone_counter(counter: &Counter, target: u64) {
    let current = counter.get();
    if target > current {
        counter.inc_by(target - current);
    }
}

fn to_i64(value: usize) -> i64 {
    value.try_into().unwrap_or(i64::MAX)
}

impl Metrics {
    #[allow(clippy::too_many_lines)]
    pub fn new() -> Arc<Self> {
        let requests = Family::default();
        let attempts = Family::default();
        let retries = Family::default();
        let tokenizations = Family::default();
        let stream_cancellations = Family::default();
        let stream_errors = Family::default();
        let node_active = Family::default();
        let node_pending_prefill_tokens = Family::default();
        let node_pending_decode_tokens = Family::default();
        let node_health = Family::default();
        let node_accepting_requests = Family::default();
        let node_circuit_state = Family::default();
        let node_provider_ready = Family::default();
        let node_provider_state = Family::default();
        let node_upstream_running = Family::default();
        let node_upstream_waiting = Family::default();
        let node_kv_cache_usage = Family::<NodeLabels, Gauge<f64, AtomicU64>>::default();
        let node_prefix_cache_hit_ratio = Family::<NodeLabels, Gauge<f64, AtomicU64>>::default();
        let node_preemptions_per_minute = Family::<NodeLabels, Gauge<f64, AtomicU64>>::default();
        let node_exact_kv_blocks = Family::default();
        let node_exact_kv_bytes = Family::default();
        let node_exact_kv_ready = Family::default();
        let queue_requests = Gauge::default();
        let queue_bytes = Gauge::default();
        let admission_waiters = Gauge::default();
        let public_connections = Gauge::default();
        let response_buffer_bytes = Gauge::default();
        let response_buffer_waiters = Gauge::default();
        let request_duration = Histogram::new(exponential_buckets(0.005, 2.0, 18));
        let queue_duration = Histogram::new(exponential_buckets(0.001, 2.0, 16));
        let tokenization_duration = Histogram::new(exponential_buckets(0.000_5, 2.0, 18));
        let prefix_match_chars = Histogram::new(exponential_buckets(128.0, 2.0, 14));
        let prefix_match_tokens = Histogram::new(exponential_buckets(16.0, 2.0, 16));
        let first_token_duration = Histogram::new(exponential_buckets(0.005, 2.0, 18));
        let gateway_ttft_duration = Histogram::new(exponential_buckets(0.005, 2.0, 18));
        let tpot_duration = Histogram::new(exponential_buckets(0.001, 2.0, 14));
        let ingress_wait_duration = Histogram::new(exponential_buckets(0.001, 2.0, 16));
        let input_tokens = Histogram::new(exponential_buckets(16.0, 2.0, 16));
        let cached_tokens = Histogram::new(exponential_buckets(16.0, 2.0, 16));
        let output_tokens = Histogram::new(exponential_buckets(1.0, 2.0, 18));
        let gateway_started = Family::default();
        let gateway_success = Family::default();
        let gateway_failed = Family::default();
        let gateway_cancelled = Family::default();
        let gateway_unknown = Family::default();
        let gateway_retries = Family::default();
        let gateway_input_tokens = Family::default();
        let gateway_output_tokens = Family::default();
        let gateway_cached_tokens = Family::default();
        let session_log_enabled = Gauge::default();
        let session_log_available = Gauge::default();
        let session_log_queued = Gauge::default();
        let session_log_content_bytes = Gauge::default();
        let session_log_dropped = Counter::default();
        let session_log_truncated = Counter::default();
        let session_log_write_errors = Counter::default();
        let session_log_committed = Counter::default();
        let session_log_last_commit_timestamp_ms = Gauge::default();

        let mut registry = Registry::with_prefix("estuary");
        registry.register(
            "requests",
            "Downstream response headers created by endpoint and HTTP status; streaming bodies may still be in progress.",
            requests.clone(),
        );
        registry.register(
            "upstream_attempts",
            "Upstream attempts by node and outcome.",
            attempts.clone(),
        );
        registry.register(
            "retries",
            "Internal retry attempts by node and reason.",
            retries.clone(),
        );
        registry.register(
            "tokenization_outcomes",
            "Routing tokenization decisions and results by bounded outcome.",
            tokenizations.clone(),
        );
        registry.register(
            "stream_cancellations",
            "Response bodies dropped before upstream EOF, usually client cancellation.",
            stream_cancellations.clone(),
        );
        registry.register(
            "stream_errors",
            "Errors while reading an upstream response body.",
            stream_errors.clone(),
        );
        registry.register(
            "node_active",
            "Current in-flight requests on each node.",
            node_active.clone(),
        );
        registry.register(
            "node_health",
            "Node health state: starting=0, healthy=1, degraded=2, unhealthy=3.",
            node_health.clone(),
        );
        registry.register(
            "node_accepting_requests",
            "Whether a node is serving, healthy, provider-compatible, and accepted by its circuit breaker.",
            node_accepting_requests.clone(),
        );
        registry.register(
            "node_circuit_state",
            "Circuit breaker state: closed=0, open=1, half_open=2.",
            node_circuit_state.clone(),
        );
        registry.register(
            "node_provider_ready",
            "Whether provider-specific compatibility checks permit routing to the node.",
            node_provider_ready.clone(),
        );
        registry.register(
            "node_provider_state",
            "Provider compatibility state: generic=0, checking=1, ready=2, incompatible=3.",
            node_provider_state.clone(),
        );
        registry.register(
            "node_upstream_running",
            "Latest fresh upstream engine (vLLM or Orinfer) running-request gauge by node.",
            node_upstream_running.clone(),
        );
        registry.register(
            "node_upstream_waiting",
            "Latest fresh upstream engine (vLLM or Orinfer) waiting-request gauge by node.",
            node_upstream_waiting.clone(),
        );
        registry.register(
            "node_kv_cache_usage_ratio",
            "Latest fresh upstream engine (vLLM or Orinfer) KV-cache usage ratio by node.",
            node_kv_cache_usage.clone(),
        );
        registry.register(
            "node_prefix_cache_hit_ratio",
            "Latest fresh upstream engine 1-minute prefix cache hit ratio by node.",
            node_prefix_cache_hit_ratio.clone(),
        );
        registry.register(
            "node_preemptions_per_minute",
            "Latest fresh upstream engine preemptions (or admission deferrals) per minute by node.",
            node_preemptions_per_minute.clone(),
        );
        registry.register(
            "node_exact_kv_blocks",
            "vLLM KV blocks represented in the exact routing directory.",
            node_exact_kv_blocks.clone(),
        );
        registry.register(
            "node_exact_kv_bytes",
            "Accounted bytes held by each node's exact routing directory.",
            node_exact_kv_bytes.clone(),
        );
        registry.register(
            "node_exact_kv_ready",
            "Whether the node's exact vLLM KV event directory is currently usable.",
            node_exact_kv_ready.clone(),
        );
        registry.register(
            "queue_requests",
            "Requests waiting for an upstream concurrency permit after ingress admission.",
            queue_requests.clone(),
        );
        registry.register(
            "queue_bytes",
            "KiB-rounded request-body bytes held by all queued requests.",
            queue_bytes.clone(),
        );
        registry.register(
            "admission_waiters",
            "Requests waiting to enter the bounded ingress queue.",
            admission_waiters.clone(),
        );
        registry.register(
            "public_connections",
            "Currently accepted public TCP connections.",
            public_connections.clone(),
        );
        registry.register(
            "response_buffer_bytes",
            "Bytes reserved by completed or in-progress non-streaming upstream response buffers.",
            response_buffer_bytes.clone(),
        );
        registry.register(
            "response_buffer_waiters",
            "Upstream response bodies waiting for global non-streaming buffer capacity.",
            response_buffer_waiters.clone(),
        );
        registry.register(
            "request_duration_seconds",
            "Time from gateway admission to downstream response creation; includes the full buffered body for non-streaming successes.",
            request_duration.clone(),
        );
        registry.register(
            "queue_duration_seconds",
            "Time spent selecting or waiting for upstream capacity.",
            queue_duration.clone(),
        );
        registry.register(
            "tokenization_duration_seconds",
            "Time spent deciding, caching, or requesting exact routing tokenization.",
            tokenization_duration.clone(),
        );
        registry.register(
            "prefix_match_chars",
            "Longest approximate cached prompt prefix selected, in canonical characters.",
            prefix_match_chars.clone(),
        );
        registry.register(
            "prefix_match_tokens",
            "Longest exact vLLM cached prompt prefix selected, in tokens.",
            prefix_match_tokens.clone(),
        );
        registry.register(
            "node_pending_prefill_tokens",
            "Estimated uncached input work held by local leases.",
            node_pending_prefill_tokens.clone(),
        );
        registry.register(
            "node_pending_decode_tokens",
            "Estimated output work held by local leases.",
            node_pending_decode_tokens.clone(),
        );
        registry.register(
            "upstream_first_token_duration_seconds",
            "Time from upstream dispatch to the first observed generation event, including reasoning and tool output.",
            first_token_duration.clone(),
        );
        registry.register(
            "gateway_ttft_seconds",
            "Time from gateway receipt to the first observed generation event (streaming requests).",
            gateway_ttft_duration.clone(),
        );
        registry.register(
            "tpot_seconds",
            "Time per output token (provider mean ITL or estimated single-generation token interval).",
            tpot_duration.clone(),
        );
        registry.register(
            "ingress_wait_seconds",
            "Time spent waiting for ingress admission capacity.",
            ingress_wait_duration.clone(),
        );
        registry.register(
            "inference_input_tokens",
            "Upstream-reported input tokens for completed requests.",
            input_tokens.clone(),
        );
        registry.register(
            "inference_cached_tokens",
            "Upstream-reported cached input tokens for completed requests.",
            cached_tokens.clone(),
        );
        registry.register(
            "inference_output_tokens",
            "Upstream-reported output tokens for completed requests.",
            output_tokens.clone(),
        );
        registry.register(
            "gateway_started",
            "Gateway inference requests started by scope.",
            gateway_started.clone(),
        );
        registry.register(
            "gateway_success",
            "Gateway inference requests succeeded by scope.",
            gateway_success.clone(),
        );
        registry.register(
            "gateway_failed",
            "Gateway inference requests failed by scope.",
            gateway_failed.clone(),
        );
        registry.register(
            "gateway_cancelled",
            "Gateway inference requests cancelled by scope.",
            gateway_cancelled.clone(),
        );
        registry.register(
            "gateway_unknown",
            "Gateway inference requests ended with unknown outcome by scope.",
            gateway_unknown.clone(),
        );
        registry.register(
            "gateway_retries",
            "Gateway upstream retry attempts by scope.",
            gateway_retries.clone(),
        );
        registry.register(
            "gateway_input_tokens",
            "Reported input tokens by scope.",
            gateway_input_tokens.clone(),
        );
        registry.register(
            "gateway_output_tokens",
            "Reported output tokens by scope.",
            gateway_output_tokens.clone(),
        );
        registry.register(
            "gateway_cached_tokens",
            "Reported cached input tokens by scope.",
            gateway_cached_tokens.clone(),
        );
        registry.register(
            "session_log_enabled",
            "Whether session logging is configured.",
            session_log_enabled.clone(),
        );
        registry.register(
            "session_log_available",
            "Whether the session log writer database is currently healthy.",
            session_log_available.clone(),
        );
        registry.register(
            "session_log_queued",
            "Session log commands currently queued.",
            session_log_queued.clone(),
        );
        registry.register(
            "session_log_content_bytes",
            "Buffered session log payload bytes awaiting persistence.",
            session_log_content_bytes.clone(),
        );
        registry.register(
            "session_log_dropped",
            "Session log records dropped due to backpressure or write failure.",
            session_log_dropped.clone(),
        );
        registry.register(
            "session_log_truncated",
            "Session log payloads truncated to stay within configured byte budgets.",
            session_log_truncated.clone(),
        );
        registry.register(
            "session_log_write_errors",
            "Session log database write or recovery errors.",
            session_log_write_errors.clone(),
        );
        registry.register(
            "session_log_committed",
            "Completed requests committed to the session log database.",
            session_log_committed.clone(),
        );
        registry.register(
            "session_log_last_commit_timestamp_ms",
            "Unix timestamp in milliseconds of the last committed session log batch.",
            session_log_last_commit_timestamp_ms.clone(),
        );
        Arc::new(Self {
            registry,
            requests,
            attempts,
            retries,
            tokenizations,
            stream_cancellations,
            stream_errors,
            node_active,
            node_pending_prefill_tokens,
            node_pending_decode_tokens,
            node_health,
            node_accepting_requests,
            node_circuit_state,
            node_provider_ready,
            node_provider_state,
            node_upstream_running,
            node_upstream_waiting,
            node_kv_cache_usage,
            node_prefix_cache_hit_ratio,
            node_preemptions_per_minute,
            node_exact_kv_blocks,
            node_exact_kv_bytes,
            node_exact_kv_ready,
            queue_requests,
            queue_bytes,
            admission_waiters,
            public_connections,
            response_buffer_bytes,
            response_buffer_waiters,
            request_duration,
            queue_duration,
            tokenization_duration,
            prefix_match_chars,
            prefix_match_tokens,
            first_token_duration,
            gateway_ttft_duration,
            tpot_duration,
            ingress_wait_duration,
            input_tokens,
            cached_tokens,
            output_tokens,
            gateway_started,
            gateway_success,
            gateway_failed,
            gateway_cancelled,
            gateway_unknown,
            gateway_retries,
            gateway_input_tokens,
            gateway_output_tokens,
            gateway_cached_tokens,
            session_log_enabled,
            session_log_available,
            session_log_queued,
            session_log_content_bytes,
            session_log_dropped,
            session_log_truncated,
            session_log_write_errors,
            session_log_committed,
            session_log_last_commit_timestamp_ms,
            node_labels: RwLock::new(HashSet::new()),
            attempt_labels: RwLock::new(HashSet::new()),
            retry_labels: RwLock::new(HashSet::new()),
            scope_labels: RwLock::new(HashSet::new()),
        })
    }

    fn record_label<T: Eq + std::hash::Hash + Clone>(set: &RwLock<HashSet<T>>, labels: &T) {
        if !set.read().contains(labels) {
            set.write().insert(labels.clone());
        }
    }

    pub fn request(&self, endpoint: &str, status: u16) {
        self.requests
            .get_or_create(&RequestLabels {
                endpoint: endpoint.to_owned(),
                status: status.to_string(),
            })
            .inc();
    }

    pub fn attempt(&self, node: &str, outcome: &str) {
        let labels = AttemptLabels {
            node: node.to_owned(),
            outcome: outcome.to_owned(),
        };
        Self::record_label(&self.attempt_labels, &labels);
        self.attempts.get_or_create(&labels).inc();
    }

    pub fn retry(&self, node: &str, reason: &str) {
        let labels = AttemptLabels {
            node: node.to_owned(),
            outcome: reason.to_owned(),
        };
        Self::record_label(&self.retry_labels, &labels);
        self.retries.get_or_create(&labels).inc();
    }

    pub fn tokenization(&self, outcome: &str, elapsed: std::time::Duration) {
        self.tokenizations
            .get_or_create(&TokenizationLabels {
                outcome: outcome.to_owned(),
            })
            .inc();
        self.tokenization_duration.observe(elapsed.as_secs_f64());
    }

    pub fn stream_cancelled(&self, node: &str) {
        let labels = NodeLabels {
            node: node.to_owned(),
        };
        Self::record_label(&self.node_labels, &labels);
        self.stream_cancellations.get_or_create(&labels).inc();
    }

    pub fn stream_error(&self, node: &str) {
        let labels = NodeLabels {
            node: node.to_owned(),
        };
        Self::record_label(&self.node_labels, &labels);
        self.stream_errors.get_or_create(&labels).inc();
    }

    pub fn observe_request_duration(&self, seconds: f64) {
        self.request_duration.observe(seconds);
    }

    pub fn observe_queue_duration(&self, seconds: f64) {
        self.queue_duration.observe(seconds);
    }

    pub fn observe_prefix_match(&self, chars: usize) {
        self.prefix_match_chars.observe(chars as f64);
    }

    pub fn observe_prefix_match_tokens(&self, tokens: usize) {
        self.prefix_match_tokens.observe(tokens as f64);
    }

    pub(crate) fn observe_first_token(&self, elapsed: std::time::Duration) {
        self.first_token_duration.observe(elapsed.as_secs_f64());
    }

    pub(crate) fn observe_gateway_ttft(&self, elapsed: std::time::Duration) {
        self.gateway_ttft_duration.observe(elapsed.as_secs_f64());
    }

    pub(crate) fn observe_tpot(&self, seconds: f64) {
        if seconds.is_finite() && seconds > 0.0 {
            self.tpot_duration.observe(seconds);
        }
    }

    pub(crate) fn observe_ingress_wait(&self, elapsed: std::time::Duration) {
        self.ingress_wait_duration.observe(elapsed.as_secs_f64());
    }

    pub(crate) fn observe_usage(&self, usage: crate::inference_stats::Usage) {
        if let Some(tokens) = usage.input_tokens {
            self.input_tokens.observe(tokens as f64);
        }
        if let Some(tokens) = usage.cached_tokens {
            self.cached_tokens.observe(tokens as f64);
        }
        if let Some(tokens) = usage.output_tokens {
            self.output_tokens.observe(tokens as f64);
        }
    }

    pub fn response_buffer_bytes(&self, bytes: usize) {
        self.response_buffer_bytes.set(to_i64(bytes));
    }

    pub fn response_buffer_waiters(&self, waiters: usize) {
        self.response_buffer_waiters.set(to_i64(waiters));
    }

    pub fn public_connection_opened(&self) {
        self.public_connections.inc();
    }

    pub fn public_connection_closed(&self) {
        self.public_connections.dec();
    }

    pub fn public_connections(&self) -> i64 {
        self.public_connections.get()
    }

    fn remove_node_telemetry_series(&self, labels: &NodeLabels) {
        self.node_upstream_running.remove(labels);
        self.node_upstream_waiting.remove(labels);
        self.node_kv_cache_usage.remove(labels);
        self.node_prefix_cache_hit_ratio.remove(labels);
        self.node_preemptions_per_minute.remove(labels);
    }

    fn remove_scope_series(&self, labels: &ScopeLabels) {
        self.gateway_started.remove(labels);
        self.gateway_success.remove(labels);
        self.gateway_failed.remove(labels);
        self.gateway_cancelled.remove(labels);
        self.gateway_unknown.remove(labels);
        self.gateway_retries.remove(labels);
        self.gateway_input_tokens.remove(labels);
        self.gateway_output_tokens.remove(labels);
        self.gateway_cached_tokens.remove(labels);
    }

    fn remove_node_series(&self, labels: &NodeLabels) {
        self.stream_cancellations.remove(labels);
        self.stream_errors.remove(labels);
        self.node_active.remove(labels);
        self.node_pending_prefill_tokens.remove(labels);
        self.node_pending_decode_tokens.remove(labels);
        self.node_health.remove(labels);
        self.node_accepting_requests.remove(labels);
        self.node_circuit_state.remove(labels);
        self.node_provider_ready.remove(labels);
        self.node_provider_state.remove(labels);
        self.remove_node_telemetry_series(labels);
        self.node_exact_kv_blocks.remove(labels);
        self.node_exact_kv_bytes.remove(labels);
        self.node_exact_kv_ready.remove(labels);
    }

    pub fn remove_node(&self, node: &str) {
        self.node_labels.write().retain(|labels| {
            if labels.node == node {
                self.remove_node_series(labels);
                false
            } else {
                true
            }
        });
        self.attempt_labels.write().retain(|labels| {
            if labels.node == node {
                self.attempts.remove(labels);
                false
            } else {
                true
            }
        });
        self.retry_labels.write().retain(|labels| {
            if labels.node == node {
                self.retries.remove(labels);
                false
            } else {
                true
            }
        });
        self.scope_labels.write().retain(|labels| {
            if labels.scope == "node" && labels.name == node {
                self.remove_scope_series(labels);
                false
            } else {
                true
            }
        });
    }

    fn sync_node_telemetry(
        &self,
        labels: &NodeLabels,
        snapshot: &crate::node::NodeSnapshot,
        telemetry_fresh: bool,
    ) {
        if !telemetry_fresh {
            self.remove_node_telemetry_series(labels);
            return;
        }
        if let Some(running) = snapshot.upstream_running {
            self.node_upstream_running
                .get_or_create(labels)
                .set(to_i64(running));
        } else {
            self.node_upstream_running.remove(labels);
        }
        if let Some(waiting) = snapshot.upstream_waiting {
            self.node_upstream_waiting
                .get_or_create(labels)
                .set(to_i64(waiting));
        } else {
            self.node_upstream_waiting.remove(labels);
        }
        if let Some(kv) = snapshot.kv_cache_usage {
            self.node_kv_cache_usage.get_or_create(labels).set(kv);
        } else {
            self.node_kv_cache_usage.remove(labels);
        }
        if let Some(hit) = snapshot.engine.cache_hit_ratio {
            self.node_prefix_cache_hit_ratio
                .get_or_create(labels)
                .set(hit);
        } else {
            self.node_prefix_cache_hit_ratio.remove(labels);
        }
        if let Some(preemptions) = snapshot.engine.preemptions_per_minute {
            self.node_preemptions_per_minute
                .get_or_create(labels)
                .set(preemptions);
        } else {
            self.node_preemptions_per_minute.remove(labels);
        }
    }

    fn sync_nodes(&self, scheduler: &Scheduler) {
        let nodes = scheduler.nodes();
        let current_nodes = nodes
            .iter()
            .map(|node| node.id().to_owned())
            .collect::<HashSet<_>>();
        self.prune_removed_nodes(&current_nodes);
        for node in nodes {
            let labels = NodeLabels {
                node: node.id().to_owned(),
            };
            Self::record_label(&self.node_labels, &labels);
            self.node_active
                .get_or_create(&labels)
                .set(to_i64(node.active()));
            let health = match node.health() {
                HealthState::Starting => 0,
                HealthState::Healthy => 1,
                HealthState::Degraded => 2,
                HealthState::Unhealthy => 3,
            };
            self.node_health.get_or_create(&labels).set(health);
            let snapshot = node.snapshot();
            self.node_pending_prefill_tokens
                .get_or_create(&labels)
                .set(to_i64(snapshot.pending_prefill_tokens));
            self.node_pending_decode_tokens
                .get_or_create(&labels)
                .set(to_i64(snapshot.pending_decode_tokens));
            self.node_accepting_requests
                .get_or_create(&labels)
                .set(i64::from(
                    snapshot.lifecycle == LifecycleState::Serving && node.is_routable(),
                ));
            let circuit = match snapshot.circuit {
                CircuitState::Closed => 0,
                CircuitState::Open => 1,
                CircuitState::HalfOpen => 2,
            };
            self.node_circuit_state.get_or_create(&labels).set(circuit);
            self.node_provider_ready
                .get_or_create(&labels)
                .set(i64::from(node.provider_is_ready()));
            let provider_state = match snapshot.provider_state {
                ProviderState::Generic => 0,
                ProviderState::Checking => 1,
                ProviderState::Ready => 2,
                ProviderState::Incompatible => 3,
            };
            self.node_provider_state
                .get_or_create(&labels)
                .set(provider_state);
            let telemetry_fresh =
                node.provider().kind.has_telemetry() && node.fresh_vllm_waiting().is_some();
            self.sync_node_telemetry(&labels, &snapshot, telemetry_fresh);
            let cache = scheduler.exact_cache_directory().snapshot(node.id());
            self.node_exact_kv_blocks
                .get_or_create(&labels)
                .set(to_i64(cache.blocks));
            self.node_exact_kv_bytes
                .get_or_create(&labels)
                .set(to_i64(cache.bytes));
            self.node_exact_kv_ready
                .get_or_create(&labels)
                .set(i64::from(cache.authoritative));
        }
        let (queued_requests, queued_bytes) = scheduler.queue_snapshot();
        self.queue_requests.set(to_i64(queued_requests));
        self.queue_bytes.set(to_i64(queued_bytes));
        self.admission_waiters
            .set(to_i64(scheduler.admission_waiters()));
    }

    pub fn encode(
        &self,
        scheduler: &Scheduler,
        telemetry: Option<&Observability>,
        session_log: Option<&LogSink>,
    ) -> Result<String> {
        self.sync_nodes(scheduler);
        if let Some(telemetry) = telemetry {
            telemetry.for_each_scope(|scope, name, counts, retired| {
                let labels = ScopeLabels {
                    scope: scope.to_owned(),
                    name: name.to_owned(),
                };
                if retired {
                    self.scope_labels.write().remove(&labels);
                    self.remove_scope_series(&labels);
                    return;
                }
                Self::record_label(&self.scope_labels, &labels);
                for (family, value) in [
                    (&self.gateway_started, counts.started),
                    (&self.gateway_success, counts.success),
                    (&self.gateway_failed, counts.failed),
                    (&self.gateway_cancelled, counts.cancelled),
                    (&self.gateway_unknown, counts.unknown),
                    (&self.gateway_retries, counts.retries),
                    (&self.gateway_input_tokens, counts.input_tokens),
                    (&self.gateway_output_tokens, counts.output_tokens),
                    (&self.gateway_cached_tokens, counts.cached_tokens),
                ] {
                    sync_counter(family, &labels, value);
                }
            });
        }
        if let Some(session_log) = session_log {
            let status = session_log.status();
            self.session_log_enabled.set(i64::from(status.enabled));
            self.session_log_available.set(i64::from(status.available));
            self.session_log_queued.set(to_i64(status.queued));
            self.session_log_content_bytes
                .set(to_i64(status.content_bytes));
            sync_standalone_counter(&self.session_log_dropped, status.dropped);
            sync_standalone_counter(&self.session_log_truncated, status.truncated);
            sync_standalone_counter(&self.session_log_write_errors, status.write_errors);
            sync_standalone_counter(&self.session_log_committed, status.committed);
            self.session_log_last_commit_timestamp_ms
                .set(status.last_commit_at_ms.try_into().unwrap_or(i64::MAX));
        }

        let mut output = String::new();
        encode(&mut output, &self.registry)?;
        Ok(output)
    }

    fn prune_removed_nodes(&self, current_nodes: &HashSet<String>) {
        self.node_labels.write().retain(|labels| {
            if current_nodes.contains(&labels.node) {
                true
            } else {
                self.remove_node_series(labels);
                false
            }
        });
        self.attempt_labels.write().retain(|labels| {
            if current_nodes.contains(&labels.node) {
                true
            } else {
                self.attempts.remove(labels);
                false
            }
        });
        self.retry_labels.write().retain(|labels| {
            if current_nodes.contains(&labels.node) {
                true
            } else {
                self.retries.remove(labels);
                false
            }
        });
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use crate::{
        config::{NodeConfig, RoutingConfig},
        node::Node,
    };

    use super::*;

    #[test]
    fn encodes_provider_and_exact_cache_metrics_without_fabricated_zeros() {
        let openai_node = Node::from_config(&NodeConfig {
            id: "openai-node".to_owned(),
            base_url: "http://openai.invalid/v1".to_owned(),
            models: HashMap::from([("model".to_owned(), "model".to_owned())]),
            ..NodeConfig::default()
        })
        .unwrap();
        let mut vllm_config = NodeConfig {
            id: "vllm-node".to_owned(),
            base_url: "http://vllm.invalid/v1".to_owned(),
            models: HashMap::from([("model".to_owned(), "model".to_owned())]),
            ..NodeConfig::default()
        };
        vllm_config.provider.kind = crate::config::ProviderKind::Vllm;
        let vllm_node = Node::from_config(&vllm_config).unwrap();
        vllm_node.record_vllm_ready("0.25.0".to_owned());
        vllm_node.record_vllm_metrics(crate::node::VllmMetricsSnapshot {
            running: 3,
            waiting: 1,
            kv_cache_usage: Some(0.65),
            counter_series: Vec::new(),
        });

        let scheduler = Scheduler::new(vec![openai_node, vllm_node], RoutingConfig::default());
        let metrics = Metrics::new();
        metrics.tokenization("prefix_gate", std::time::Duration::from_millis(2));
        metrics.observe_gateway_ttft(std::time::Duration::from_millis(120));
        metrics.observe_tpot(0.025);
        metrics.observe_ingress_wait(std::time::Duration::from_millis(4));
        metrics.response_buffer_bytes(1_024);
        metrics.response_buffer_waiters(2);
        let output = metrics.encode(&scheduler, None, None).unwrap();
        assert!(output.contains("estuary_node_provider_ready"));
        assert!(output.contains("estuary_node_exact_kv_blocks"));
        assert!(output.contains("estuary_node_kv_cache_usage_ratio{node=\"vllm-node\"} 0.65"));
        assert!(output.contains("estuary_node_upstream_running{node=\"vllm-node\"} 3"));
        assert!(!output.contains("estuary_node_kv_cache_usage_ratio{node=\"openai-node\"}"));
        assert!(!output.contains("estuary_node_upstream_running{node=\"openai-node\"}"));
        assert!(output.contains("estuary_gateway_ttft_seconds_count 1"));
        assert!(output.contains("estuary_tpot_seconds_count 1"));
        assert!(output.contains("estuary_ingress_wait_seconds_count 1"));
        assert!(output.contains("estuary_tokenization_outcomes_total{outcome=\"prefix_gate\"} 1"));
        assert!(output.contains("estuary_tokenization_duration_seconds_count 1"));
        assert!(output.contains("estuary_response_buffer_bytes 1024"));
        assert!(output.contains("estuary_response_buffer_waiters 2"));
    }

    #[test]
    fn removes_all_series_for_deleted_nodes() {
        let node = Node::from_config(&NodeConfig {
            id: "temporary".to_owned(),
            base_url: "http://node.invalid/v1".to_owned(),
            models: HashMap::from([("model".to_owned(), "model".to_owned())]),
            ..NodeConfig::default()
        })
        .unwrap();
        let scheduler = Scheduler::new(vec![node], RoutingConfig::default());
        let metrics = Metrics::new();
        metrics.attempt("temporary", "success");
        metrics.retry("temporary", "connect");
        metrics.stream_error("temporary");
        assert!(
            metrics
                .encode(&scheduler, None, None)
                .unwrap()
                .contains("node=\"temporary\"")
        );

        scheduler.remove_node("temporary");
        assert!(
            !metrics
                .encode(&scheduler, None, None)
                .unwrap()
                .contains("node=\"temporary\"")
        );
    }
}
