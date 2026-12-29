use std::{
    collections::HashMap,
    env,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU8, AtomicU64, AtomicUsize, Ordering},
    },
    time::Duration,
};

use anyhow::{Context, Result, bail};
#[cfg(test)]
use estuary_contract::node::prefix_cache_hit_rate;
pub use estuary_contract::node::{
    CircuitState, HealthState, LifecycleState, NodeSnapshot, ProviderState,
};
use http::{HeaderMap, HeaderName, HeaderValue, header::AUTHORIZATION};
use parking_lot::Mutex;
use tokio::sync::Notify;
use url::Url;

use crate::config::{
    CircuitBreakerConfig, HealthConfig, NodeConfig, ProviderConfig, ProviderKind, RoutingConfig,
};
use crate::time::{Instant, unix_millis};

const EWMA_ALPHA: f64 = 0.20;
const TPOT_HALF_LIFE_SECS: f64 = 4.0;
const PREFILL_RATE_HALF_LIFE_SECS: f64 = 5.0;
const ERROR_DECAY_HALF_LIFE_SECS: f64 = 25.0;
const OVERLOAD_BACKOFF_MS: u64 = 1_500;
const DECODE_EXTENSION_STEP_TOKENS: u128 = 256;
mod capacity;
mod telemetry;
use capacity::{Capacity, CapacityPermit};
pub use telemetry::EngineTelemetry;
pub(crate) use telemetry::{CounterKind, ProviderCounter, sum_counter_kind};
static NEXT_NODE_INSTANCE_ID: AtomicU64 = AtomicU64::new(1);

#[derive(Debug)]
struct CircuitRuntime {
    state: CircuitState,
    consecutive_failures: u32,
    half_open_successes: u32,
    half_open_in_flight: usize,
    epoch: u64,
    opened_until: Option<Instant>,
    opened_until_unix_ms: Option<u64>,
}

impl Default for CircuitRuntime {
    fn default() -> Self {
        Self {
            state: CircuitState::Closed,
            consecutive_failures: 0,
            half_open_successes: 0,
            half_open_in_flight: 0,
            epoch: 0,
            opened_until: None,
            opened_until_unix_ms: None,
        }
    }
}

#[derive(Clone, Copy, Debug)]
struct CircuitTicket {
    epoch: u64,
    half_open: bool,
}

#[derive(Clone, Debug)]
struct ProviderRuntime {
    counters: telemetry::Tracker,
    state: ProviderState,
    version: Option<String>,
    instance_id: Option<String>,
    running: usize,
    waiting: usize,
    kv_cache_usage: Option<f64>,
    active_kv_tokens_at_scrape: u128,
    prefix_cache_queries_total: Option<f64>,
    prefix_cache_hits_total: Option<f64>,
    preemptions_total: Option<f64>,
    telemetry_updated_unix_ms: Option<u64>,
    telemetry_updated_at: Option<Instant>,
    compatibility_error: Option<String>,
    telemetry_error: Option<String>,
    kv_event_error: Option<String>,
}

impl ProviderRuntime {
    fn new(kind: ProviderKind) -> Self {
        Self {
            counters: telemetry::Tracker::default(),
            state: if kind.has_telemetry() {
                ProviderState::Checking
            } else {
                ProviderState::Generic
            },
            version: None,
            instance_id: None,
            running: 0,
            waiting: 0,
            kv_cache_usage: None,
            active_kv_tokens_at_scrape: 0,
            prefix_cache_queries_total: None,
            prefix_cache_hits_total: None,
            preemptions_total: None,
            telemetry_updated_unix_ms: None,
            telemetry_updated_at: None,
            compatibility_error: None,
            telemetry_error: None,
            kv_event_error: None,
        }
    }

    fn is_fresh(&self, stale_ms: u64) -> bool {
        self.telemetry_updated_at
            .is_some_and(|updated| updated.elapsed() <= Duration::from_millis(stale_ms))
    }
}

fn encode_provider_state(state: ProviderState) -> u8 {
    match state {
        ProviderState::Generic => 0,
        ProviderState::Checking => 1,
        ProviderState::Ready => 2,
        ProviderState::Incompatible => 3,
    }
}

fn decode_provider_state(raw: u8) -> ProviderState {
    match raw {
        0 => ProviderState::Generic,
        1 => ProviderState::Checking,
        2 => ProviderState::Ready,
        _ => ProviderState::Incompatible,
    }
}

#[derive(Clone, Debug)]
struct RuntimeStats {
    latency_ewma_ms: f64,
    ttft_ewma_ms: f64,
    ttft_updated_at: Option<Instant>,
    tpot_ewma_ms: f64,
    base_tpot_ewma_ms: f64,
    tpot_updated_at: Option<Instant>,
    prefill_ms_per_token_ewma: f64,
    prefill_rate_updated_at: Option<Instant>,
    output_tokens_ewma: f64,
    output_updated_at: Option<Instant>,
    error_ewma: f64,
    overload_until: Option<Instant>,
    request_stats_updated_at: Option<Instant>,
    consecutive_active_failures: u32,
    consecutive_passive_failures: u32,
    consecutive_probe_successes: u32,
    last_error: Option<String>,
    last_change_unix_ms: u64,
}

impl Default for RuntimeStats {
    fn default() -> Self {
        Self {
            latency_ewma_ms: 0.0,
            ttft_ewma_ms: 0.0,
            ttft_updated_at: None,
            tpot_ewma_ms: 0.0,
            base_tpot_ewma_ms: 0.0,
            tpot_updated_at: None,
            prefill_ms_per_token_ewma: 0.0,
            prefill_rate_updated_at: None,
            output_tokens_ewma: 0.0,
            output_updated_at: None,
            error_ewma: 0.0,
            overload_until: None,
            request_stats_updated_at: None,
            consecutive_active_failures: 0,
            consecutive_passive_failures: 0,
            consecutive_probe_successes: 0,
            last_error: None,
            last_change_unix_ms: unix_millis(),
        }
    }
}

#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct VllmPressure {
    pub running: usize,
    pub waiting: usize,
    pub waiting_threshold: usize,
    pub kv_cache_usage: Option<f64>,
    pub active_kv_tokens_at_scrape: u128,
    pub preemptions_per_minute: f64,
    pub cache_hit_ratio: Option<f64>,
}

#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct NodePhysicsStats {
    pub latency_ewma_ms: Option<f64>,
    pub ttft_ewma_ms: Option<f64>,
    pub ttft_age_secs: Option<f64>,
    pub tpot_ewma_ms: Option<f64>,
    pub base_tpot_ewma_ms: Option<f64>,
    pub tpot_age_secs: Option<f64>,
    pub prefill_ms_per_token: Option<f64>,
    pub typical_output_tokens: Option<usize>,
    pub error_ewma_decayed: f64,
    pub overload_backoff: f64,
}

#[derive(Clone, Copy, Debug)]
pub(crate) struct NodeSchedulingSnapshot {
    pub local_active: usize,
    pub scheduling_load: usize,
    pub health: HealthState,
    pub workload: Workload,
    pub physics: NodePhysicsStats,
    pub vllm: Option<VllmPressure>,
}

#[derive(Clone, Debug, Default)]
pub(crate) struct VllmMetricsSnapshot {
    pub counter_series: Vec<ProviderCounter>,
    pub running: usize,
    pub waiting: usize,
    pub kv_cache_usage: Option<f64>,
}

type ReleaseHook = Arc<dyn Fn(&str) + Send + Sync>;

struct CapacityRuntime {
    capacity: Arc<Capacity>,
    active: AtomicUsize,
    workload: Mutex<Workload>,
    on_release: Mutex<Option<ReleaseHook>>,
}

impl std::fmt::Debug for CapacityRuntime {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CapacityRuntime")
            .field("capacity", &self.capacity)
            .field("active", &self.active)
            .field("workload", &self.workload)
            .finish_non_exhaustive()
    }
}

#[derive(Debug)]
struct EngineRuntime {
    circuit: Mutex<CircuitRuntime>,
    circuit_closed: AtomicBool,
    stats: Mutex<RuntimeStats>,
}

impl Default for EngineRuntime {
    fn default() -> Self {
        Self {
            circuit: Mutex::new(CircuitRuntime::default()),
            circuit_closed: AtomicBool::new(true),
            stats: Mutex::new(RuntimeStats::default()),
        }
    }
}

#[derive(Debug)]
pub struct Node {
    id: String,
    instance_id: u64,
    base_url: Url,
    health_url: Url,
    models: HashMap<String, String>,
    model_capabilities: HashMap<String, crate::config::ModelCapabilityConfig>,
    max_concurrency: usize,
    weight: f64,
    headers: HeaderMap,
    provider: ProviderConfig,
    provider_runtime: Mutex<ProviderRuntime>,
    provider_state_fast: AtomicU8,
    provider_generation: AtomicU64,
    route_while_starting: bool,
    lifecycle: AtomicU8,
    retired: AtomicBool,
    retired_notify: Notify,
    circuit_config: CircuitBreakerConfig,
    request_stats_stale_ms: AtomicU64,
    state_notify: Mutex<Option<Arc<Notify>>>,
    engine: Arc<EngineRuntime>,
    capacity: Arc<CapacityRuntime>,
    health: Arc<AtomicU8>,
}

fn insert_sensitive_header(
    headers: &mut HeaderMap,
    name: HeaderName,
    raw: &str,
    context: &str,
) -> Result<()> {
    let mut value = HeaderValue::from_str(raw).with_context(|| context.to_owned())?;
    value.set_sensitive(true);
    headers.insert(name, value);
    Ok(())
}

#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct Workload {
    pub prefill_tokens: u128,
    pub decode_tokens: u128,
    pub active_kv_tokens: u128,
    pub decoding_requests: usize,
}

impl Node {
    pub fn from_config(config: &NodeConfig) -> Result<Arc<Self>> {
        Self::from_config_with_policies(config, true, CircuitBreakerConfig::default())
    }

    #[allow(clippy::too_many_lines)]
    pub fn from_config_with_policies(
        config: &NodeConfig,
        route_while_starting: bool,
        circuit_config: CircuitBreakerConfig,
    ) -> Result<Arc<Self>> {
        let mut base_url = Url::parse(&config.base_url)
            .with_context(|| format!("node {} has invalid base_url", config.id))?;
        if !base_url.path().ends_with('/') {
            let path = format!("{}/", base_url.path());
            base_url.set_path(&path);
        }
        let health_url = base_url
            .join(&config.health_path)
            .with_context(|| format!("node {} has invalid health_path", config.id))?;
        if health_url.origin() != base_url.origin() {
            bail!(
                "node {} health_path must stay on the upstream origin",
                config.id
            );
        }

        let mut headers = HeaderMap::new();
        for (name, value) in &config.headers {
            let name = HeaderName::from_bytes(name.as_bytes())?;
            insert_sensitive_header(
                &mut headers,
                name.clone(),
                value,
                &format!("node {} has invalid value for {name}", config.id),
            )?;
        }
        for (name, variable) in &config.headers_from_env {
            let name = HeaderName::from_bytes(name.as_bytes())?;
            let secret = env::var(variable).with_context(|| {
                format!(
                    "node {} requires missing environment variable {variable}",
                    config.id
                )
            })?;
            if secret.trim().is_empty() {
                bail!(
                    "node {} header environment variable {variable} is empty",
                    config.id
                );
            }
            insert_sensitive_header(
                &mut headers,
                name.clone(),
                &secret,
                &format!("node {} has invalid environment header {name}", config.id),
            )?;
        }
        let api_key = match (&config.api_key, &config.api_key_env) {
            (Some(key), _) => Some(key.clone()),
            (None, Some(variable)) => Some(env::var(variable).with_context(|| {
                format!(
                    "node {} requires missing environment variable {variable}",
                    config.id
                )
            })?),
            (None, None) => None,
        };
        if let Some(key) = api_key {
            if key.trim().is_empty() {
                bail!("node {} API key is empty", config.id);
            }
            insert_sensitive_header(
                &mut headers,
                AUTHORIZATION,
                &format!("Bearer {key}"),
                &format!("node {} API key is not a valid header value", config.id),
            )?;
        }

        Ok(Arc::new(Self {
            id: config.id.clone(),
            instance_id: NEXT_NODE_INSTANCE_ID.fetch_add(1, Ordering::Relaxed),
            base_url,
            health_url,
            models: config.models.clone(),
            model_capabilities: config.model_capabilities.clone(),
            max_concurrency: config.max_concurrency,
            weight: config.weight,
            headers,
            provider_runtime: Mutex::new(ProviderRuntime::new(config.provider.kind)),
            provider_state_fast: AtomicU8::new(encode_provider_state(
                if config.provider.kind.has_telemetry() {
                    ProviderState::Checking
                } else {
                    ProviderState::Generic
                },
            )),
            provider: config.provider.clone(),
            provider_generation: AtomicU64::new(0),
            route_while_starting,
            lifecycle: AtomicU8::new(
                if config.draining {
                    LifecycleState::Draining
                } else {
                    LifecycleState::Serving
                }
                .encode(),
            ),
            retired: AtomicBool::new(false),
            retired_notify: Notify::new(),
            circuit_config,
            request_stats_stale_ms: AtomicU64::new(RoutingConfig::default().request_stats_stale_ms),
            state_notify: Mutex::new(None),
            engine: Arc::new(EngineRuntime::default()),
            capacity: Arc::new(CapacityRuntime {
                capacity: Capacity::new(config.max_concurrency),
                active: AtomicUsize::new(0),
                workload: Mutex::new(Workload::default()),
                on_release: Mutex::new(None),
            }),
            health: Arc::new(AtomicU8::new(HealthState::Starting.encode())),
        }))
    }

    /// Only request routing/admission changed; no upstream probe is necessary.
    pub(crate) fn same_upstream_config(&self, previous: &Self) -> bool {
        self.base_url == previous.base_url
            && self.health_url == previous.health_url
            && self.headers == previous.headers
            && self.provider == previous.provider
    }

    /// Keep accepted requests on their immutable configuration while accounting
    /// for every generation against the same node capacity and workload.
    pub(crate) fn with_live_runtime(&self, previous: &Self) -> Arc<Self> {
        let same_upstream = self.same_upstream_config(previous);
        let same_engine =
            self.base_url == previous.base_url && self.provider.kind == previous.provider.kind;
        Arc::new(Self {
            id: self.id.clone(),
            instance_id: self.instance_id,
            base_url: self.base_url.clone(),
            health_url: self.health_url.clone(),
            models: self.models.clone(),
            model_capabilities: self.model_capabilities.clone(),
            max_concurrency: self.max_concurrency,
            weight: self.weight,
            headers: self.headers.clone(),
            provider: self.provider.clone(),
            provider_runtime: Mutex::new(if same_upstream {
                previous.provider_runtime.lock().clone()
            } else {
                self.provider_runtime.lock().clone()
            }),
            provider_state_fast: AtomicU8::new(if same_upstream {
                previous.provider_state_fast.load(Ordering::Acquire)
            } else {
                self.provider_state_fast.load(Ordering::Acquire)
            }),
            provider_generation: AtomicU64::new(if same_upstream {
                previous.provider_generation()
            } else {
                self.provider_generation()
            }),
            route_while_starting: self.route_while_starting,
            lifecycle: AtomicU8::new(self.lifecycle.load(Ordering::Acquire)),
            retired: AtomicBool::new(false),
            retired_notify: Notify::new(),
            circuit_config: self.circuit_config.clone(),
            request_stats_stale_ms: AtomicU64::new(
                previous.request_stats_stale_ms.load(Ordering::Relaxed),
            ),
            state_notify: Mutex::new(previous.state_notify.lock().clone()),
            engine: Arc::clone(if same_engine {
                &previous.engine
            } else {
                &self.engine
            }),
            capacity: Arc::clone(&previous.capacity),
            health: Arc::clone(if same_upstream {
                &previous.health
            } else {
                &self.health
            }),
        })
    }

    pub(crate) fn resize_capacity(&self) {
        self.capacity.capacity.resize(self.max_concurrency);
    }

    pub(crate) fn bind_scheduler_policy(
        &self,
        state_notify: Arc<Notify>,
        request_stats_stale_ms: u64,
        on_release: Option<ReleaseHook>,
    ) {
        *self.state_notify.lock() = Some(state_notify);
        if let Some(hook) = on_release {
            *self.capacity.on_release.lock() = Some(hook);
        }
        self.request_stats_stale_ms
            .store(request_stats_stale_ms.max(1), Ordering::Relaxed);
    }

    pub(crate) fn notify_capacity_released(&self) {
        let hook = self.capacity.on_release.lock().clone();
        if let Some(hook) = hook {
            hook(&self.id);
        }
    }

    pub(crate) fn available_permits(&self) -> usize {
        self.capacity.capacity.available()
    }

    fn notify_state_change(&self) {
        if let Some(notify) = self.state_notify.lock().clone() {
            notify.notify_waiters();
        }
    }

    fn stats_stale_after(&self) -> Duration {
        Duration::from_millis(self.request_stats_stale_ms.load(Ordering::Relaxed))
    }

    pub(crate) fn apply_headers(
        &self,
        mut request: reqwest::RequestBuilder,
    ) -> reqwest::RequestBuilder {
        for (name, value) in &self.headers {
            request = request.header(name, value);
        }
        request
    }

    pub fn id(&self) -> &str {
        &self.id
    }

    pub fn instance_id(&self) -> u64 {
        self.instance_id
    }

    pub fn weight(&self) -> f64 {
        self.weight
    }

    pub fn max_concurrency(&self) -> usize {
        self.max_concurrency
    }

    pub fn active(&self) -> usize {
        self.capacity.active.load(Ordering::Relaxed)
    }

    pub fn health(&self) -> HealthState {
        HealthState::decode(self.health.load(Ordering::Acquire))
    }

    pub fn is_routable(&self) -> bool {
        self.lifecycle() == LifecycleState::Serving
            && self.is_health_state_routable(self.health())
            && self.provider_is_ready()
            && self.circuit_accepting_requests()
    }

    pub fn lifecycle(&self) -> LifecycleState {
        LifecycleState::decode(self.lifecycle.load(Ordering::Acquire))
    }

    pub fn is_retired(&self) -> bool {
        self.retired.load(Ordering::Acquire)
    }

    pub fn retire(&self) {
        self.retired.store(true, Ordering::Release);
        self.set_draining(true);
        self.retired_notify.notify_waiters();
    }

    pub fn set_draining(&self, draining: bool) -> bool {
        let _circuit = self.engine.circuit.lock();
        let next = if draining {
            LifecycleState::Draining
        } else {
            LifecycleState::Serving
        };
        self.lifecycle.swap(next.encode(), Ordering::AcqRel) != next.encode()
    }

    pub fn circuit_state(&self) -> CircuitState {
        let mut circuit = self.engine.circuit.lock();
        Self::refresh_circuit_locked(&mut circuit);
        circuit.state
    }

    pub fn is_health_state_routable(&self, health: HealthState) -> bool {
        match health {
            HealthState::Starting => self.route_while_starting,
            HealthState::Healthy | HealthState::Degraded => true,
            HealthState::Unhealthy => false,
        }
    }

    pub fn headers(&self) -> &HeaderMap {
        &self.headers
    }

    pub fn health_url(&self) -> &Url {
        &self.health_url
    }

    pub fn provider(&self) -> &ProviderConfig {
        &self.provider
    }

    pub fn provider_state(&self) -> ProviderState {
        decode_provider_state(self.provider_state_fast.load(Ordering::Acquire))
    }

    pub fn provider_is_ready(&self) -> bool {
        matches!(
            self.provider_state(),
            ProviderState::Generic | ProviderState::Ready
        )
    }

    pub fn provider_generation(&self) -> u64 {
        self.provider_generation.load(Ordering::Acquire)
    }

    pub fn bump_provider_generation(&self) {
        self.provider_generation.fetch_add(1, Ordering::AcqRel);
    }

    pub fn provider_url(&self, path: &str) -> Result<Url> {
        let url = self
            .base_url
            .join(path)
            .with_context(|| format!("failed to build provider URL for node {}", self.id))?;
        if url.origin() != self.base_url.origin() {
            bail!("provider URL for node {} changed origin", self.id);
        }
        Ok(url)
    }

    pub fn record_vllm_ready(&self, version: String) {
        self.record_provider_ready(version, None);
    }

    pub fn record_provider_ready(&self, version: String, instance_id: Option<String>) {
        let mut runtime = self.provider_runtime.lock();
        let version_changed = runtime
            .version
            .as_ref()
            .is_some_and(|current| current != &version);
        let instance_changed = instance_id.as_ref().is_some_and(|incoming| {
            runtime
                .instance_id
                .as_ref()
                .is_some_and(|current| current != incoming)
        });
        if runtime.state == ProviderState::Incompatible || version_changed || instance_changed {
            self.bump_provider_generation();
            runtime.counters = telemetry::Tracker::default();
        }
        runtime.state = ProviderState::Ready;
        self.provider_state_fast.store(
            encode_provider_state(ProviderState::Ready),
            Ordering::Release,
        );
        runtime.version = Some(version);
        if instance_id.is_some() {
            runtime.instance_id = instance_id;
        }
        runtime.compatibility_error = None;
    }

    pub fn record_vllm_incompatible(&self, version: Option<String>, error: String) -> bool {
        let mut runtime = self.provider_runtime.lock();
        let changed = runtime.state != ProviderState::Incompatible
            || runtime.version.as_ref() != version.as_ref()
            || runtime.compatibility_error.as_ref() != Some(&error);
        if changed {
            self.bump_provider_generation();
        }
        runtime.state = ProviderState::Incompatible;
        self.provider_state_fast.store(
            encode_provider_state(ProviderState::Incompatible),
            Ordering::Release,
        );
        runtime.version = version;
        runtime.compatibility_error = Some(error);
        runtime.telemetry_updated_unix_ms = None;
        runtime.telemetry_updated_at = None;
        changed
    }

    pub fn record_provider_telemetry_error(&self, error: String) -> bool {
        let mut runtime = self.provider_runtime.lock();
        let changed = runtime.telemetry_error.as_ref() != Some(&error);
        runtime.telemetry_error = Some(error);
        changed
    }

    pub fn record_kv_event_error(&self, error: String) {
        self.provider_runtime.lock().kv_event_error = Some(error);
    }

    pub fn record_kv_event_success(&self) {
        self.provider_runtime.lock().kv_event_error = None;
    }

    pub fn record_vllm_telemetry(&self, running: usize, waiting: usize, kv_usage: Option<f64>) {
        self.record_vllm_metrics(VllmMetricsSnapshot {
            running,
            waiting,
            kv_cache_usage: kv_usage,
            ..VllmMetricsSnapshot::default()
        });
    }

    pub fn record_vllm_telemetry_extended(
        &self,
        running: usize,
        waiting: usize,
        kv_usage: Option<f64>,
        prefix_queries_total: Option<f64>,
        prefix_hits_total: Option<f64>,
        preemptions_total: Option<f64>,
    ) {
        let mut counter_series = Vec::with_capacity(3);
        if let Some(value) = prefix_queries_total {
            counter_series.push(ProviderCounter {
                key: "prefix_queries".to_owned(),
                kind: CounterKind::PrefixQueries,
                value,
            });
        }
        if let Some(value) = prefix_hits_total {
            counter_series.push(ProviderCounter {
                key: "prefix_hits".to_owned(),
                kind: CounterKind::PrefixHits,
                value,
            });
        }
        if let Some(value) = preemptions_total {
            counter_series.push(ProviderCounter {
                key: "preemptions".to_owned(),
                kind: CounterKind::Preemptions,
                value,
            });
        }
        self.record_vllm_metrics(VllmMetricsSnapshot {
            counter_series,
            running,
            waiting,
            kv_cache_usage: kv_usage,
        });
    }

    pub(crate) fn record_vllm_metrics(&self, telemetry: VllmMetricsSnapshot) {
        let now = Instant::now();
        let updated_at = unix_millis();
        let active_kv_at_scrape = self.scheduling_workload().active_kv_tokens;
        let prefix_queries =
            sum_counter_kind(&telemetry.counter_series, CounterKind::PrefixQueries);
        let prefix_hits = sum_counter_kind(&telemetry.counter_series, CounterKind::PrefixHits);
        let preemptions = sum_counter_kind(&telemetry.counter_series, CounterKind::Preemptions);
        let mut runtime = self.provider_runtime.lock();
        runtime.counters.update(
            telemetry.counter_series,
            now,
            Duration::from_millis(self.provider.telemetry_stale_ms),
        );
        runtime.running = telemetry.running;
        runtime.waiting = telemetry.waiting;
        runtime.kv_cache_usage = telemetry.kv_cache_usage;
        runtime.active_kv_tokens_at_scrape = active_kv_at_scrape;
        runtime.prefix_cache_queries_total = prefix_queries;
        runtime.prefix_cache_hits_total = prefix_hits;
        runtime.preemptions_total = preemptions;
        runtime.telemetry_updated_unix_ms = Some(updated_at);
        runtime.telemetry_updated_at = Some(now);
        runtime.telemetry_error = None;
    }

    pub fn scheduling_load(&self) -> usize {
        let local = self.active();
        if !self.provider.kind.has_telemetry() {
            return local;
        }
        let runtime = self.provider_runtime.lock();
        if runtime.is_fresh(self.provider.telemetry_stale_ms) {
            local.max(runtime.running.saturating_add(runtime.waiting))
        } else {
            local
        }
    }

    pub fn fresh_vllm_waiting(&self) -> Option<usize> {
        if !self.provider.kind.has_telemetry() {
            return None;
        }
        let runtime = self.provider_runtime.lock();
        runtime
            .is_fresh(self.provider.telemetry_stale_ms)
            .then_some(runtime.waiting)
    }

    pub(crate) fn fresh_vllm_pressure(&self) -> Option<VllmPressure> {
        if !self.provider.kind.has_telemetry() {
            return None;
        }
        let runtime = self.provider_runtime.lock();
        if !runtime.is_fresh(self.provider.telemetry_stale_ms) {
            return None;
        }
        Some(VllmPressure {
            running: runtime.running,
            waiting: runtime.waiting,
            waiting_threshold: self.provider.waiting_threshold.max(1),
            kv_cache_usage: runtime.kv_cache_usage,
            active_kv_tokens_at_scrape: runtime.active_kv_tokens_at_scrape,
            preemptions_per_minute: runtime
                .counters
                .snapshot
                .preemptions_per_minute
                .unwrap_or(0.0),
            cache_hit_ratio: runtime.counters.snapshot.cache_hit_ratio,
        })
    }

    /// Capture every runtime scheduling signal for this node with at most one
    /// lock per internal subsystem (`provider_runtime`, `workload`, `stats`).
    pub(crate) fn scheduling_snapshot(&self, stale_after: Duration) -> NodeSchedulingSnapshot {
        let local_active = self.active();
        let health = self.health();
        let vllm = self.fresh_vllm_pressure();
        let scheduling_load = vllm.map_or(local_active, |pressure| {
            local_active.max(pressure.running.saturating_add(pressure.waiting))
        });
        let workload = self.scheduling_workload();
        let physics = self.physics_stats(stale_after);
        NodeSchedulingSnapshot {
            local_active,
            scheduling_load,
            health,
            workload,
            physics,
            vllm,
        }
    }

    pub(crate) fn vllm_waiting_stale_at(&self) -> Option<Instant> {
        if !self.provider.kind.has_telemetry() {
            return None;
        }
        let runtime = self.provider_runtime.lock();
        let updated = runtime.telemetry_updated_at?;
        let stale_after = Duration::from_millis(self.provider.telemetry_stale_ms);
        if updated.elapsed() <= stale_after && runtime.waiting >= self.provider.waiting_threshold {
            updated.checked_add(stale_after)
        } else {
            None
        }
    }

    pub(crate) fn circuit_open_until(&self) -> Option<Instant> {
        let mut circuit = self.engine.circuit.lock();
        Self::refresh_circuit_locked(&mut circuit);
        (circuit.state == CircuitState::Open)
            .then_some(circuit.opened_until)
            .flatten()
    }

    pub fn upstream_model(&self, public_model: Option<&str>) -> Option<Option<String>> {
        let Some(public_model) = public_model else {
            return Some(None);
        };
        if let Some(upstream) = self.models.get(public_model) {
            return Some(Some(if upstream == "*" {
                public_model.to_owned()
            } else {
                upstream.clone()
            }));
        }
        self.models.get("*").map(|upstream| {
            Some(if upstream == "*" {
                public_model.to_owned()
            } else {
                upstream.clone()
            })
        })
    }

    pub fn supports_multimodal(&self, public_model: &str) -> bool {
        self.model_capabilities
            .get(public_model)
            .or_else(|| self.model_capabilities.get("*"))
            .is_none_or(|capability| capability.multimodal)
    }

    pub fn explicit_models(&self) -> impl Iterator<Item = (&str, &str)> {
        self.models
            .iter()
            .filter(|(public, _)| public.as_str() != "*")
            .map(|(public, upstream)| (public.as_str(), upstream.as_str()))
    }

    pub fn upstream_url(&self, endpoint: &str, query: Option<&str>) -> Result<Url> {
        let mut url = self
            .base_url
            .join(endpoint.trim_start_matches('/'))
            .with_context(|| format!("failed to build upstream URL for node {}", self.id))?;
        url.set_query(query);
        Ok(url)
    }

    fn circuit_accepting_requests(&self) -> bool {
        if self.engine.circuit_closed.load(Ordering::Acquire) {
            return true;
        }
        let mut circuit = self.engine.circuit.lock();
        Self::refresh_circuit_locked(&mut circuit);
        match circuit.state {
            CircuitState::Closed => true,
            CircuitState::Open => false,
            CircuitState::HalfOpen => {
                circuit.half_open_in_flight < self.circuit_config.half_open_max_requests
            }
        }
    }

    fn begin_circuit_request(&self) -> Option<CircuitTicket> {
        if !self.provider_is_ready() {
            return None;
        }
        let mut circuit = self.engine.circuit.lock();
        if self.is_retired()
            || self.lifecycle() != LifecycleState::Serving
            || !self.is_health_state_routable(self.health())
            || self.active() >= self.capacity.capacity.limit()
        {
            return None;
        }
        Self::refresh_circuit_locked(&mut circuit);
        let ticket = match circuit.state {
            CircuitState::Closed => Some(CircuitTicket {
                epoch: circuit.epoch,
                half_open: false,
            }),
            CircuitState::HalfOpen
                if circuit.half_open_in_flight < self.circuit_config.half_open_max_requests =>
            {
                circuit.half_open_in_flight += 1;
                Some(CircuitTicket {
                    epoch: circuit.epoch,
                    half_open: true,
                })
            }
            CircuitState::Open | CircuitState::HalfOpen => None,
        }?;
        self.capacity.active.fetch_add(1, Ordering::AcqRel);
        Some(ticket)
    }

    fn refresh_circuit_locked(circuit: &mut CircuitRuntime) {
        if circuit.state == CircuitState::Open
            && circuit
                .opened_until
                .is_some_and(|until| Instant::now() >= until)
        {
            circuit.state = CircuitState::HalfOpen;
            circuit.half_open_successes = 0;
            circuit.half_open_in_flight = 0;
            circuit.opened_until = None;
            circuit.opened_until_unix_ms = None;
            circuit.epoch = circuit.epoch.wrapping_add(1);
        }
    }

    fn release_circuit_ticket(&self, ticket: CircuitTicket) -> bool {
        if !ticket.half_open {
            return false;
        }
        let mut circuit = self.engine.circuit.lock();
        if circuit.state == CircuitState::HalfOpen && circuit.epoch == ticket.epoch {
            let previous = circuit.half_open_in_flight;
            circuit.half_open_in_flight = previous.saturating_sub(1);
            return circuit.half_open_in_flight < previous;
        }
        false
    }

    fn record_circuit_success(&self, ticket: Option<CircuitTicket>) -> bool {
        let mut circuit = self.engine.circuit.lock();
        Self::refresh_circuit_locked(&mut circuit);
        match circuit.state {
            CircuitState::Closed => {
                circuit.consecutive_failures = 0;
                false
            }
            CircuitState::HalfOpen
                if ticket
                    .is_some_and(|ticket| ticket.half_open && ticket.epoch == circuit.epoch) =>
            {
                circuit.half_open_successes = circuit.half_open_successes.saturating_add(1);
                if circuit.half_open_successes >= self.circuit_config.half_open_success_threshold {
                    circuit.state = CircuitState::Closed;
                    self.engine.circuit_closed.store(true, Ordering::Release);
                    circuit.consecutive_failures = 0;
                    circuit.half_open_successes = 0;
                    circuit.half_open_in_flight = 0;
                    circuit.opened_until = None;
                    circuit.opened_until_unix_ms = None;
                    circuit.epoch = circuit.epoch.wrapping_add(1);
                    true
                } else {
                    false
                }
            }
            CircuitState::Open | CircuitState::HalfOpen => false,
        }
    }

    fn record_circuit_failure(&self, ticket: Option<CircuitTicket>) -> bool {
        let mut circuit = self.engine.circuit.lock();
        Self::refresh_circuit_locked(&mut circuit);
        let should_open = match circuit.state {
            CircuitState::Closed => {
                circuit.consecutive_failures = circuit.consecutive_failures.saturating_add(1);
                circuit.consecutive_failures >= self.circuit_config.failure_threshold
            }
            CircuitState::HalfOpen => {
                ticket.is_some_and(|ticket| ticket.half_open && ticket.epoch == circuit.epoch)
            }
            CircuitState::Open => false,
        };
        if should_open {
            let now = unix_millis();
            circuit.state = CircuitState::Open;
            self.engine.circuit_closed.store(false, Ordering::Release);
            circuit.half_open_successes = 0;
            circuit.half_open_in_flight = 0;
            circuit.opened_until = Some(Instant::now() + self.circuit_config.open_duration());
            circuit.opened_until_unix_ms = Some(now.saturating_add(self.circuit_config.open_ms));
            circuit.epoch = circuit.epoch.wrapping_add(1);
        }
        should_open
    }

    pub fn try_acquire(self: &Arc<Self>, idle_notify: Arc<Notify>) -> Option<NodeLease> {
        let permit = self.capacity.capacity.try_acquire()?;
        let circuit_ticket = self.begin_circuit_request()?;
        Some(NodeLease::new(
            Arc::clone(self),
            permit,
            circuit_ticket,
            idle_notify,
        ))
    }

    pub(crate) fn try_reserve(self: &Arc<Self>) -> Option<NodeReservation> {
        if self.is_retired() {
            return None;
        }
        let permit = self.capacity.capacity.try_acquire()?;
        Some(NodeReservation {
            node: Arc::clone(self),
            permit: Some(permit),
            suppress_release_hook: false,
        })
    }

    #[cfg(test)]
    pub(crate) async fn reserve(self: Arc<Self>) -> Option<NodeReservation> {
        // Remove obsolete waiters promptly during repeated live edits, even if
        // a long-running request keeps every capacity permit busy.
        let retired = self.retired_notify.notified();
        tokio::pin!(retired);
        retired.as_mut().enable();
        if self.is_retired() {
            return None;
        }
        let permit = tokio::select! {
            biased;
            () = &mut retired => return None,
            permit = self.capacity.capacity.acquire() => permit,
        };
        Some(NodeReservation {
            node: Arc::clone(&self),
            permit: Some(permit),
            suppress_release_hook: false,
        })
    }

    pub fn score_stats(&self, stale_after: Duration) -> Option<(f64, f64)> {
        let stats = self.engine.stats.lock();
        let recent_request = stats
            .request_stats_updated_at
            .filter(|updated| updated.elapsed() <= stale_after)
            .map(|_| (stats.latency_ewma_ms, stats.error_ewma));
        if stats
            .ttft_updated_at
            .is_some_and(|updated| updated.elapsed() <= stale_after)
        {
            Some((
                stats.ttft_ewma_ms,
                recent_request.map_or(0.0, |(_, error)| error),
            ))
        } else {
            recent_request
        }
    }

    pub(crate) fn physics_stats(&self, stale_after: Duration) -> NodePhysicsStats {
        let now = Instant::now();
        let stats = self.engine.stats.lock();
        let req_age = stats
            .request_stats_updated_at
            .map(|updated| now.saturating_duration_since(updated))
            .filter(|age| *age <= stale_after);
        let latency_ewma_ms = req_age.map(|_| stats.latency_ewma_ms);
        let error_ewma_decayed = req_age.map_or(0.0, |age| {
            let decay = (-age.as_secs_f64() / ERROR_DECAY_HALF_LIFE_SECS).exp2();
            stats.error_ewma * decay
        });
        let overload_backoff = if req_age.is_some()
            && let Some(until) = stats.overload_until
            && until > now
        {
            let window_ms = stale_after
                .as_secs_f64()
                .mul_add(1_000.0, 0.0)
                .min(OVERLOAD_BACKOFF_MS as f64)
                .max(1.0);
            (until.saturating_duration_since(now).as_secs_f64() * 1_000.0 / window_ms)
                .clamp(0.0, 1.0)
        } else {
            0.0
        };
        let ttft_age = stats
            .ttft_updated_at
            .map(|updated| now.saturating_duration_since(updated))
            .filter(|age| *age <= stale_after);
        let ttft_ewma_ms = ttft_age.map(|_| stats.ttft_ewma_ms);
        let ttft_age_secs = ttft_age.map(|age| age.as_secs_f64());
        let tpot_age = stats
            .tpot_updated_at
            .map(|updated| now.saturating_duration_since(updated))
            .filter(|age| *age <= stale_after);
        let tpot_ewma_ms = tpot_age.map(|_| stats.tpot_ewma_ms);
        let base_tpot_ewma_ms = tpot_age.map(|_| stats.base_tpot_ewma_ms);
        let tpot_age_secs = tpot_age.map(|age| age.as_secs_f64());
        let prefill_ms_per_token = stats
            .prefill_rate_updated_at
            .filter(|updated| now.saturating_duration_since(*updated) <= stale_after)
            .map(|_| stats.prefill_ms_per_token_ewma);
        #[allow(clippy::cast_possible_truncation, clippy::cast_sign_loss)]
        let typical_output_tokens = stats
            .output_updated_at
            .filter(|updated| now.saturating_duration_since(*updated) <= stale_after)
            .map(|_| (stats.output_tokens_ewma.ceil() as usize).max(1));
        NodePhysicsStats {
            latency_ewma_ms,
            ttft_ewma_ms,
            ttft_age_secs,
            tpot_ewma_ms,
            base_tpot_ewma_ms,
            tpot_age_secs,
            prefill_ms_per_token,
            typical_output_tokens,
            error_ewma_decayed,
            overload_backoff,
        }
    }

    pub(crate) fn scheduling_workload(&self) -> Workload {
        *self.capacity.workload.lock()
    }

    #[cfg(test)]
    #[allow(clippy::cast_possible_truncation, clippy::cast_sign_loss)]
    pub(crate) fn typical_output_tokens(&self, stale_after: Duration) -> usize {
        let stats = self.engine.stats.lock();
        if stats
            .output_updated_at
            .is_some_and(|updated| updated.elapsed() <= stale_after)
        {
            (stats.output_tokens_ewma.ceil() as usize).max(1)
        } else {
            256
        }
    }

    pub fn record_request_success(&self, latency: Duration) {
        self.record_request_success_with_ticket(latency, None);
    }

    fn record_request_success_with_ticket(&self, latency: Duration, ticket: Option<CircuitTicket>) {
        let stale_after = self.stats_stale_after();
        let mut stats = self.engine.stats.lock();
        let sample = latency.as_secs_f64() * 1_000.0;
        if stats
            .request_stats_updated_at
            .is_none_or(|updated| updated.elapsed() > stale_after)
        {
            stats.latency_ewma_ms = sample;
            stats.error_ewma = 0.0;
        } else {
            update_ewma(&mut stats.latency_ewma_ms, sample);
            stats.error_ewma *= 1.0 - EWMA_ALPHA;
        }
        stats.request_stats_updated_at = Some(Instant::now());
        stats.consecutive_passive_failures = 0;
        drop(stats);
        if self.record_circuit_success(ticket) {
            self.notify_state_change();
        }
    }

    pub fn record_overload(&self) {
        let stale_after = self.stats_stale_after();
        let now = Instant::now();
        let mut stats = self.engine.stats.lock();
        if stats
            .request_stats_updated_at
            .is_none_or(|updated| updated.elapsed() > stale_after)
        {
            stats.latency_ewma_ms = 0.0;
            stats.error_ewma = ewma(0.0, 0.5);
        } else {
            stats.error_ewma = ewma(stats.error_ewma, 0.5);
        }
        let backoff = Duration::from_millis(OVERLOAD_BACKOFF_MS).min(stale_after);
        stats.overload_until = now.checked_add(backoff);
        stats.request_stats_updated_at = Some(now);
    }

    pub fn record_passive_failure(&self, message: impl Into<String>, health: &HealthConfig) {
        self.record_passive_failure_with_ticket(message, health, None);
    }

    fn apply_failure_health_locked(
        &self,
        failures: u32,
        threshold: u32,
        message: String,
        stats: &mut RuntimeStats,
    ) {
        stats.consecutive_probe_successes = 0;
        stats.last_error = Some(message);
        if failures >= threshold {
            self.set_health_locked(HealthState::Unhealthy, stats);
        } else if self.health() == HealthState::Healthy {
            self.set_health_locked(HealthState::Degraded, stats);
        }
    }

    fn record_passive_failure_with_ticket(
        &self,
        message: impl Into<String>,
        health: &HealthConfig,
        ticket: Option<CircuitTicket>,
    ) {
        let stale_after = self.stats_stale_after();
        let mut stats = self.engine.stats.lock();
        let previous_health = self.health();
        if stats
            .request_stats_updated_at
            .is_none_or(|updated| updated.elapsed() > stale_after)
        {
            stats.latency_ewma_ms = 0.0;
            stats.error_ewma = ewma(0.0, 1.0);
        } else {
            stats.error_ewma = ewma(stats.error_ewma, 1.0);
        }
        stats.request_stats_updated_at = Some(Instant::now());
        stats.consecutive_passive_failures = stats.consecutive_passive_failures.saturating_add(1);
        let failures = stats.consecutive_passive_failures;
        self.apply_failure_health_locked(
            failures,
            health.passive_failure_threshold,
            message.into(),
            &mut stats,
        );
        let health_changed = self.health() != previous_health;
        drop(stats);
        let circuit_opened = self.record_circuit_failure(ticket);
        if health_changed || circuit_opened {
            self.notify_state_change();
        }
    }

    pub fn record_probe_success(&self, health: &HealthConfig) {
        let mut stats = self.engine.stats.lock();
        let current_health = self.health();
        stats.consecutive_active_failures = 0;
        match current_health {
            HealthState::Starting => {
                stats.consecutive_probe_successes = 0;
                stats.consecutive_passive_failures = 0;
                stats.last_error = None;
                self.set_health_locked(HealthState::Healthy, &mut stats);
            }
            HealthState::Healthy => {
                stats.consecutive_probe_successes = 0;
                stats.last_error = None;
            }
            HealthState::Degraded | HealthState::Unhealthy => {
                stats.consecutive_probe_successes =
                    stats.consecutive_probe_successes.saturating_add(1);
                if stats.consecutive_probe_successes >= health.healthy_threshold {
                    stats.consecutive_probe_successes = 0;
                    stats.consecutive_passive_failures = 0;
                    stats.last_error = None;
                    self.set_health_locked(HealthState::Healthy, &mut stats);
                }
            }
        }
    }

    pub fn record_probe_failure(&self, message: impl Into<String>, health: &HealthConfig) -> bool {
        let mut stats = self.engine.stats.lock();
        let previous = self.health();
        stats.consecutive_active_failures = stats.consecutive_active_failures.saturating_add(1);
        let failures = stats.consecutive_active_failures;
        self.apply_failure_health_locked(
            failures,
            health.unhealthy_threshold,
            message.into(),
            &mut stats,
        );
        self.health() != previous
    }

    fn set_health_locked(&self, next_health: HealthState, runtime: &mut RuntimeStats) {
        let previous = self.health.swap(next_health.encode(), Ordering::AcqRel);
        if previous != next_health.encode() {
            runtime.last_change_unix_ms = unix_millis();
        }
    }

    pub fn snapshot(&self) -> NodeSnapshot {
        let active = self.active();
        let workload = self.scheduling_workload();
        let stats = self.engine.stats.lock();
        let provider = self.provider_runtime.lock();
        let mut circuit = self.engine.circuit.lock();
        Self::refresh_circuit_locked(&mut circuit);
        let has_telemetry = provider.telemetry_updated_unix_ms.is_some();
        let engine = provider.counters.snapshot.clone();
        NodeSnapshot {
            instance_id: self.instance_id(),
            prompt_tokens_per_second: engine.input.smoothed,
            generation_tokens_per_second: engine.output.smoothed,
            requests_per_second: engine.requests.smoothed,
            prefix_cache_hit_rate: engine.cache_hit_ratio,
            engine,
            id: self.id.clone(),
            base_url: self.base_url.as_str().trim_end_matches('/').to_owned(),
            health: self.health(),
            lifecycle: self.lifecycle(),
            circuit: circuit.state,
            circuit_open_until_unix_ms: circuit.opened_until_unix_ms,
            circuit_failures: circuit.consecutive_failures,
            circuit_half_open_in_flight: circuit.half_open_in_flight,
            active,
            available: self
                .capacity
                .capacity
                .available()
                .min(self.max_concurrency.saturating_sub(active)),
            max_concurrency: self.max_concurrency,
            weight: self.weight,
            latency_ewma_ms: stats.latency_ewma_ms,
            ttft_ewma_ms: stats.ttft_updated_at.map(|_| stats.ttft_ewma_ms),
            pending_prefill_tokens: workload.prefill_tokens.try_into().unwrap_or(usize::MAX),
            pending_decode_tokens: workload.decode_tokens.try_into().unwrap_or(usize::MAX),
            error_ewma: stats.error_ewma,
            last_error: stats.last_error.clone(),
            last_change_unix_ms: stats.last_change_unix_ms,
            provider: self.provider.kind,
            provider_state: provider.state,
            provider_version: provider.version.clone(),
            provider_generation: self.provider_generation(),
            upstream_running: has_telemetry.then_some(provider.running),
            upstream_waiting: has_telemetry.then_some(provider.waiting),
            kv_cache_usage: provider.kv_cache_usage,
            prefix_cache_queries_total: provider.prefix_cache_queries_total,
            prefix_cache_hits_total: provider.prefix_cache_hits_total,
            preemptions_total: provider.preemptions_total,
            provider_telemetry_updated_unix_ms: provider.telemetry_updated_unix_ms,
            provider_last_error: provider
                .compatibility_error
                .as_ref()
                .or(provider.kv_event_error.as_ref())
                .or(provider.telemetry_error.as_ref())
                .cloned(),
        }
    }
}

#[derive(Debug)]
pub(crate) struct NodeReservation {
    node: Arc<Node>,
    permit: Option<CapacityPermit>,
    suppress_release_hook: bool,
}

impl NodeReservation {
    pub(crate) fn suppress_release_hook(&mut self) {
        self.suppress_release_hook = true;
    }

    pub(crate) fn try_commit(mut self, idle_notify: Arc<Notify>) -> Option<NodeLease> {
        let circuit_ticket = self.node.begin_circuit_request()?;
        let permit = self.permit.take()?;
        Some(NodeLease::new(
            Arc::clone(&self.node),
            permit,
            circuit_ticket,
            idle_notify,
        ))
    }
}

impl Drop for NodeReservation {
    fn drop(&mut self) {
        if let Some(permit) = self.permit.take() {
            drop(permit);
            if !self.suppress_release_hook {
                self.node.notify_capacity_released();
            }
        }
    }
}

#[derive(Debug, Default)]
struct LeaseRuntime {
    workload: Workload,
    dispatched_uncached_prefill: usize,
    dispatched_peer_prefill: usize,
    output_limit: Option<usize>,
    first_token_at: Option<Instant>,
    observed_output_tokens: usize,
    decoding: bool,
}

#[derive(Debug)]
pub struct NodeLease {
    pub(crate) observation: Option<Arc<crate::observability::Observation>>,
    node: Arc<Node>,
    permit: Option<CapacityPermit>,
    circuit_ticket: Option<CircuitTicket>,
    idle_notify: Arc<Notify>,
    runtime: Mutex<LeaseRuntime>,
    generations: AtomicUsize,
}

impl NodeLease {
    fn new(
        node: Arc<Node>,
        permit: CapacityPermit,
        circuit_ticket: CircuitTicket,
        idle_notify: Arc<Notify>,
    ) -> Self {
        Self {
            observation: None,
            node,
            permit: Some(permit),
            circuit_ticket: Some(circuit_ticket),
            idle_notify,
            runtime: Mutex::new(LeaseRuntime::default()),
            generations: AtomicUsize::new(1),
        }
    }

    pub(crate) fn generations(&self) -> usize {
        self.generations.load(Ordering::Relaxed).max(1)
    }

    #[cfg(test)]
    pub(crate) fn assign_workload(
        &self,
        prefill_tokens: usize,
        decode_tokens: usize,
        generations: usize,
    ) {
        self.assign_workload_with_context(
            prefill_tokens,
            decode_tokens,
            prefill_tokens,
            None,
            generations,
        );
    }

    pub(crate) fn assign_workload_with_context(
        &self,
        prefill_tokens: usize,
        decode_tokens: usize,
        prompt_tokens: usize,
        output_limit: Option<usize>,
        generations: usize,
    ) {
        self.generations
            .store(generations.max(1), Ordering::Relaxed);
        let prefill_u128 = prefill_tokens as u128;
        let decode_u128 = decode_tokens as u128;
        let kv_u128 = prompt_tokens as u128;
        let mut own = self.runtime.lock();
        let mut total = self.node.capacity.workload.lock();
        let peer_prefill = total
            .prefill_tokens
            .saturating_sub(own.workload.prefill_tokens);
        total.prefill_tokens = peer_prefill.saturating_add(prefill_u128);
        total.decode_tokens = total
            .decode_tokens
            .saturating_sub(own.workload.decode_tokens)
            .saturating_add(decode_u128);
        total.active_kv_tokens = total
            .active_kv_tokens
            .saturating_sub(own.workload.active_kv_tokens)
            .saturating_add(kv_u128);
        own.workload.prefill_tokens = prefill_u128;
        own.workload.decode_tokens = decode_u128;
        own.workload.active_kv_tokens = kv_u128;
        own.dispatched_uncached_prefill = prefill_tokens;
        own.dispatched_peer_prefill = usize::try_from(peer_prefill).unwrap_or(usize::MAX);
        own.output_limit = output_limit;
    }

    pub fn record_first_token(&self, latency: Duration) {
        let now = Instant::now();
        let (uncached_prefill, peer_prefill) = {
            let mut own = self.runtime.lock();
            let mut total = self.node.capacity.workload.lock();
            total.prefill_tokens = total
                .prefill_tokens
                .saturating_sub(own.workload.prefill_tokens);
            own.workload.prefill_tokens = 0;
            if !own.decoding {
                own.decoding = true;
                own.first_token_at = Some(now);
                total.decoding_requests = total.decoding_requests.saturating_add(1);
            }
            (own.dispatched_uncached_prefill, own.dispatched_peer_prefill)
        };
        let stale_after = self.node.stats_stale_after();
        let mut stats = self.node.engine.stats.lock();
        let sample = latency.as_secs_f64() * 1_000.0;
        if stats
            .ttft_updated_at
            .is_none_or(|updated| updated.elapsed() > stale_after)
        {
            stats.ttft_ewma_ms = sample;
        } else {
            update_ewma(&mut stats.ttft_ewma_ms, sample);
        }
        stats.ttft_updated_at = Some(now);

        if uncached_prefill >= 512 && sample > 0.0 {
            let baseline_step_ms = if stats
                .tpot_updated_at
                .is_some_and(|updated| now.saturating_duration_since(updated) <= stale_after)
            {
                stats.tpot_ewma_ms.min(sample * 0.5)
            } else {
                0.0
            };
            let net_prefill_ms = (sample - baseline_step_ms).max(1.0);
            let denom = (uncached_prefill as f64) + 0.5 * (peer_prefill as f64);
            let rate_sample = (net_prefill_ms / denom).clamp(0.005, 5.0);
            let stats = &mut *stats;
            update_time_decayed_ewma(
                &mut stats.prefill_ms_per_token_ewma,
                &mut stats.prefill_rate_updated_at,
                rate_sample,
                now,
                stale_after,
                PREFILL_RATE_HALF_LIFE_SECS,
            );
        }
    }

    /// Record incremental streaming output progress to keep TPOT and active KV
    /// footprint accurate mid-request (critical for straggler detection and
    /// long chain-of-thought reasoning models).
    pub fn record_decode_progress(&self, delta_tokens: usize, elapsed: Duration) {
        if delta_tokens == 0 {
            return;
        }
        let now = Instant::now();
        let generations = self.generations();
        {
            let mut own = self.runtime.lock();
            let mut total = self.node.capacity.workload.lock();
            own.observed_output_tokens = own.observed_output_tokens.saturating_add(delta_tokens);
            let delta_kv = delta_tokens as u128;
            own.workload.active_kv_tokens = own.workload.active_kv_tokens.saturating_add(delta_kv);
            total.active_kv_tokens = total.active_kv_tokens.saturating_add(delta_kv);

            // Dynamically extend decode reservation when a reasoning/long-output
            // request approaches or exceeds its initial typical-output estimate.
            let observed_u128 = own.observed_output_tokens as u128;
            if observed_u128.saturating_mul(5) >= own.workload.decode_tokens.saturating_mul(4) {
                let step = DECODE_EXTENSION_STEP_TOKENS.saturating_mul(generations as u128);
                let mut next = own
                    .workload
                    .decode_tokens
                    .saturating_add(step)
                    .max(observed_u128);
                if let Some(limit) = own.output_limit {
                    let cap = (limit as u128).saturating_mul(generations as u128);
                    next = next.min(cap).max(observed_u128);
                }
                let added = next.saturating_sub(own.workload.decode_tokens);
                if added > 0 {
                    own.workload.decode_tokens = next;
                    total.decode_tokens = total.decode_tokens.saturating_add(added);
                }
            }
        }
        let elapsed_ms = elapsed.as_secs_f64() * 1_000.0;
        if elapsed_ms > 0.0 {
            let tpot_sample = (elapsed_ms / delta_tokens as f64).clamp(1.0, 2_000.0);
            let active_now = self.node.scheduling_load().max(1) as f64;
            let base_sample = tpot_sample / (1.0 + 0.18 * active_now);
            let stale_after = self.node.stats_stale_after();
            let mut stats_guard = self.node.engine.stats.lock();
            let stats = &mut *stats_guard;
            let mut base_ts = stats.tpot_updated_at;
            update_time_decayed_ewma(
                &mut stats.base_tpot_ewma_ms,
                &mut base_ts,
                base_sample,
                now,
                stale_after,
                TPOT_HALF_LIFE_SECS,
            );
            update_time_decayed_ewma(
                &mut stats.tpot_ewma_ms,
                &mut stats.tpot_updated_at,
                tpot_sample,
                now,
                stale_after,
                TPOT_HALF_LIFE_SECS,
            );
        }
    }

    pub fn record_output_tokens(&self, tokens: usize) {
        let now = Instant::now();
        let stale_after = self.node.stats_stale_after();
        let (first_token_at, had_progress) = {
            let own = self.runtime.lock();
            (own.first_token_at, own.observed_output_tokens > 0)
        };
        let mut stats = self.node.engine.stats.lock();
        let per_generation = tokens.div_ceil(self.generations.load(Ordering::Relaxed)) as f64;
        if stats
            .output_updated_at
            .is_none_or(|updated| updated.elapsed() > stale_after)
        {
            stats.output_tokens_ewma = per_generation;
        } else {
            update_ewma(&mut stats.output_tokens_ewma, per_generation);
        }
        stats.output_updated_at = Some(now);

        if !had_progress
            && tokens > 1
            && let Some(first_at) = first_token_at
        {
            let decode_ms = now.saturating_duration_since(first_at).as_secs_f64() * 1_000.0;
            if decode_ms > 0.0 {
                let tpot_sample = (decode_ms / (tokens - 1) as f64).clamp(1.0, 2_000.0);
                let active_now = self.node.scheduling_load().max(1) as f64;
                let base_sample = tpot_sample / (1.0 + 0.18 * active_now);
                let stats = &mut *stats;
                let mut base_ts = stats.tpot_updated_at;
                update_time_decayed_ewma(
                    &mut stats.base_tpot_ewma_ms,
                    &mut base_ts,
                    base_sample,
                    now,
                    stale_after,
                    TPOT_HALF_LIFE_SECS,
                );
                update_time_decayed_ewma(
                    &mut stats.tpot_ewma_ms,
                    &mut stats.tpot_updated_at,
                    tpot_sample,
                    now,
                    stale_after,
                    TPOT_HALF_LIFE_SECS,
                );
            }
        }
    }
    pub fn node(&self) -> &Arc<Node> {
        &self.node
    }

    pub fn record_success(&self, latency: Duration) {
        self.node
            .record_request_success_with_ticket(latency, self.circuit_ticket);
    }

    pub fn record_failure(&self, message: impl Into<String>, health: &HealthConfig) {
        self.node
            .record_passive_failure_with_ticket(message, health, self.circuit_ticket);
    }

    pub fn record_overload(&self) {
        self.node.record_overload();
    }
}

impl Drop for NodeLease {
    fn drop(&mut self) {
        let own = self.runtime.get_mut();
        {
            let mut total = self.node.capacity.workload.lock();
            total.prefill_tokens = total
                .prefill_tokens
                .saturating_sub(own.workload.prefill_tokens);
            total.decode_tokens = total
                .decode_tokens
                .saturating_sub(own.workload.decode_tokens);
            total.active_kv_tokens = total
                .active_kv_tokens
                .saturating_sub(own.workload.active_kv_tokens);
            if own.decoding {
                total.decoding_requests = total.decoding_requests.saturating_sub(1);
            }
        }
        self.node.capacity.active.fetch_sub(1, Ordering::AcqRel);
        let half_open_released = self
            .circuit_ticket
            .take()
            .is_some_and(|ticket| self.node.release_circuit_ticket(ticket));
        drop(self.permit.take());
        self.idle_notify.notify_waiters();
        if half_open_released {
            self.node.notify_state_change();
        }
        self.node.notify_capacity_released();
    }
}

fn update_time_decayed_ewma(
    current: &mut f64,
    updated_at: &mut Option<Instant>,
    sample: f64,
    now: Instant,
    stale_after: Duration,
    half_life_secs: f64,
) {
    match *updated_at {
        Some(prev) if now.saturating_duration_since(prev) <= stale_after && *current > 0.0 => {
            let dt = now.saturating_duration_since(prev).as_secs_f64();
            let decay = (-dt * std::f64::consts::LN_2 / half_life_secs.max(0.1)).exp();
            let alpha = (1.0 - decay).clamp(0.18, 0.75);
            *current = alpha.mul_add(sample, (1.0 - alpha) * *current);
        }
        _ => {
            *current = sample;
        }
    }
    *updated_at = Some(now);
}

fn update_ewma(current: &mut f64, sample: f64) {
    *current = if *current == 0.0 {
        sample
    } else {
        ewma(*current, sample)
    };
}

fn ewma(current: f64, sample: f64) -> f64 {
    EWMA_ALPHA.mul_add(sample, (1.0 - EWMA_ALPHA) * current)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn large_work_reservations_release_without_erasing_other_leases() {
        let node = Node::from_config(&NodeConfig {
            id: "work".to_owned(),
            base_url: "http://work.invalid/v1".to_owned(),
            max_concurrency: 2,
            ..NodeConfig::default()
        })
        .unwrap();
        let large = node.try_acquire(Arc::new(Notify::new())).unwrap();
        let small = node.try_acquire(Arc::new(Notify::new())).unwrap();
        large.assign_workload(usize::MAX, usize::MAX, 1);
        small.assign_workload(10, 20, 1);
        assert_eq!(node.snapshot().pending_prefill_tokens, usize::MAX);
        drop(large);
        assert_eq!(node.snapshot().pending_prefill_tokens, 10);
        assert_eq!(node.snapshot().pending_decode_tokens, 20);
        drop(small);
        assert_eq!(node.snapshot().pending_prefill_tokens, 0);
        assert_eq!(node.snapshot().pending_decode_tokens, 0);
    }

    #[test]
    fn prefix_cache_hit_ratio_handles_zero_queries() {
        assert_eq!(
            prefix_cache_hit_rate(Some(625.0), Some(1000.0)),
            Some(0.625)
        );
        assert_eq!(prefix_cache_hit_rate(Some(0.0), Some(0.0)), None);
    }

    fn config() -> NodeConfig {
        NodeConfig {
            id: "node-a".to_owned(),
            base_url: "http://localhost:8000/v1".to_owned(),
            models: HashMap::from([
                ("public".to_owned(), "internal".to_owned()),
                ("same".to_owned(), "*".to_owned()),
            ]),
            max_concurrency: 2,
            ..NodeConfig::default()
        }
    }

    #[test]
    fn maps_models_and_builds_urls() {
        let node = Node::from_config(&config()).unwrap();
        assert_eq!(
            node.upstream_model(Some("public")),
            Some(Some("internal".to_owned()))
        );
        assert_eq!(
            node.upstream_model(Some("same")),
            Some(Some("same".to_owned()))
        );
        assert_eq!(
            node.upstream_url("chat/completions", Some("a=b"))
                .unwrap()
                .as_str(),
            "http://localhost:8000/v1/chat/completions?a=b"
        );
    }

    #[test]
    fn enforces_hard_concurrency_limit() {
        let node = Node::from_config(&config()).unwrap();
        let notify = Arc::new(Notify::new());
        let first = node.try_acquire(Arc::clone(&notify)).unwrap();
        let second = node.try_acquire(Arc::clone(&notify)).unwrap();
        assert!(node.try_acquire(notify).is_none());
        drop(first);
        assert_eq!(node.active(), 1);
        drop(second);
    }

    #[tokio::test]
    async fn retiring_a_busy_node_cancels_queued_reservations_without_waiting_for_leases() {
        let node = Node::from_config(&config()).unwrap();
        let notify = Arc::new(Notify::new());
        let first = node.try_acquire(Arc::clone(&notify)).unwrap();
        let second = node.try_acquire(notify).unwrap();
        let waiting = Arc::clone(&node).reserve();
        tokio::pin!(waiting);
        assert!(matches!(
            futures_util::poll!(&mut waiting),
            std::task::Poll::Pending
        ));
        node.retire();
        assert!(
            tokio::time::timeout(Duration::from_secs(1), waiting)
                .await
                .unwrap()
                .is_none()
        );
        assert_eq!(node.active(), 2);
        assert!(Arc::clone(&node).reserve().await.is_none());
        drop((first, second));
        assert_eq!(node.active(), 0);
        assert_eq!(node.snapshot().available, 2);
    }

    #[test]
    fn unhealthy_recovery_requires_a_fresh_probe_success_streak() {
        let node = Node::from_config(&config()).unwrap();
        let health = HealthConfig {
            healthy_threshold: 2,
            passive_failure_threshold: 1,
            ..HealthConfig::default()
        };

        node.record_probe_success(&health);
        for _ in 0..5 {
            node.record_probe_success(&health);
        }
        node.record_passive_failure("generation failed", &health);
        assert_eq!(node.health(), HealthState::Unhealthy);

        node.record_probe_success(&health);
        assert_eq!(node.health(), HealthState::Unhealthy);
        assert_eq!(
            node.snapshot().last_error.as_deref(),
            Some("generation failed")
        );

        node.record_probe_success(&health);
        assert_eq!(node.health(), HealthState::Healthy);
        assert!(node.snapshot().last_error.is_none());
    }

    #[tokio::test]
    async fn circuit_opens_and_allows_one_half_open_probe() {
        let node = Node::from_config_with_policies(
            &config(),
            true,
            CircuitBreakerConfig {
                failure_threshold: 2,
                open_ms: 10,
                half_open_max_requests: 1,
                half_open_success_threshold: 1,
            },
        )
        .unwrap();
        let health = HealthConfig {
            passive_failure_threshold: 100,
            ..HealthConfig::default()
        };
        node.record_probe_success(&health);
        let notify = Arc::new(Notify::new());

        let first = node.try_acquire(Arc::clone(&notify)).unwrap();
        first.record_failure("first", &health);
        drop(first);
        assert_eq!(node.circuit_state(), CircuitState::Closed);

        let second = node.try_acquire(Arc::clone(&notify)).unwrap();
        second.record_failure("second", &health);
        drop(second);
        assert_eq!(node.circuit_state(), CircuitState::Open);
        assert!(node.try_acquire(Arc::clone(&notify)).is_none());

        tokio::time::sleep(Duration::from_millis(15)).await;
        let probe = node.try_acquire(Arc::clone(&notify)).unwrap();
        assert_eq!(node.circuit_state(), CircuitState::HalfOpen);
        assert!(node.try_acquire(notify).is_none());
        probe.record_success(Duration::from_millis(1));
        drop(probe);
        assert_eq!(node.circuit_state(), CircuitState::Closed);
    }
}
