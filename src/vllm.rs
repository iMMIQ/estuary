use std::{
    collections::HashMap,
    sync::Arc,
    time::{Duration, Instant},
};

use anyhow::{Result, bail};
use bytes::{Bytes, BytesMut};
use futures_util::StreamExt;
use parking_lot::Mutex;
use reqwest::Client;
use serde_json::Value as JsonValue;
use tokio::{sync::watch, task::JoinHandle, time::MissedTickBehavior};
use tracing::{debug, warn};

use crate::{
    config::ProviderKind,
    node::{HealthState, Node, ProviderState},
    scheduler::Scheduler,
};

mod monitor;
use monitor::run_node_monitor;
mod tokenization;
use tokenization::{
    TokenizationCache, pretokenized_completion, request_tokenization, tokenization_route_and_key,
};
mod kv_events;
use kv_events::run_event_supervisor;
pub use monitor::preflight_vllm;

const MAX_MANAGEMENT_BODY_BYTES: usize = 8 * 1024 * 1024;
const VERSION_RECHECK_TICKS: u64 = 30;
const KV_HEALTH_POLL_MAX: Duration = Duration::from_millis(250);
const TASK_STABLE_UPTIME: Duration = Duration::from_secs(60);
const TASK_MAX_BACKOFF: Duration = Duration::from_secs(30);
const MAX_TOKENIZATION_CACHE_BYTES: usize = 128 * 1024 * 1024;
const TOKENIZATION_CACHE_ENTRY_OVERHEAD: usize = 128;
/// Cap speculative routing `/render` wait time so a stalled upstream tokenizer
/// cannot inflate TTFT P95; falls back cleanly to approximate prefix routing.
const ROUTING_TOKENIZE_MAX_TIMEOUT_MS: u64 = 150;
const TOKENIZE_COOLDOWN_FAILURES: u32 = 3;
const TOKENIZE_COOLDOWN_DURATION: Duration = Duration::from_secs(5);

#[derive(Debug, thiserror::Error)]
#[error("vLLM upstream is unhealthy; full KV replay is required")]
struct KvUpstreamUnhealthy;

type InflightTokenization = watch::Sender<Option<Option<Arc<[u64]>>>>;

#[derive(Clone, Copy, Debug, Default)]
struct NodeTokenizeHealth {
    consecutive_failures: u32,
    cooldown_until: Option<Instant>,
    ewma_ms: f64,
}

struct InflightGuard<'a> {
    inflight: &'a Mutex<HashMap<[u8; 32], InflightTokenization>>,
    key: [u8; 32],
    sender: Option<InflightTokenization>,
}

impl InflightGuard<'_> {
    fn complete(mut self, tokens: Option<Arc<[u64]>>) {
        self.inflight.lock().remove(&self.key);
        if let Some(sender) = self.sender.take() {
            let _ = sender.send(Some(tokens));
        }
    }
}

impl Drop for InflightGuard<'_> {
    fn drop(&mut self) {
        if let Some(sender) = self.sender.take() {
            self.inflight.lock().remove(&self.key);
            let _ = sender.send(Some(None));
        }
    }
}

#[derive(Debug)]
pub struct VllmManager {
    scheduler: Arc<Scheduler>,
    token_cache: Mutex<TokenizationCache>,
    inflight: Mutex<HashMap<[u8; 32], InflightTokenization>>,
    tokenize_health: Mutex<HashMap<String, NodeTokenizeHealth>>,
}

#[derive(Debug)]
pub struct RoutingTokenization {
    pub tokens: Option<Arc<[u64]>>,
    pub node_ids: Option<Vec<String>>,
    pub outcome: &'static str,
    pub elapsed: Duration,
}

impl RoutingTokenization {
    fn new(tokens: Option<Arc<[u64]>>, outcome: &'static str, started: Instant) -> Self {
        Self {
            tokens,
            node_ids: None,
            outcome,
            elapsed: started.elapsed(),
        }
    }
}

#[derive(Debug)]
struct ManagedNodeTasks {
    node: Arc<Node>,
    shutdown: watch::Sender<bool>,
    handles: Vec<JoinHandle<()>>,
    started_at: Instant,
}

#[derive(Debug)]
struct TaskRestart {
    instance_id: u64,
    failures: u32,
    not_before: Instant,
}

impl VllmManager {
    pub fn new(scheduler: Arc<Scheduler>) -> Arc<Self> {
        let cache_entries = scheduler
            .nodes()
            .iter()
            .filter(|node| node.provider().kind.has_telemetry())
            .map(|node| node.provider().tokenize_cache_entries)
            .max()
            .unwrap_or(1);
        Arc::new(Self {
            scheduler,
            token_cache: Mutex::new(TokenizationCache::new(cache_entries)),
            inflight: Mutex::new(HashMap::new()),
            tokenize_health: Mutex::new(HashMap::new()),
        })
    }

    pub async fn run(self: Arc<Self>, client: Client, mut shutdown: watch::Receiver<bool>) {
        let mut tasks = HashMap::<String, ManagedNodeTasks>::new();
        let mut restarts = HashMap::<String, TaskRestart>::new();
        let mut interval = tokio::time::interval(Duration::from_millis(100));
        interval.set_missed_tick_behavior(MissedTickBehavior::Skip);
        loop {
            tokio::select! {
                changed = shutdown.changed() => {
                    if changed.is_err() || *shutdown.borrow() {
                        break;
                    }
                }
                _ = interval.tick() => self.reconcile_tasks(&client, &mut tasks, &mut restarts).await,
            }
        }
        for (_, task) in tasks {
            stop_managed_tasks(task).await;
        }
    }

    async fn reconcile_tasks(
        &self,
        client: &Client,
        tasks: &mut HashMap<String, ManagedNodeTasks>,
        restarts: &mut HashMap<String, TaskRestart>,
    ) {
        let nodes = self
            .scheduler
            .nodes()
            .into_iter()
            .filter(|node| node.provider().kind.has_telemetry())
            .map(|node| (node.id().to_owned(), node))
            .collect::<HashMap<_, _>>();
        let stale = tasks
            .iter()
            .filter_map(|(id, task)| {
                nodes
                    .get(id)
                    .is_none_or(|node| !Arc::ptr_eq(node, &task.node))
                    .then_some(id.clone())
            })
            .collect::<Vec<_>>();
        for id in stale {
            if let Some(task) = tasks.remove(&id) {
                stop_managed_tasks(task).await;
            }
            restarts.remove(&id);
        }
        let failed = tasks
            .iter()
            .filter(|(_, task)| task.handles.iter().any(JoinHandle::is_finished))
            .map(|(id, _)| id.clone())
            .collect::<Vec<_>>();
        for id in failed {
            if let Some(task) = tasks.remove(&id) {
                let instance_id = task.node.instance_id();
                warn!(
                    node = id,
                    "vLLM provider task exited unexpectedly; restarting node monitors"
                );
                stop_managed_tasks(task).await;
                let restart = restarts.entry(id).or_insert(TaskRestart {
                    instance_id,
                    failures: 0,
                    not_before: Instant::now(),
                });
                if restart.instance_id != instance_id {
                    restart.instance_id = instance_id;
                    restart.failures = 0;
                }
                restart.failures = restart.failures.saturating_add(1);
                restart.not_before = Instant::now() + task_restart_delay(restart.failures);
            }
        }
        for (id, node) in nodes {
            if let Some(task) = tasks.get(&id) {
                if task.started_at.elapsed() >= TASK_STABLE_UPTIME {
                    restarts.remove(&id);
                }
                continue;
            }
            if let Some(restart) = restarts.get(&id)
                && restart.instance_id == node.instance_id()
                && Instant::now() < restart.not_before
            {
                continue;
            }
            self.token_cache
                .lock()
                .raise_capacity(node.provider().tokenize_cache_entries);
            tasks.insert(id, self.spawn_node_tasks(client.clone(), node));
        }
    }

    fn spawn_node_tasks(&self, client: Client, node: Arc<Node>) -> ManagedNodeTasks {
        let (shutdown, receiver) = watch::channel(false);
        let exact_cache = Arc::clone(self.scheduler.exact_cache_directory());
        let prefix = Arc::clone(self.scheduler.prefix_directory());
        let mut handles = vec![tokio::spawn(run_node_monitor(
            client,
            Arc::clone(&node),
            Arc::clone(&exact_cache),
            Arc::clone(&prefix),
            self.scheduler.state_notifier(),
            receiver.clone(),
        ))];
        if node.provider().kind == ProviderKind::Vllm
            && let Some(config) = node.provider().kv_events.clone()
        {
            let event_node = Arc::clone(&node);
            handles.push(tokio::spawn(async move {
                run_event_supervisor(event_node, exact_cache, prefix, config, receiver).await;
            }));
        }
        ManagedNodeTasks {
            node,
            shutdown,
            handles,
            started_at: Instant::now(),
        }
    }

    /// Tokenize the final upstream payload after client protocol conversion.
    #[allow(clippy::too_many_lines)]
    pub async fn tokenize_for_routing(
        &self,
        client: &Client,
        endpoint: &str,
        public_model: &str,
        body: &JsonValue,
        allow_remote: bool,
    ) -> RoutingTokenization {
        let started = Instant::now();
        if body.get("cache_salt").is_some_and(|value| !value.is_null()) {
            return RoutingTokenization::new(None, "cache_salt", started);
        }
        if endpoint == "completions"
            && let Some(tokens) = pretokenized_completion(body)
        {
            return RoutingTokenization::new(Some(tokens.into()), "pretokenized", started);
        }
        if !matches!(endpoint, "chat/completions" | "completions") {
            return RoutingTokenization::new(None, "unsupported", started);
        }
        if !allow_remote {
            return RoutingTokenization::new(None, "prefix_gate", started);
        }

        let mut candidates = self
            .scheduler
            .nodes()
            .into_iter()
            .filter_map(|node| {
                let upstream_model = (node.provider().kind == ProviderKind::Vllm
                    && node.provider_state() == ProviderState::Ready
                    && node.is_routable())
                .then(|| node.upstream_model(Some(public_model)).flatten())??;
                Some((node, upstream_model))
            })
            .collect::<Vec<_>>();
        let exact_cache = self.scheduler.exact_cache_directory();
        let has_exact_blocks = candidates.iter().any(|(node, _)| {
            let snapshot = exact_cache.snapshot(node.id());
            snapshot.authoritative && snapshot.blocks > 0
        });
        if !has_exact_blocks {
            return RoutingTokenization::new(None, "directory_unavailable", started);
        }

        // Prefer healthy, non-straggler, non-cooled-down nodes for `/render`
        // rather than blindly picking the lowest-load node (which PSKS may have
        // drained precisely because it is degraded or a straggler).
        let now = Instant::now();
        let health_map = self.tokenize_health.lock().clone();
        let stale_after = Duration::from_secs(60);
        candidates.sort_by(|(left, _), (right, _)| {
            let rank = |n: &Node| {
                let h = match n.health() {
                    HealthState::Healthy => 0u8,
                    HealthState::Starting => 1,
                    HealthState::Degraded => 2,
                    HealthState::Unhealthy => 3,
                };
                let tok = health_map.get(n.id()).copied().unwrap_or_default();
                let cooled_down = u8::from(tok.cooldown_until.is_some_and(|until| until > now));
                let phys = n.physics_stats(stale_after);
                let impaired =
                    u8::from(phys.error_ewma_decayed >= 0.1 || phys.overload_backoff > 0.0);
                // Quantize base TPOT in 20ms buckets so normal jitter doesn't
                // disturb load balancing, while 4x stragglers sort behind healthy peers.
                #[allow(clippy::cast_possible_truncation, clippy::cast_sign_loss)]
                let speed_bucket = phys
                    .base_tpot_ewma_ms
                    .map_or(0u32, |ms| (ms / 20.0).floor() as u32);
                #[allow(clippy::cast_possible_truncation, clippy::cast_sign_loss)]
                let tok_bucket = (tok.ewma_ms / 15.0).floor() as u32;
                (
                    cooled_down,
                    h,
                    impaired,
                    speed_bucket,
                    tok_bucket,
                    n.scheduling_load(),
                )
            };
            rank(left)
                .cmp(&rank(right))
                .then_with(|| left.id().cmp(right.id()))
        });

        let (node, upstream_model) = &candidates[0];
        let Some((path, key)) = tokenization_route_and_key(
            endpoint,
            body,
            &node.provider().tokenize_path,
            public_model,
            upstream_model,
            node.provider_generation(),
        ) else {
            return RoutingTokenization::new(None, "unsupported_payload", started);
        };
        let node_ids = candidates
            .iter()
            .map(|(node, _)| node.id().to_owned())
            .collect::<Vec<_>>();
        if let Some(tokens) = self.token_cache.lock().get(&key) {
            let mut result = RoutingTokenization::new(Some(tokens), "cache_hit", started);
            result.node_ids = Some(node_ids);
            return result;
        }
        // If even the best candidate is currently in tokenization failure cooldown,
        // skip the remote RPC and let approximate prefix routing proceed immediately.
        if health_map
            .get(node.id())
            .and_then(|entry| entry.cooldown_until)
            .is_some_and(|until| until > now)
        {
            return RoutingTokenization::new(None, "cooldown", started);
        }
        self.coalesce_tokenization(
            client,
            node,
            key,
            endpoint,
            path,
            body,
            upstream_model,
            node_ids,
            started,
        )
        .await
    }

    fn record_tokenize_success(&self, node_id: &str, elapsed: Duration) {
        let sample_ms = elapsed.as_secs_f64() * 1_000.0;
        let mut map = self.tokenize_health.lock();
        let entry = map.entry(node_id.to_owned()).or_default();
        entry.consecutive_failures = 0;
        entry.cooldown_until = None;
        entry.ewma_ms = if entry.ewma_ms <= 0.0 {
            sample_ms
        } else {
            0.25 * sample_ms + 0.75 * entry.ewma_ms
        };
    }

    fn record_tokenize_failure(&self, node_id: &str) {
        let mut map = self.tokenize_health.lock();
        let entry = map.entry(node_id.to_owned()).or_default();
        entry.consecutive_failures = entry.consecutive_failures.saturating_add(1);
        if entry.consecutive_failures >= TOKENIZE_COOLDOWN_FAILURES {
            entry.cooldown_until = Some(Instant::now() + TOKENIZE_COOLDOWN_DURATION);
        }
    }

    #[allow(clippy::too_many_arguments)]
    async fn coalesce_tokenization(
        &self,
        client: &Client,
        node: &Node,
        key: [u8; 32],
        endpoint: &str,
        path: &str,
        body: &JsonValue,
        upstream_model: &str,
        node_ids: Vec<String>,
        started: Instant,
    ) -> RoutingTokenization {
        // Singleflight: coalesce concurrent tokenization requests for the same
        // pool-scoped prompt key so cold bursts do not stampede upstream /render.
        let (guard, mut follower) = {
            let mut inflight = self.inflight.lock();
            if let Some(existing) = inflight.get(&key) {
                (None, Some(existing.subscribe()))
            } else {
                let (sender, _) = watch::channel(None);
                inflight.insert(key, sender.clone());
                (
                    Some(InflightGuard {
                        inflight: &self.inflight,
                        key,
                        sender: Some(sender),
                    }),
                    None,
                )
            }
        };
        let timeout = Duration::from_millis(
            node.provider()
                .request_timeout_ms
                .min(ROUTING_TOKENIZE_MAX_TIMEOUT_MS),
        );
        if let Some(mut rx) = follower.take() {
            let waited = tokio::time::timeout(timeout, async {
                rx.wait_for(Option::is_some)
                    .await
                    .ok()
                    .and_then(|value| value.clone())
            })
            .await;
            return match waited {
                Ok(Some(Some(tokens))) => {
                    let mut result = RoutingTokenization::new(Some(tokens), "cache_hit", started);
                    result.node_ids = Some(node_ids);
                    result
                }
                Ok(_) => RoutingTokenization::new(None, "upstream_error", started),
                Err(_) => RoutingTokenization::new(None, "deadline", started),
            };
        }
        let guard = guard.expect("leader always owns inflight guard");
        match tokio::time::timeout(
            timeout,
            request_tokenization(client, node, endpoint, path, body, upstream_model),
        )
        .await
        {
            Ok(Ok(tokens)) if !node.is_retired() => {
                self.record_tokenize_success(node.id(), started.elapsed());
                self.token_cache.lock().insert(key, Arc::clone(&tokens));
                guard.complete(Some(Arc::clone(&tokens)));
                let mut result =
                    RoutingTokenization::new(Some(tokens), "upstream_success", started);
                result.node_ids = Some(node_ids);
                result
            }
            Ok(Ok(_)) => {
                guard.complete(None);
                RoutingTokenization::new(None, "node_retired", started)
            }
            Ok(Err(error)) => {
                self.record_tokenize_failure(node.id());
                guard.complete(None);
                debug!(node = node.id(), error = %error, "vLLM tokenization failed");
                RoutingTokenization::new(None, "upstream_error", started)
            }
            Err(_) => {
                self.record_tokenize_failure(node.id());
                guard.complete(None);
                debug!(
                    node = node.id(),
                    "vLLM tokenization exceeded its total deadline"
                );
                RoutingTokenization::new(None, "deadline", started)
            }
        }
    }
}

fn task_restart_delay(failures: u32) -> Duration {
    let exponent = failures.saturating_sub(1).min(5);
    Duration::from_secs(1_u64 << exponent).min(TASK_MAX_BACKOFF)
}

async fn stop_managed_tasks(task: ManagedNodeTasks) {
    let _ = task.shutdown.send(true);
    for handle in task.handles {
        if let Err(error) = handle.await {
            warn!(error = %error, "vLLM provider task failed");
        }
    }
}

async fn read_bounded_response(response: reqwest::Response, name: &str) -> Result<Bytes> {
    let mut stream = response.bytes_stream();
    let mut body = BytesMut::new();
    while let Some(chunk) = stream.next().await {
        let chunk = chunk?;
        if body.len().saturating_add(chunk.len()) > MAX_MANAGEMENT_BODY_BYTES {
            bail!("{name} is too large");
        }
        body.extend_from_slice(&chunk);
    }
    Ok(body.freeze())
}

#[cfg(test)]
mod tests;
