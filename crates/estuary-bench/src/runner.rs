//! Discrete-event simulation driver combining virtual-time `estuary::Scheduler`,
//! simulated vLLM workers, delayed telemetry & ZMQ KV events, fault injection,
//! and semi-open multi-turn session execution.

use std::{
    cmp::{Ordering, Reverse},
    collections::{BinaryHeap, HashMap, HashSet, VecDeque},
    num::NonZeroUsize,
    sync::Arc,
    time::{Duration, Instant as WallInstant},
};

use anyhow::Result;
use estuary::{
    config::{CircuitBreakerConfig, HealthConfig, NodeConfig, ProviderConfig, ProviderKind},
    error::GatewayError,
    kv_cache::CacheMutation,
    node::{HealthState, Node, NodeLease},
    prefix::PrefixInput,
    sim_clock::SimClockGuard,
};
use lru::LruCache;
use tokio::{sync::mpsc, task::JoinHandle};

use crate::{
    engine::{EngineRequest, SimVllmNode},
    metrics::{ReportInputs, RequestOutcome, RequestStatus, RunReport, summarize_run},
    policies::{PolicyKind, PolicyRouter, RoutedLease},
    rng::SimRng,
    trace::{FaultAction, FaultEvent, ScenarioSpec, WorkloadItem},
};

const MONITOR_INTERVAL_US: u64 = 1_000_000;
const HEALTH_INTERVAL_US: u64 = 5_000_000;
const KV_EVENT_DELAY_US: u64 = 2_000;
const COLD_TOKENIZE_DELAY_US: u64 = 4_000;
const TOKENIZE_LRU_CAPACITY: usize = 4_096;
const ACQUIRE_TICK_STEP_US: u64 = 10_000;

/// Options controlling simulation execution.
#[derive(Clone, Copy, Debug)]
pub struct SimulationOptions {
    pub seed: u64,
    pub retry_max_attempts: usize,
    pub ttft_slo_override_ms: Option<f64>,
    pub tpot_slo_override_ms: Option<f64>,
    pub client_timeout_override_ms: Option<u64>,
    pub rate_scale: f64,
}

impl Default for SimulationOptions {
    fn default() -> Self {
        Self {
            seed: 42,
            retry_max_attempts: 1,
            ttft_slo_override_ms: None,
            tpot_slo_override_ms: None,
            client_timeout_override_ms: None,
            rate_scale: 1.0,
        }
    }
}

struct SimEvent {
    at_us: u64,
    seq: u64,
    kind: EventKind,
}

impl PartialEq for SimEvent {
    fn eq(&self, other: &Self) -> bool {
        self.at_us == other.at_us && self.seq == other.seq
    }
}

impl Eq for SimEvent {}

impl PartialOrd for SimEvent {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for SimEvent {
    fn cmp(&self, other: &Self) -> Ordering {
        self.at_us
            .cmp(&other.at_us)
            .then_with(|| self.seq.cmp(&other.seq))
    }
}

enum EventKind {
    RequestArrive(WorkloadItem),
    TokenizeComplete {
        item: WorkloadItem,
        prefix_input: PrefixInput,
    },
    NodeStep {
        node_idx: usize,
        expected_step_us: u64,
    },
    MetricsScrape,
    HealthProbe,
    KvEventDeliver {
        node_idx: usize,
        mutations: Vec<CacheMutation>,
    },
    ClientTimeout {
        req_id: u64,
    },
    Fault(FaultEvent),
}

struct AcquireMessage {
    req_id: u64,
    item: WorkloadItem,
    prefix_input: PrefixInput,
    attempt: usize,
    excluded: HashSet<String>,
    result: Result<RoutedLease, GatewayError>,
}

struct InFlightRequest {
    item: WorkloadItem,
    prefix_input: PrefixInput,
    node_idx: usize,
    node_id: String,
    lease: NodeLease,
    admitted_us: u64,
    first_token_us: Option<u64>,
    last_progress_us: u64,
    cached_tokens: usize,
}

/// Run a single deterministic discrete-event simulation of `scenario` under
/// `policy` using a virtual-time Tokio runtime and `estuary`'s real scheduler.
pub fn run_simulation(
    scenario: &ScenarioSpec,
    policy: PolicyKind,
    options: SimulationOptions,
) -> Result<RunReport> {
    let wall_started = WallInstant::now();
    let clock = SimClockGuard::start();
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .start_paused(true)
        .build()?;
    let report = runtime.block_on(run_simulation_async(
        scenario,
        policy,
        options,
        &clock,
        wall_started,
    ));
    drop(runtime);
    drop(clock);
    report
}

#[allow(clippy::too_many_lines)]
async fn run_simulation_async(
    scenario: &ScenarioSpec,
    policy: PolicyKind,
    options: SimulationOptions,
    clock: &SimClockGuard,
    wall_started: WallInstant,
) -> Result<RunReport> {
    let health_config = HealthConfig {
        route_while_starting: true,
        ..HealthConfig::default()
    };
    let circuit_config = CircuitBreakerConfig::default();

    let mut estuary_nodes = Vec::with_capacity(scenario.nodes.len());
    let mut sim_nodes = Vec::with_capacity(scenario.nodes.len());
    let mut node_index_by_id = HashMap::with_capacity(scenario.nodes.len());
    let mut node_weights = Vec::with_capacity(scenario.nodes.len());

    for (idx, spec) in scenario.nodes.iter().enumerate() {
        let mut provider = ProviderConfig {
            kind: ProviderKind::Vllm,
            monitor_interval_ms: 1_000,
            telemetry_stale_ms: 5_000,
            waiting_threshold: spec.waiting_threshold,
            ..ProviderConfig::default()
        };
        if policy.uses_exact_kv() {
            provider.kv_events = Some(estuary::config::VllmKvEventsConfig::default());
        }
        let node_cfg = NodeConfig {
            id: spec.id.clone(),
            base_url: format!("http://{}.sim/v1", spec.id),
            models: HashMap::from([("bench".to_owned(), "bench".to_owned())]),
            max_concurrency: spec.max_concurrency,
            weight: spec.weight,
            provider,
            ..NodeConfig::default()
        };
        let node = Node::from_config_with_policies(&node_cfg, true, circuit_config.clone())?;
        node.record_vllm_ready("0.30.0".to_owned());
        node.record_probe_success(&health_config);
        node.record_vllm_telemetry(0, 0, Some(0.0));
        estuary_nodes.push(node);
        sim_nodes.push(SimVllmNode::new(spec.id.clone(), spec.hardware));
        node_index_by_id.insert(spec.id.clone(), idx);
        node_weights.push((spec.id.clone(), spec.weight));
    }

    let router = PolicyRouter::new(policy, estuary_nodes.clone(), options.seed);
    if policy.uses_exact_kv() {
        for node in &estuary_nodes {
            router.scheduler().exact_cache_directory().apply_owned(
                node.id(),
                node.instance_id(),
                vec![CacheMutation::Clear],
            )?;
        }
    }

    let prefix_config = policy.routing_config().prefix;
    let mut rng = SimRng::seeded(options.seed ^ 0x1357_9bdf_2468_ace0);
    let mut tokenize_lru =
        LruCache::<[u8; 32], ()>::new(NonZeroUsize::new(TOKENIZE_LRU_CAPACITY).expect("non-zero"));
    let mut remote_tokenizations = 0usize;
    let mut tokenization_hits = 0usize;

    let mut queue = BinaryHeap::<Reverse<SimEvent>>::new();
    let mut next_seq = 0_u64;

    let mut session_followups = scenario.session_followups.clone();
    let total_expected = scenario.total_requests();
    let client_timeout_us = options
        .client_timeout_override_ms
        .unwrap_or(scenario.client_timeout_ms)
        .saturating_mul(1_000);

    for item in &scenario.initial_requests {
        push_event(
            &mut queue,
            &mut next_seq,
            item.arrival_us,
            EventKind::RequestArrive(item.clone()),
        );
    }
    for fault in &scenario.faults {
        push_event(
            &mut queue,
            &mut next_seq,
            fault.at_us,
            EventKind::Fault(fault.clone()),
        );
    }
    push_event(
        &mut queue,
        &mut next_seq,
        MONITOR_INTERVAL_US,
        EventKind::MetricsScrape,
    );
    push_event(
        &mut queue,
        &mut next_seq,
        HEALTH_INTERVAL_US,
        EventKind::HealthProbe,
    );

    let max_arrival_us = scenario
        .initial_requests
        .iter()
        .map(|item| item.arrival_us)
        .max()
        .unwrap_or(0);
    // Generous simulation horizon so multi-turn chains finish while preventing any infinite loop.
    let horizon_us = max_arrival_us.saturating_add(600_000_000);

    let (dispatch_tx, mut dispatch_rx) = mpsc::unbounded_channel::<AcquireMessage>();
    let mut pending_acquires: HashMap<u64, (WorkloadItem, JoinHandle<()>)> = HashMap::new();
    let mut in_flight: HashMap<u64, InFlightRequest> = HashMap::new();
    let mut completed_ids: HashSet<u64> = HashSet::with_capacity(total_expected);
    let mut outcomes: Vec<RequestOutcome> = Vec::with_capacity(total_expected);
    let mut waiting_was_blocked = vec![false; sim_nodes.len()];
    let mut sim_time_us = 0_u64;

    while let Some(Reverse(event)) = queue.pop() {
        if completed_ids.len() >= total_expected || event.at_us > horizon_us {
            break;
        }
        if event.at_us > sim_time_us {
            // When requests are queued inside `router.acquire()`, step the virtual
            // clock in small increments so circuit_open_ms / telemetry staleness
            // timers wake promptly at their real deadlines.
            while sim_time_us < event.at_us {
                let step_to = if pending_acquires.is_empty() {
                    event.at_us
                } else {
                    sim_time_us
                        .saturating_add(ACQUIRE_TICK_STEP_US)
                        .min(event.at_us)
                };
                let delta = Duration::from_micros(step_to - sim_time_us);
                clock.advance(delta);
                tokio::time::advance(delta).await;
                sim_time_us = step_to;

                if !pending_acquires.is_empty() {
                    drain_acquires(
                        &mut dispatch_rx,
                        &mut pending_acquires,
                        &mut in_flight,
                        &mut completed_ids,
                        &mut outcomes,
                        &mut sim_nodes,
                        &node_index_by_id,
                        &router,
                        &health_config,
                        options.retry_max_attempts,
                        &dispatch_tx,
                        &mut queue,
                        &mut next_seq,
                        &mut session_followups,
                        &mut rng,
                        sim_time_us,
                    )
                    .await;
                }
            }
        }

        match event.kind {
            EventKind::RequestArrive(mut item) => {
                item.arrival_us = sim_time_us;
                if client_timeout_us > 0 {
                    push_event(
                        &mut queue,
                        &mut next_seq,
                        sim_time_us.saturating_add(client_timeout_us),
                        EventKind::ClientTimeout {
                            req_id: item.req_id,
                        },
                    );
                }
                let mut prefix_input = item.prefix_input(&prefix_config);
                if policy.uses_exact_kv()
                    && !item.multimodal
                    && router.scheduler().should_remote_tokenize(&prefix_input)
                    && estuary_nodes.iter().any(|node| {
                        let snap = router
                            .scheduler()
                            .exact_cache_directory()
                            .snapshot(node.id());
                        node.is_routable() && snap.authoritative && snap.blocks > 0
                    })
                {
                    let key = prompt_cache_key(&item);
                    if tokenize_lru.get(&key).is_some() {
                        tokenization_hits += 1;
                        prefix_input.set_token_ids(item.token_ids());
                    } else {
                        remote_tokenizations += 1;
                        tokenize_lru.put(key, ());
                        prefix_input.set_token_ids(item.token_ids());
                        push_event(
                            &mut queue,
                            &mut next_seq,
                            sim_time_us.saturating_add(COLD_TOKENIZE_DELAY_US),
                            EventKind::TokenizeComplete { item, prefix_input },
                        );
                        continue;
                    }
                }
                spawn_acquire(
                    &router,
                    &dispatch_tx,
                    &mut pending_acquires,
                    item,
                    prefix_input,
                    1,
                    HashSet::new(),
                );
            }
            EventKind::TokenizeComplete { item, prefix_input } => {
                if completed_ids.contains(&item.req_id) {
                    continue;
                }
                spawn_acquire(
                    &router,
                    &dispatch_tx,
                    &mut pending_acquires,
                    item,
                    prefix_input,
                    1,
                    HashSet::new(),
                );
            }
            EventKind::NodeStep {
                node_idx,
                expected_step_us,
            } => {
                if sim_nodes[node_idx].next_step_at_us() != Some(expected_step_us) {
                    continue;
                }
                let step = sim_nodes[node_idx].complete_step(sim_time_us);
                if let Some(next_step_us) = sim_nodes[node_idx].next_step_at_us() {
                    push_event(
                        &mut queue,
                        &mut next_seq,
                        next_step_us,
                        EventKind::NodeStep {
                            node_idx,
                            expected_step_us: next_step_us,
                        },
                    );
                }
                if policy.uses_exact_kv() && !step.kv_mutations.is_empty() {
                    push_event(
                        &mut queue,
                        &mut next_seq,
                        sim_time_us.saturating_add(KV_EVENT_DELAY_US),
                        EventKind::KvEventDeliver {
                            node_idx,
                            mutations: step.kv_mutations,
                        },
                    );
                }
                for ft in step.first_tokens {
                    if let Some(active) = in_flight.get_mut(&ft.req_id) {
                        active.first_token_us = Some(sim_time_us);
                        active.last_progress_us = sim_time_us;
                        active.cached_tokens = ft.cached_tokens;
                        let upstream_ttft =
                            Duration::from_micros(sim_time_us.saturating_sub(active.admitted_us));
                        active.lease.record_first_token(upstream_ttft);
                        router.record_prefix(&active.node_id, &active.prefix_input);
                    }
                }
                for (req_id, delta_tokens) in step.decode_progress {
                    if let Some(active) = in_flight.get_mut(&req_id) {
                        let elapsed = Duration::from_micros(
                            sim_time_us.saturating_sub(active.last_progress_us),
                        );
                        active.last_progress_us = sim_time_us;
                        active.lease.record_decode_progress(delta_tokens, elapsed);
                    }
                }
                for done in step.completions {
                    if let Some(active) = in_flight.remove(&done.req_id) {
                        let first_token_us = active.first_token_us.unwrap_or(sim_time_us);
                        let ttft_ms = sim_time_us
                            .min(first_token_us)
                            .saturating_sub(active.item.arrival_us)
                            as f64
                            / 1_000.0;
                        let e2e_ms =
                            sim_time_us.saturating_sub(active.item.arrival_us) as f64 / 1_000.0;
                        let tpot_ms = if done.output_tokens > 1 {
                            sim_time_us.saturating_sub(first_token_us) as f64
                                / 1_000.0
                                / (done.output_tokens - 1) as f64
                        } else {
                            0.0
                        };
                        let queue_wait_ms =
                            active.admitted_us.saturating_sub(active.item.arrival_us) as f64
                                / 1_000.0;
                        active.lease.record_output_tokens(done.output_tokens);
                        let header_ms = sim_time_us.saturating_sub(active.admitted_us).min(5_000);
                        active
                            .lease
                            .record_success(Duration::from_micros(header_ms));
                        drop(active.lease);
                        router.notify_capacity_or_state();

                        completed_ids.insert(done.req_id);
                        outcomes.push(RequestOutcome {
                            req_id: done.req_id,
                            arrived_us: active.item.arrival_us,
                            completed_us: sim_time_us,
                            queue_wait_ms,
                            ttft_ms: Some(ttft_ms),
                            tpot_ms: Some(tpot_ms),
                            e2e_ms: Some(e2e_ms),
                            prompt_tokens: active.item.prompt_tokens,
                            cached_tokens: done.cached_tokens,
                            output_tokens: done.output_tokens,
                            preemptions: done.preemptions,
                            node_id: Some(active.node_id),
                            status: RequestStatus::Ok,
                        });
                        enqueue_session_followup(
                            active.item.session_id,
                            &mut session_followups,
                            &mut queue,
                            &mut next_seq,
                            sim_time_us,
                        );
                    }
                }
            }
            EventKind::MetricsScrape => {
                let mut any_unblocked = false;
                for (idx, (node, sim_node)) in estuary_nodes.iter().zip(&sim_nodes).enumerate() {
                    if sim_node.down {
                        continue;
                    }
                    waiting_was_blocked[idx] |= node
                        .fresh_vllm_waiting()
                        .is_some_and(|w| w >= node.provider().waiting_threshold);
                    node.record_vllm_telemetry_extended(
                        sim_node.running_count(),
                        sim_node.waiting_count(),
                        Some(sim_node.kv_cache_usage()),
                        Some(sim_node.total_prompt_tokens as f64),
                        Some(sim_node.total_cached_tokens as f64),
                        Some(sim_node.total_preemptions as f64),
                    );
                    let is_blocked = node
                        .fresh_vllm_waiting()
                        .is_some_and(|w| w >= node.provider().waiting_threshold);
                    if waiting_was_blocked[idx] && !is_blocked {
                        any_unblocked = true;
                    }
                    waiting_was_blocked[idx] = is_blocked;
                }
                if any_unblocked {
                    router.notify_capacity_or_state();
                }
                if completed_ids.len() < total_expected {
                    push_event(
                        &mut queue,
                        &mut next_seq,
                        sim_time_us.saturating_add(MONITOR_INTERVAL_US),
                        EventKind::MetricsScrape,
                    );
                }
            }
            EventKind::HealthProbe => {
                let mut changed = false;
                for (node, sim_node) in estuary_nodes.iter().zip(&sim_nodes) {
                    let before = node.health();
                    if sim_node.down {
                        changed |= node.record_probe_failure("simulated node down", &health_config);
                    } else {
                        node.record_probe_success(&health_config);
                        changed |= node.health() != before;
                    }
                }
                if changed {
                    router.notify_capacity_or_state();
                }
                if completed_ids.len() < total_expected {
                    push_event(
                        &mut queue,
                        &mut next_seq,
                        sim_time_us.saturating_add(HEALTH_INTERVAL_US),
                        EventKind::HealthProbe,
                    );
                }
            }
            EventKind::KvEventDeliver {
                node_idx,
                mutations,
            } => {
                if policy.uses_exact_kv() {
                    let node = &estuary_nodes[node_idx];
                    let _ = router.scheduler().exact_cache_directory().apply_owned(
                        node.id(),
                        node.instance_id(),
                        mutations,
                    );
                }
            }
            EventKind::ClientTimeout { req_id } => {
                if completed_ids.contains(&req_id) {
                    continue;
                }
                if let Some((item, handle)) = pending_acquires.remove(&req_id) {
                    handle.abort();
                    completed_ids.insert(req_id);
                    outcomes.push(RequestOutcome {
                        req_id,
                        arrived_us: item.arrival_us,
                        completed_us: sim_time_us,
                        queue_wait_ms: sim_time_us.saturating_sub(item.arrival_us) as f64 / 1_000.0,
                        ttft_ms: None,
                        tpot_ms: None,
                        e2e_ms: None,
                        prompt_tokens: item.prompt_tokens,
                        cached_tokens: 0,
                        output_tokens: 0,
                        preemptions: 0,
                        node_id: None,
                        status: RequestStatus::TimedOut,
                    });
                    enqueue_session_followup(
                        item.session_id,
                        &mut session_followups,
                        &mut queue,
                        &mut next_seq,
                        sim_time_us,
                    );
                } else if let Some(active) = in_flight.get(&req_id)
                    && active.first_token_us.is_none()
                {
                    let active = in_flight.remove(&req_id).expect("checked");
                    sim_nodes[active.node_idx].cancel_request(req_id);
                    drop(active.lease);
                    router.notify_capacity_or_state();
                    completed_ids.insert(req_id);
                    outcomes.push(RequestOutcome {
                        req_id,
                        arrived_us: active.item.arrival_us,
                        completed_us: sim_time_us,
                        queue_wait_ms: active.admitted_us.saturating_sub(active.item.arrival_us)
                            as f64
                            / 1_000.0,
                        ttft_ms: None,
                        tpot_ms: None,
                        e2e_ms: None,
                        prompt_tokens: active.item.prompt_tokens,
                        cached_tokens: 0,
                        output_tokens: 0,
                        preemptions: 0,
                        node_id: Some(active.node_id),
                        status: RequestStatus::TimedOut,
                    });
                    enqueue_session_followup(
                        active.item.session_id,
                        &mut session_followups,
                        &mut queue,
                        &mut next_seq,
                        sim_time_us,
                    );
                }
            }
            EventKind::Fault(fault) => {
                if let Some(&idx) = node_index_by_id.get(&fault.node_id) {
                    match fault.action {
                        FaultAction::SetSpeed(mult) => sim_nodes[idx].speed_multiplier = mult,
                        FaultAction::SetFailureRate(rate) => sim_nodes[idx].failure_rate = rate,
                        FaultAction::SetOverloadRate(rate) => {
                            sim_nodes[idx].overload_429_rate = rate;
                        }
                        FaultAction::SetDown(down) => {
                            sim_nodes[idx].down = down;
                            if down {
                                for _ in 0..health_config.unhealthy_threshold {
                                    estuary_nodes[idx]
                                        .record_probe_failure("node down", &health_config);
                                }
                            } else {
                                for _ in 0..health_config.healthy_threshold {
                                    estuary_nodes[idx].record_probe_success(&health_config);
                                }
                                if estuary_nodes[idx].health() != HealthState::Healthy {
                                    estuary_nodes[idx].record_probe_success(&health_config);
                                }
                            }
                            router.notify_capacity_or_state();
                        }
                        FaultAction::SetExternalLoad { running, waiting } => {
                            sim_nodes[idx].external_running = running;
                            sim_nodes[idx].external_waiting = waiting;
                        }
                        FaultAction::RestartNode => {
                            let (aborted, clear_mutation) = sim_nodes[idx].restart();
                            router.clear_node_prefix(&fault.node_id);
                            if policy.uses_exact_kv() {
                                push_event(
                                    &mut queue,
                                    &mut next_seq,
                                    sim_time_us.saturating_add(KV_EVENT_DELAY_US),
                                    EventKind::KvEventDeliver {
                                        node_idx: idx,
                                        mutations: vec![clear_mutation],
                                    },
                                );
                            }
                            for req_id in aborted {
                                if let Some(active) = in_flight.remove(&req_id) {
                                    active
                                        .lease
                                        .record_failure("upstream restarted", &health_config);
                                    drop(active.lease);
                                    completed_ids.insert(req_id);
                                    outcomes.push(RequestOutcome {
                                        req_id,
                                        arrived_us: active.item.arrival_us,
                                        completed_us: sim_time_us,
                                        queue_wait_ms: active
                                            .admitted_us
                                            .saturating_sub(active.item.arrival_us)
                                            as f64
                                            / 1_000.0,
                                        ttft_ms: None,
                                        tpot_ms: None,
                                        e2e_ms: None,
                                        prompt_tokens: active.item.prompt_tokens,
                                        cached_tokens: 0,
                                        output_tokens: 0,
                                        preemptions: 0,
                                        node_id: Some(active.node_id),
                                        status: RequestStatus::Error,
                                    });
                                    enqueue_session_followup(
                                        active.item.session_id,
                                        &mut session_followups,
                                        &mut queue,
                                        &mut next_seq,
                                        sim_time_us,
                                    );
                                }
                            }
                            router.notify_capacity_or_state();
                        }
                        FaultAction::SetDraining(draining) => {
                            let _ = router
                                .scheduler()
                                .set_node_draining(&fault.node_id, draining);
                            estuary_nodes[idx].set_draining(draining);
                            router.notify_capacity_or_state();
                        }
                    }
                }
            }
        }

        drain_acquires(
            &mut dispatch_rx,
            &mut pending_acquires,
            &mut in_flight,
            &mut completed_ids,
            &mut outcomes,
            &mut sim_nodes,
            &node_index_by_id,
            &router,
            &health_config,
            options.retry_max_attempts,
            &dispatch_tx,
            &mut queue,
            &mut next_seq,
            &mut session_followups,
            &mut rng,
            sim_time_us,
        )
        .await;
    }

    // Abort any leftover tasks if simulation hit the horizon.
    for (_, (_, handle)) in pending_acquires.drain() {
        handle.abort();
    }

    let total_preemptions = sim_nodes.iter().map(|node| node.total_preemptions).sum();
    let wall_ms = u64::try_from(wall_started.elapsed().as_millis()).unwrap_or(u64::MAX);
    let _ = clock.now();

    Ok(summarize_run(&ReportInputs {
        scenario: &scenario.name,
        policy: policy.slug(),
        rate_scale: options.rate_scale,
        warmup_fraction: scenario.warmup_fraction,
        ttft_slo_ms: options.ttft_slo_override_ms.unwrap_or(scenario.ttft_slo_ms),
        tpot_slo_ms: options.tpot_slo_override_ms.unwrap_or(scenario.tpot_slo_ms),
        node_weights: &node_weights,
        outcomes: &outcomes,
        total_preemptions,
        remote_tokenizations,
        tokenization_hits,
        wall_ms,
    }))
}

fn spawn_acquire(
    router: &Arc<PolicyRouter>,
    dispatch_tx: &mpsc::UnboundedSender<AcquireMessage>,
    pending_acquires: &mut HashMap<u64, (WorkloadItem, JoinHandle<()>)>,
    item: WorkloadItem,
    prefix_input: PrefixInput,
    attempt: usize,
    excluded: HashSet<String>,
) {
    let req_id = item.req_id;
    let body_bytes = item.prompt_tokens.saturating_mul(4).max(128);
    let router = Arc::clone(router);
    let tx = dispatch_tx.clone();
    let item_for_task = item.clone();
    let handle = tokio::spawn(async move {
        let result = router
            .acquire(prefix_input.clone(), &excluded, body_bytes)
            .await;
        let _ = tx.send(AcquireMessage {
            req_id,
            item: item_for_task,
            prefix_input,
            attempt,
            excluded,
            result,
        });
    });
    pending_acquires.insert(req_id, (item, handle));
}

#[allow(clippy::too_many_arguments, clippy::too_many_lines)]
async fn drain_acquires(
    dispatch_rx: &mut mpsc::UnboundedReceiver<AcquireMessage>,
    pending_acquires: &mut HashMap<u64, (WorkloadItem, JoinHandle<()>)>,
    in_flight: &mut HashMap<u64, InFlightRequest>,
    completed_ids: &mut HashSet<u64>,
    outcomes: &mut Vec<RequestOutcome>,
    sim_nodes: &mut [SimVllmNode],
    node_index_by_id: &HashMap<String, usize>,
    router: &Arc<PolicyRouter>,
    health_config: &HealthConfig,
    retry_max_attempts: usize,
    dispatch_tx: &mpsc::UnboundedSender<AcquireMessage>,
    queue: &mut BinaryHeap<Reverse<SimEvent>>,
    next_seq: &mut u64,
    session_followups: &mut HashMap<u64, VecDeque<WorkloadItem>>,
    rng: &mut SimRng,
    sim_time_us: u64,
) {
    // Poll ready spawned acquire tasks so synchronous try_acquire & woken waiters
    // commit at the exact current simulated timestamp.
    for _ in 0..8 {
        tokio::task::yield_now().await;
        let mut progressed = false;
        while let Ok(msg) = dispatch_rx.try_recv() {
            progressed = true;
            pending_acquires.remove(&msg.req_id);
            if completed_ids.contains(&msg.req_id) {
                continue;
            }
            if let Ok(RoutedLease { node, lease }) = msg.result {
                let node_id = node.id().to_owned();
                let node_idx = node_index_by_id[&node_id];
                let engine = &mut sim_nodes[node_idx];

                let failed_5xx = engine.down || rng.next_f64() < engine.failure_rate;
                let overloaded_429 = !failed_5xx && rng.next_f64() < engine.overload_429_rate;
                if failed_5xx || overloaded_429 {
                    if failed_5xx {
                        lease.record_failure("simulated upstream 503", health_config);
                    } else {
                        lease.record_overload();
                    }
                    drop(lease);
                    router.notify_capacity_or_state();

                    if msg.attempt < retry_max_attempts.max(1) {
                        let mut next_excluded = msg.excluded;
                        next_excluded.insert(node_id.clone());
                        if router
                            .scheduler()
                            .has_alternative(Some("bench"), &next_excluded)
                        {
                            spawn_acquire(
                                router,
                                dispatch_tx,
                                pending_acquires,
                                msg.item,
                                msg.prefix_input,
                                msg.attempt + 1,
                                next_excluded,
                            );
                            continue;
                        }
                    }
                    completed_ids.insert(msg.req_id);
                    outcomes.push(RequestOutcome {
                        req_id: msg.req_id,
                        arrived_us: msg.item.arrival_us,
                        completed_us: sim_time_us,
                        queue_wait_ms: sim_time_us.saturating_sub(msg.item.arrival_us) as f64
                            / 1_000.0,
                        ttft_ms: None,
                        tpot_ms: None,
                        e2e_ms: None,
                        prompt_tokens: msg.item.prompt_tokens,
                        cached_tokens: 0,
                        output_tokens: 0,
                        preemptions: 0,
                        node_id: Some(node_id),
                        status: RequestStatus::Error,
                    });
                    enqueue_session_followup(
                        msg.item.session_id,
                        session_followups,
                        queue,
                        next_seq,
                        sim_time_us,
                    );
                    continue;
                }

                let prev_step = engine.next_step_at_us();
                let next_step = engine.enqueue(
                    EngineRequest {
                        req_id: msg.req_id,
                        prompt_tokens: msg.item.prompt_tokens,
                        target_output_tokens: msg.item.output_tokens,
                        prefix_blocks: msg.item.block_chain(),
                        prior_preemptions: 0,
                        first_token_already_sent: false,
                    },
                    sim_time_us,
                );
                if prev_step.is_none()
                    && let Some(step_us) = next_step
                {
                    push_event(
                        queue,
                        next_seq,
                        step_us,
                        EventKind::NodeStep {
                            node_idx,
                            expected_step_us: step_us,
                        },
                    );
                }
                in_flight.insert(
                    msg.req_id,
                    InFlightRequest {
                        item: msg.item,
                        prefix_input: msg.prefix_input,
                        node_idx,
                        node_id,
                        lease,
                        admitted_us: sim_time_us,
                        first_token_us: None,
                        last_progress_us: sim_time_us,
                        cached_tokens: 0,
                    },
                );
            } else {
                completed_ids.insert(msg.req_id);
                outcomes.push(RequestOutcome {
                    req_id: msg.req_id,
                    arrived_us: msg.item.arrival_us,
                    completed_us: sim_time_us,
                    queue_wait_ms: sim_time_us.saturating_sub(msg.item.arrival_us) as f64 / 1_000.0,
                    ttft_ms: None,
                    tpot_ms: None,
                    e2e_ms: None,
                    prompt_tokens: msg.item.prompt_tokens,
                    cached_tokens: 0,
                    output_tokens: 0,
                    preemptions: 0,
                    node_id: None,
                    status: RequestStatus::Error,
                });
                enqueue_session_followup(
                    msg.item.session_id,
                    session_followups,
                    queue,
                    next_seq,
                    sim_time_us,
                );
            }
        }
        if !progressed {
            break;
        }
    }
}

fn push_event(
    queue: &mut BinaryHeap<Reverse<SimEvent>>,
    next_seq: &mut u64,
    at_us: u64,
    kind: EventKind,
) {
    *next_seq += 1;
    queue.push(Reverse(SimEvent {
        at_us,
        seq: *next_seq,
        kind,
    }));
}

fn enqueue_session_followup(
    session_id: Option<u64>,
    session_followups: &mut HashMap<u64, VecDeque<WorkloadItem>>,
    queue: &mut BinaryHeap<Reverse<SimEvent>>,
    next_seq: &mut u64,
    sim_time_us: u64,
) {
    let Some(sid) = session_id else {
        return;
    };
    let Some(turns) = session_followups.get_mut(&sid) else {
        return;
    };
    if let Some(mut next_turn) = turns.pop_front() {
        let arrive = sim_time_us.saturating_add(next_turn.think_time_us);
        next_turn.arrival_us = arrive;
        *next_seq += 1;
        queue.push(Reverse(SimEvent {
            at_us: arrive,
            seq: *next_seq,
            kind: EventKind::RequestArrive(next_turn),
        }));
    }
}

fn prompt_cache_key(item: &WorkloadItem) -> [u8; 32] {
    let mut hasher = blake3::Hasher::new();
    hasher.update(&(item.prompt_tokens as u64).to_le_bytes());
    for &block in &item.raw_block_ids {
        hasher.update(&block.to_le_bytes());
    }
    *hasher.finalize().as_bytes()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::scenarios::{ScenarioKind, build_scenario};

    #[test]
    fn estuary_full_improves_agent_coding_cache_hit_rate_over_round_robin() {
        let scenario = build_scenario(ScenarioKind::AgentCoding, 7, 1.0, 0.35);
        let opts = SimulationOptions {
            seed: 7,
            ..SimulationOptions::default()
        };
        let rr = run_simulation(&scenario, PolicyKind::RoundRobin, opts).unwrap();
        let full = run_simulation(&scenario, PolicyKind::EstuaryFull, opts).unwrap();

        assert_eq!(rr.completed_requests, rr.measured_requests);
        assert_eq!(full.completed_requests, full.measured_requests);
        assert!(
            full.cache_hit_rate_pct > rr.cache_hit_rate_pct + 20.0,
            "expected estuary-full ({:.1}%) to beat round-robin ({:.1}%) on cache hit rate",
            full.cache_hit_rate_pct,
            rr.cache_hit_rate_pct,
        );
        assert!(
            full.ttft_p99_ms < rr.ttft_p99_ms,
            "expected estuary-full TTFT p99 ({:.1}ms) < round-robin ({:.1}ms)",
            full.ttft_p99_ms,
            rr.ttft_p99_ms,
        );
    }

    #[test]
    fn estuary_full_is_deterministic_across_repeated_runs() {
        let scenario = build_scenario(ScenarioKind::HotPrefixSkew, 99, 1.0, 0.25);
        let opts = SimulationOptions {
            seed: 99,
            ..SimulationOptions::default()
        };
        let first = run_simulation(&scenario, PolicyKind::EstuaryFull, opts).unwrap();
        let second = run_simulation(&scenario, PolicyKind::EstuaryFull, opts).unwrap();

        assert_eq!(first.completed_requests, second.completed_requests);
        assert!((first.ttft_p99_ms - second.ttft_p99_ms).abs() < 1e-6);
        assert!((first.cache_hit_rate_pct - second.cache_hit_rate_pct).abs() < 1e-6);
        assert_eq!(first.preemptions, second.preemptions);
    }

    #[test]
    fn straggler_scenario_runs_cleanly_with_faults_and_retries() {
        let scenario = build_scenario(ScenarioKind::StragglerAndNoisy, 13, 1.0, 0.35);
        let opts = SimulationOptions {
            seed: 13,
            retry_max_attempts: 2,
            ..SimulationOptions::default()
        };
        let rr = run_simulation(&scenario, PolicyKind::RoundRobin, opts).unwrap();
        let full = run_simulation(&scenario, PolicyKind::EstuaryFull, opts).unwrap();
        assert!(full.ttft_p99_ms <= rr.ttft_p99_ms);
    }
}
