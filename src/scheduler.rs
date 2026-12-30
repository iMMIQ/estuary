use std::{
    cmp::Ordering,
    collections::{HashSet, VecDeque},
    sync::{
        Arc,
        atomic::{AtomicU64, AtomicUsize, Ordering as AtomicOrdering},
    },
    time::Duration,
};

use parking_lot::{Mutex, RwLock};
use tokio::{
    sync::{Notify, OwnedSemaphorePermit, Semaphore, oneshot},
    time::Instant,
};

use crate::{
    config::RoutingConfig,
    error::GatewayError,
    kv_cache::ExactCacheDirectory,
    node::{HealthState, LifecycleState, Node, NodeLease, NodeReservation, NodeSchedulingSnapshot},
    prefix::{PrefixDirectory, PrefixInput, PrefixMatch},
    time::Instant as SimInstant,
};

mod scoring;
use scoring::{HotPrefixPlanner, InFlightPrefixTracker, ScoringContext, score_candidates};

/// Maximum number of leading eligible waiters inspected when matching a freed
/// node slot under saturation.
const QUEUE_WINDOW_MAX_CANDIDATES: usize = 12;
/// Maximum enqueue-time lag behind the oldest eligible waiter allowed to
/// compete for a cache/load-matched slot, strictly bounding reordering delay.
const QUEUE_WINDOW_MAX_LAG_MS: u64 = 250;
/// Hard anti-starvation cap: once the oldest eligible waiter has been passed
/// over this many times, it wins the next freed eligible slot unconditionally.
const QUEUE_MAX_SKIPS: usize = 4;

#[derive(Debug)]
pub struct Selection {
    pub node: Arc<Node>,
    pub lease: NodeLease,
    pub upstream_model: Option<String>,
    pub prefix_match_chars: usize,
    pub prefix_match_tokens: usize,
    pub score: f64,
}

#[derive(Debug)]
struct Candidate {
    node: Arc<Node>,
    upstream_model: Option<String>,
    snapshot: NodeSchedulingSnapshot,
    prefix_match_chars: usize,
    prefix_match_tokens: usize,
    prefill_tokens: usize,
    decode_tokens: usize,
    normalized_load: f64,
    score: f64,
}

impl Candidate {
    fn into_selection(self, lease: NodeLease, prefix_input: &PrefixInput) -> Selection {
        lease.assign_workload_with_context(
            self.prefill_tokens,
            self.decode_tokens,
            prefix_input.input_tokens(),
            prefix_input.output_limit(),
            prefix_input.generations(),
        );
        Selection {
            node: self.node,
            lease,
            upstream_model: self.upstream_model,
            prefix_match_chars: self.prefix_match_chars,
            prefix_match_tokens: self.prefix_match_tokens,
            score: self.score,
        }
    }
}

struct QueuedWaiter {
    id: u64,
    model: Option<String>,
    prefix_input: PrefixInput,
    excluded: HashSet<String>,
    enqueued_at: SimInstant,
    skips: usize,
    sender: Option<oneshot::Sender<(Candidate, NodeReservation)>>,
}

#[derive(Debug)]
struct WaiterDispatcher {
    nodes: Arc<RwLock<Vec<Arc<Node>>>>,
    prefix: Arc<PrefixDirectory>,
    exact_cache: Arc<ExactCacheDirectory>,
    config: RoutingConfig,
    queued_requests: Arc<AtomicUsize>,
    waiters: Mutex<VecDeque<QueuedWaiter>>,
    next_waiter_id: AtomicU64,
}

impl std::fmt::Debug for QueuedWaiter {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("QueuedWaiter")
            .field("id", &self.id)
            .field("model", &self.model)
            .field("skips", &self.skips)
            .finish_non_exhaustive()
    }
}

impl WaiterDispatcher {
    fn has_waiters_for_model(&self, model: Option<&str>, excluded: &HashSet<String>) -> bool {
        if self.queued_requests.load(AtomicOrdering::Acquire) == 0 {
            return false;
        }
        let waiters = self.waiters.lock();
        waiters.iter().any(|waiter| {
            waiter.model.as_deref() == model
                && (waiter.excluded.is_empty() || waiter.excluded == *excluded)
        })
    }

    fn enqueue(
        &self,
        model: Option<&str>,
        prefix_input: PrefixInput,
        excluded: &HashSet<String>,
    ) -> (u64, oneshot::Receiver<(Candidate, NodeReservation)>) {
        let (tx, rx) = oneshot::channel();
        let id = self.next_waiter_id.fetch_add(1, AtomicOrdering::Relaxed);
        let waiter = QueuedWaiter {
            id,
            model: model.map(str::to_owned),
            prefix_input,
            excluded: excluded.clone(),
            enqueued_at: SimInstant::now(),
            skips: 0,
            sender: Some(tx),
        };
        self.waiters.lock().push_back(waiter);
        (id, rx)
    }

    fn remove(&self, waiter_id: u64) {
        let mut waiters = self.waiters.lock();
        if let Some(pos) = waiters.iter().position(|w| w.id == waiter_id) {
            waiters.remove(pos);
        }
    }

    fn dispatch_for_node_id(&self, node_id: &str) {
        if self.queued_requests.load(AtomicOrdering::Acquire) == 0 {
            return;
        }
        let node = {
            let nodes = self.nodes.read();
            nodes.iter().find(|n| n.id() == node_id).cloned()
        };
        if let Some(node) = node {
            self.dispatch_for_node(&node);
        }
    }

    fn dispatch_all_available(&self) {
        if self.queued_requests.load(AtomicOrdering::Acquire) == 0 {
            return;
        }
        let nodes = self.nodes.read().clone();
        for node in &nodes {
            if self.queued_requests.load(AtomicOrdering::Acquire) == 0 {
                break;
            }
            if node.available_permits() > 0 && node.is_routable() {
                self.dispatch_for_node(node);
            }
        }
    }

    #[allow(clippy::cast_possible_truncation, clippy::cast_sign_loss)]
    fn dispatch_for_node(&self, node: &Arc<Node>) {
        if self.queued_requests.load(AtomicOrdering::Acquire) == 0 {
            return;
        }
        let stale_after = Duration::from_millis(self.config.request_stats_stale_ms);
        loop {
            if self.queued_requests.load(AtomicOrdering::Acquire) == 0
                || node.is_retired()
                || !node.is_routable()
                || node.available_permits() == 0
            {
                return;
            }
            let snap = node.scheduling_snapshot(stale_after);
            if snap
                .vllm
                .is_some_and(|pressure| pressure.waiting >= node.provider().waiting_threshold)
            {
                return;
            }
            let has_eligible = {
                let waiters = self.waiters.lock();
                waiters.iter().any(|w| {
                    !w.excluded.contains(node.id())
                        && node.upstream_model(w.model.as_deref()).is_some()
                })
            };
            if !has_eligible {
                return;
            }
            let Some(mut reservation) = node.try_reserve() else {
                return;
            };

            let picked = {
                let mut waiters = self.waiters.lock();
                self.pop_best_for_node_locked(&mut waiters, node, &snap)
            };
            let Some((tx, candidate)) = picked else {
                reservation.suppress_release_hook();
                drop(reservation);
                return;
            };
            if let Err((_, mut failed_res)) = tx.send((candidate, reservation)) {
                // Waiter was cancelled before receiving the reservation; release
                // permit without recursive re-entry and loop to match next waiter.
                failed_res.suppress_release_hook();
                drop(failed_res);
                continue;
            }
            // If node still has spare permits (e.g., resized up or circuit closed),
            // continue filling them; otherwise exit cleanly.
            if node.available_permits() == 0 {
                return;
            }
        }
    }

    #[allow(
        clippy::cast_possible_truncation,
        clippy::cast_sign_loss,
        clippy::too_many_lines
    )]
    fn pop_best_for_node_locked(
        &self,
        waiters: &mut VecDeque<QueuedWaiter>,
        node: &Arc<Node>,
        snap: &NodeSchedulingSnapshot,
    ) -> Option<(oneshot::Sender<(Candidate, NodeReservation)>, Candidate)> {
        let mut eligible_indices = Vec::new();
        let mut oldest_at: Option<SimInstant> = None;
        let max_lag = Duration::from_millis(QUEUE_WINDOW_MAX_LAG_MS);

        for (idx, waiter) in waiters.iter().enumerate() {
            if waiter.excluded.contains(node.id()) {
                continue;
            }
            if node.upstream_model(waiter.model.as_deref()).is_none() {
                continue;
            }
            let oldest = *oldest_at.get_or_insert(waiter.enqueued_at);
            if !eligible_indices.is_empty()
                && (!self.config.adaptive_scoring
                    || eligible_indices.len() >= QUEUE_WINDOW_MAX_CANDIDATES
                    || waiter.enqueued_at.saturating_duration_since(oldest) > max_lag)
            {
                break;
            }
            eligible_indices.push(idx);
            if !self.config.adaptive_scoring {
                break;
            }
        }
        if eligible_indices.is_empty() {
            return None;
        }

        let oldest_idx = eligible_indices[0];
        let force_oldest =
            !self.config.adaptive_scoring || waiters[oldest_idx].skips >= QUEUE_MAX_SKIPS;
        let oldest_at = waiters[oldest_idx].enqueued_at;
        let cap = node.max_concurrency().max(1) as f64;
        let active = snap.scheduling_load as f64;
        let normalized_load = ((active + 1.0) / cap) / node.weight();
        let decode_ratio = (snap.workload.decoding_requests as f64 / cap).clamp(0.0, 1.5);
        let fleet_output = snap.latency.typical_output_tokens.unwrap_or(256);

        let score_waiter = |waiter: &QueuedWaiter| -> (f64, usize, usize, usize) {
            let input_tokens = waiter.prefix_input.input_tokens();
            let mut match_tokens = 0usize;
            let mut match_chars = 0usize;
            let mut raw_cached = 0.0_f64;

            if self.config.prefix.enabled {
                if let Some(tokens) = waiter.prefix_input.token_ids()
                    && waiter.prefix_input.tokens_apply_to_node(node.id())
                    && let Some(matched) = self.exact_cache.match_node(node.id(), tokens)
                {
                    match_tokens = matched;
                    raw_cached = matched.min(input_tokens) as f64;
                } else if let Some((matched, input_chars)) =
                    self.prefix.match_node(node.id(), &waiter.prefix_input)
                {
                    let ratio = if input_chars == 0 {
                        0.0
                    } else {
                        matched.chars as f64 / input_chars as f64
                    };
                    if ratio > self.config.prefix.cache_threshold {
                        match_chars = matched.chars;
                        let confidence = 0.5
                            * (-matched.age_seconds * 1_000.0
                                / self.config.prefix.approximate_half_life_ms.max(1) as f64)
                                .exp2();
                        raw_cached =
                            waiter.prefix_input.affinity_tokens() as f64 * ratio * confidence;
                    }
                }
            }

            let uncached =
                input_tokens.saturating_sub((raw_cached.floor() as usize).min(input_tokens));
            // Lower score wins: favor high KV hits (small uncached prefill),
            // avoid dropping giant prefills onto decode-heavy nodes, and apply
            // linear lag penalty so younger waiters must bring meaningful savings
            // to overtake older waiters.
            let prefill_cost = (uncached as f64) / (self.config.prefill_token_scale.max(1) as f64);
            let decode_interference = if snap.workload.decoding_requests >= 4 && uncached >= 2_048 {
                0.35 * decode_ratio * (uncached as f64 / 4_096.0)
            } else {
                0.0
            };
            let lag_secs = waiter
                .enqueued_at
                .saturating_duration_since(oldest_at)
                .as_secs_f64();
            let lag_penalty = lag_secs * 2.0;
            let score = prefill_cost + decode_interference + lag_penalty;
            (score, uncached, match_tokens, match_chars)
        };

        let (chosen_idx, chosen_score, uncached, match_tokens, match_chars) = if force_oldest {
            let (score, uncached, mt, mc) = score_waiter(&waiters[oldest_idx]);
            (oldest_idx, score, uncached, mt, mc)
        } else {
            let mut best = None;
            for &idx in &eligible_indices {
                let (score, uncached, mt, mc) = score_waiter(&waiters[idx]);
                let replace = match best {
                    None => true,
                    Some((_, best_score, _, _, _)) => score + 0.02 < best_score,
                };
                if replace {
                    best = Some((idx, score, uncached, mt, mc));
                }
            }
            best.expect("eligible_indices is non-empty")
        };

        for &idx in &eligible_indices {
            if idx < chosen_idx {
                waiters[idx].skips = waiters[idx].skips.saturating_add(1);
            }
        }

        let mut waiter = waiters.remove(chosen_idx)?;
        let tx = waiter.sender.take()?;
        let upstream_model = node.upstream_model(waiter.model.as_deref())?;
        let candidate = Candidate {
            node: Arc::clone(node),
            upstream_model,
            snapshot: *snap,
            prefix_match_chars: match_chars,
            prefix_match_tokens: match_tokens,
            prefill_tokens: uncached,
            decode_tokens: waiter.prefix_input.output_tokens(fleet_output),
            normalized_load,
            score: chosen_score,
        };
        Some((tx, candidate))
    }
}

struct WaiterGuard {
    dispatcher: Arc<WaiterDispatcher>,
    waiter_id: u64,
}

impl Drop for WaiterGuard {
    fn drop(&mut self) {
        self.dispatcher.remove(self.waiter_id);
    }
}

#[derive(Debug)]
pub struct Scheduler {
    nodes: Arc<RwLock<Vec<Arc<Node>>>>,
    config: RoutingConfig,
    prefix: Arc<PrefixDirectory>,
    exact_cache: Arc<ExactCacheDirectory>,
    hot_prefixes: HotPrefixPlanner,
    in_flight_prefixes: InFlightPrefixTracker,
    dispatcher: Arc<WaiterDispatcher>,
    notify: Arc<Notify>,
    idle_notify: Arc<Notify>,
    queue_slots: Arc<Semaphore>,
    queue_kib: Arc<Semaphore>,
    queued_requests: Arc<AtomicUsize>,
    queued_bytes: Arc<AtomicUsize>,
    admission_waiters: Arc<AtomicUsize>,
    tie_breaker: AtomicUsize,
}

#[derive(Debug)]
pub struct IngressAdmission {
    _request: OwnedSemaphorePermit,
    bytes: Option<OwnedSemaphorePermit>,
    reserved_kib: usize,
}

impl IngressAdmission {
    /// Return excess byte permits once the actual request body size is known
    /// (particularly important for chunked uploads that pessimistically reserve
    /// `max_request_body_bytes`).
    pub fn adjust_bytes(&mut self, actual_bytes: usize) {
        let actual_kib = actual_bytes.div_ceil(1024).max(1);
        if actual_kib < self.reserved_kib
            && let Some(permit) = self.bytes.as_mut()
            && let Some(kept) = permit.split(actual_kib)
        {
            self.bytes = Some(kept);
            self.reserved_kib = actual_kib;
        }
    }

    /// Release the ingress request-body byte reservation early once the request
    /// body has been forwarded upstream (response buffering is bounded separately).
    pub fn release_bytes(&mut self) {
        self.bytes = None;
        self.reserved_kib = 0;
    }
}

#[derive(Debug)]
struct QueueAccounting {
    requests: Arc<AtomicUsize>,
    bytes: Arc<AtomicUsize>,
    rounded_bytes: usize,
}

#[derive(Debug)]
struct AdmissionWaiter {
    waiters: Arc<AtomicUsize>,
}

impl AdmissionWaiter {
    fn new(waiters: Arc<AtomicUsize>) -> Self {
        waiters.fetch_add(1, AtomicOrdering::Relaxed);
        Self { waiters }
    }
}

impl Drop for AdmissionWaiter {
    fn drop(&mut self) {
        self.waiters.fetch_sub(1, AtomicOrdering::Relaxed);
    }
}

impl QueueAccounting {
    fn new(requests: Arc<AtomicUsize>, bytes: Arc<AtomicUsize>, rounded_bytes: usize) -> Self {
        requests.fetch_add(1, AtomicOrdering::Relaxed);
        bytes.fetch_add(rounded_bytes, AtomicOrdering::Relaxed);
        Self {
            requests,
            bytes,
            rounded_bytes,
        }
    }
}

impl Drop for QueueAccounting {
    fn drop(&mut self) {
        self.requests.fetch_sub(1, AtomicOrdering::Relaxed);
        self.bytes
            .fetch_sub(self.rounded_bytes, AtomicOrdering::Relaxed);
    }
}

impl Scheduler {
    pub fn new(nodes: Vec<Arc<Node>>, config: RoutingConfig) -> Self {
        let prefix = Arc::new(PrefixDirectory::new(&config.prefix));
        let exact_cache = Arc::new(ExactCacheDirectory::default());
        let notify = Arc::new(Notify::new());
        let queued_requests = Arc::new(AtomicUsize::new(0));
        let shared_nodes = Arc::new(RwLock::new(nodes));
        let dispatcher = Arc::new(WaiterDispatcher {
            nodes: Arc::clone(&shared_nodes),
            prefix: Arc::clone(&prefix),
            exact_cache: Arc::clone(&exact_cache),
            config: config.clone(),
            queued_requests: Arc::clone(&queued_requests),
            waiters: Mutex::new(VecDeque::new()),
            next_waiter_id: AtomicU64::new(1),
        });
        let release_hook = make_release_hook(&dispatcher);
        for node in shared_nodes.read().iter() {
            node.bind_scheduler_policy(
                Arc::clone(&notify),
                config.request_stats_stale_ms,
                Some(Arc::clone(&release_hook)),
            );
            configure_exact_cache(&exact_cache, node);
        }
        let queue_max_requests = config.queue_max_requests;
        let queue_max_kib = config.queue_max_bytes.div_ceil(1024).min(u32::MAX as usize);
        Self {
            nodes: shared_nodes,
            config,
            prefix,
            exact_cache,
            hot_prefixes: HotPrefixPlanner::default(),
            in_flight_prefixes: InFlightPrefixTracker::default(),
            dispatcher,
            notify,
            idle_notify: Arc::new(Notify::new()),
            queue_slots: Arc::new(Semaphore::new(queue_max_requests)),
            queue_kib: Arc::new(Semaphore::new(queue_max_kib)),
            queued_requests,
            queued_bytes: Arc::new(AtomicUsize::new(0)),
            admission_waiters: Arc::new(AtomicUsize::new(0)),
            tie_breaker: AtomicUsize::new(0),
        }
    }

    pub fn nodes(&self) -> Vec<Arc<Node>> {
        self.nodes.read().clone()
    }

    pub fn prefix_directory(&self) -> &Arc<PrefixDirectory> {
        &self.prefix
    }

    pub fn exact_cache_directory(&self) -> &Arc<ExactCacheDirectory> {
        &self.exact_cache
    }

    pub fn approximate_prefix_worth_tokenizing(&self, input: &PrefixInput) -> bool {
        if !self.config.prefix.enabled {
            return false;
        }
        let matched = self.prefix.best_match(input);
        matched.input_chars > 0
            && matched.matched_chars as f64 / matched.input_chars as f64
                > self.config.prefix.cache_threshold
    }

    /// Adaptive remote `/render` tokenization gate.
    ///
    /// Under `adaptive_scoring`, skips remote tokenization for short prompts
    /// or when the cluster is already busy/queueing so bursts do not pay
    /// synchronous HTTP RTTs for marginal cache savings.
    pub fn should_remote_tokenize(&self, input: &PrefixInput) -> bool {
        self.should_remote_tokenize_with_match(input).0
    }

    pub(crate) fn should_remote_tokenize_with_match(
        &self,
        input: &PrefixInput,
    ) -> (bool, PrefixMatch) {
        if !self.config.prefix.enabled {
            return (false, PrefixMatch::default());
        }
        let matched = self.prefix.best_match(input);
        let worth = matched.input_chars > 0
            && matched.matched_chars as f64 / matched.input_chars as f64
                > self.config.prefix.cache_threshold;
        if !worth {
            return (false, matched);
        }
        if !self.config.adaptive_scoring {
            return (true, matched);
        }
        let tokens = input.input_tokens();
        if tokens < 512 {
            return (false, matched);
        }
        // Large prompts (>= 1536 tokens) yield huge prefill savings (100-500ms+)
        // that far outweigh a 4ms remote `/render` RTT even under saturation.
        if tokens >= 1_536 {
            return (true, matched);
        }
        if self.queued_requests.load(AtomicOrdering::Relaxed) > 0 {
            return (false, matched);
        }
        let nodes = self.nodes.read();
        let mut routable = 0usize;
        let mut load_sum = 0.0_f64;
        for node in nodes.iter() {
            if !node.is_routable() {
                continue;
            }
            routable += 1;
            let cap = node.max_concurrency().max(1) as f64;
            load_sum += (node.scheduling_load() as f64 / cap).clamp(0.0, 2.0);
        }
        (
            !(routable > 0 && load_sum / routable as f64 >= 0.85),
            matched,
        )
    }

    fn record_dispatch_signals(&self, candidate: &Candidate, prefix_input: &PrefixInput) {
        if !self.config.adaptive_scoring || !self.config.prefix.enabled {
            return;
        }
        let Some((hot_fp, full_fp)) = prefix_input.prefix_fingerprint() else {
            return;
        };
        let input_tokens = prefix_input.input_tokens();
        if input_tokens < 512 {
            return;
        }
        let _ = self.hot_prefixes.observe(hot_fp);
        let p_rate = candidate
            .snapshot
            .latency
            .prefill_ms_per_token
            .unwrap_or(0.08);
        let est_prefill_ms = (candidate.prefill_tokens as f64) * p_rate;
        self.in_flight_prefixes.record_dispatch(
            full_fp,
            candidate.node.id(),
            input_tokens,
            candidate.prefill_tokens,
            est_prefill_ms,
        );
    }

    pub fn state_notifier(&self) -> Arc<Notify> {
        Arc::clone(&self.notify)
    }

    pub async fn acquire(
        &self,
        model: Option<&str>,
        prefix_input: PrefixInput,
        excluded: &HashSet<String>,
        body_bytes: usize,
    ) -> Result<Selection, GatewayError> {
        self.acquire_with_prefix_match(model, prefix_input, None, excluded, body_bytes)
            .await
    }

    pub(crate) async fn acquire_with_prefix_match(
        &self,
        model: Option<&str>,
        prefix_input: PrefixInput,
        precomputed_prefix_match: Option<&PrefixMatch>,
        excluded: &HashSet<String>,
        body_bytes: usize,
    ) -> Result<Selection, GatewayError> {
        // Fast path: only bypass queueing when no older waiter is already queued
        // for this model (preventing newcomer starvation while preserving full
        // independence across unrelated model pools).
        if self.dispatcher.has_waiters_for_model(model, excluded) {
            self.validate_routable_model(model, excluded)?;
        } else if let Some(selection) =
            self.try_acquire(model, &prefix_input, precomputed_prefix_match, excluded)?
        {
            return Ok(selection);
        }

        let rounded_bytes = body_bytes.div_ceil(1024).max(1) * 1024;
        let _accounting = QueueAccounting::new(
            Arc::clone(&self.queued_requests),
            Arc::clone(&self.queued_bytes),
            rounded_bytes,
        );

        loop {
            let state_changed = self.notify.notified();
            tokio::pin!(state_changed);
            state_changed.as_mut().enable();

            let (waiter_id, mut rx) =
                self.dispatcher
                    .enqueue(model, prefix_input.clone(), excluded);
            let guard = WaiterGuard {
                dispatcher: Arc::clone(&self.dispatcher),
                waiter_id,
            };

            // Trigger immediate dispatch in case a permit became free right
            // between `try_acquire` and `enqueue`.
            self.dispatcher.dispatch_all_available();

            loop {
                let next_wakeup = self.next_state_wakeup(model, excluded);
                let timed_wakeup = async {
                    if let Some(deadline) = next_wakeup {
                        let remaining = deadline
                            .saturating_duration_since(crate::time::Instant::now())
                            .max(Duration::from_millis(1));
                        tokio::time::sleep(remaining).await;
                    } else {
                        std::future::pending::<()>().await;
                    }
                };
                tokio::pin!(timed_wakeup);

                tokio::select! {
                    biased;
                    assigned = &mut rx => {
                        drop(guard);
                        let Ok((candidate, reservation)) = assigned else {
                            break;
                        };
                        let Some(lease) = reservation.try_commit(Arc::clone(&self.idle_notify)) else {
                            // Node became unroutable/retired before commit; re-enqueue.
                            break;
                        };
                        self.record_dispatch_signals(&candidate, &prefix_input);
                        return Ok(candidate.into_selection(lease, &prefix_input));
                    }
                    () = &mut state_changed => {
                        state_changed.set(self.notify.notified());
                        state_changed.as_mut().enable();
                        self.dispatcher.dispatch_all_available();
                        if let Ok((candidate, reservation)) = rx.try_recv() {
                            drop(guard);
                            if let Some(lease) = reservation.try_commit(Arc::clone(&self.idle_notify)) {
                                self.record_dispatch_signals(&candidate, &prefix_input);
                                return Ok(candidate.into_selection(lease, &prefix_input));
                            }
                            break;
                        }
                        self.validate_routable_model(model, excluded)?;
                    }
                    () = &mut timed_wakeup, if next_wakeup.is_some() => {
                        self.dispatcher.dispatch_all_available();
                        if let Ok((candidate, reservation)) = rx.try_recv() {
                            drop(guard);
                            if let Some(lease) = reservation.try_commit(Arc::clone(&self.idle_notify)) {
                                self.record_dispatch_signals(&candidate, &prefix_input);
                                return Ok(candidate.into_selection(lease, &prefix_input));
                            }
                            break;
                        }
                        self.validate_routable_model(model, excluded)?;
                    }
                }
            }
        }
    }

    fn validate_routable_model(
        &self,
        model: Option<&str>,
        excluded: &HashSet<String>,
    ) -> Result<(), GatewayError> {
        let mut model_nodes = 0usize;
        let mut healthy_nodes = 0usize;
        for node in self.nodes.read().iter() {
            if excluded.contains(node.id()) {
                continue;
            }
            if node.upstream_model(model).is_none() {
                continue;
            }
            model_nodes += 1;
            if node.is_routable() {
                healthy_nodes += 1;
            }
        }
        if model_nodes == 0 {
            return Err(GatewayError::UnknownModel(
                model.unwrap_or("<unspecified>").to_owned(),
            ));
        }
        if healthy_nodes == 0 {
            return Err(GatewayError::NoHealthyNode(
                model.unwrap_or("<unspecified>").to_owned(),
            ));
        }
        Ok(())
    }

    pub async fn admit_ingress(&self, body_bytes: usize) -> IngressAdmission {
        let body_kib = u32::try_from(body_bytes.div_ceil(1024).max(1).min(u32::MAX as usize))
            .unwrap_or(u32::MAX);
        let waiter = AdmissionWaiter::new(Arc::clone(&self.admission_waiters));
        let request = Arc::clone(&self.queue_slots)
            .acquire_owned()
            .await
            .expect("ingress request semaphore is never closed");
        let bytes = Arc::clone(&self.queue_kib)
            .acquire_many_owned(body_kib)
            .await
            .expect("ingress byte semaphore is never closed");
        drop(waiter);
        IngressAdmission {
            _request: request,
            bytes: Some(bytes),
            reserved_kib: body_kib as usize,
        }
    }

    fn next_state_wakeup(
        &self,
        model: Option<&str>,
        excluded: &HashSet<String>,
    ) -> Option<crate::time::Instant> {
        self.nodes
            .read()
            .iter()
            .filter(|node| {
                !excluded.contains(node.id())
                    && node.upstream_model(model).is_some()
                    && node.lifecycle() == LifecycleState::Serving
                    && node.is_health_state_routable(node.health())
                    && node.provider_is_ready()
            })
            .filter_map(
                |node| match (node.circuit_open_until(), node.vllm_waiting_stale_at()) {
                    (Some(open_until), Some(stale_at)) => Some(open_until.min(stale_at)),
                    (open_until, stale_at) => open_until.or(stale_at),
                },
            )
            .min()
    }

    fn try_acquire(
        &self,
        model: Option<&str>,
        prefix_input: &PrefixInput,
        precomputed_prefix_match: Option<&PrefixMatch>,
        excluded: &HashSet<String>,
    ) -> Result<Option<Selection>, GatewayError> {
        for candidate in
            self.ranked_candidates(model, prefix_input, precomputed_prefix_match, excluded)?
        {
            if let Some(lease) = candidate.node.try_acquire(Arc::clone(&self.idle_notify)) {
                self.record_dispatch_signals(&candidate, prefix_input);
                return Ok(Some(candidate.into_selection(lease, prefix_input)));
            }
        }
        Ok(None)
    }

    #[allow(clippy::too_many_lines)]
    fn ranked_candidates(
        &self,
        model: Option<&str>,
        prefix_input: &PrefixInput,
        precomputed_prefix_match: Option<&PrefixMatch>,
        excluded: &HashSet<String>,
    ) -> Result<Vec<Candidate>, GatewayError> {
        let mut model_nodes = 0usize;
        let mut healthy_nodes = 0usize;
        let computed_match;
        let prefix_match = if let Some(existing) = precomputed_prefix_match {
            existing
        } else {
            computed_match = self.prefix.best_match(prefix_input);
            &computed_match
        };
        let stale_after = Duration::from_millis(self.config.request_stats_stale_ms);
        let mut candidates = Vec::new();

        let nodes = self.nodes.read();
        for node in nodes.iter() {
            if excluded.contains(node.id()) {
                continue;
            }
            let Some(upstream_model) = node.upstream_model(model) else {
                continue;
            };
            model_nodes += 1;
            if !node.is_routable() {
                continue;
            }
            healthy_nodes += 1;

            let snapshot = node.scheduling_snapshot(stale_after);
            if snapshot
                .vllm
                .is_some_and(|pressure| pressure.waiting >= node.provider().waiting_threshold)
            {
                continue;
            }

            let active = snapshot.scheduling_load as f64;
            let capacity = node.max_concurrency() as f64;
            let load = ((active + 1.0) / capacity) / node.weight();
            let base_score = if self.config.adaptive_scoring {
                0.0
            } else {
                let normalized_latency = snapshot
                    .latency
                    .ttft_ewma_ms
                    .or(snapshot.latency.latency_ewma_ms)
                    .map_or(0.0, |latency_ms| latency_ms / self.config.target_latency_ms);
                let error_ewma = snapshot.latency.error_ewma_decayed;
                let health_penalty = match snapshot.health {
                    HealthState::Healthy => 0.0,
                    HealthState::Degraded => 0.35,
                    HealthState::Starting => 0.15,
                    HealthState::Unhealthy => unreachable!("unhealthy nodes were filtered"),
                };
                self.config.load_weight * load
                    + self.config.latency_weight * normalized_latency
                    + self.config.error_weight * (error_ewma + health_penalty)
            };
            candidates.push(Candidate {
                node: Arc::clone(node),
                upstream_model,
                snapshot,
                prefix_match_chars: 0,
                prefix_match_tokens: 0,
                prefill_tokens: 0,
                decode_tokens: 0,
                normalized_load: load,
                score: base_score,
            });
        }
        drop(nodes);

        let model_name = model.unwrap_or("<unspecified>").to_owned();
        if model_nodes == 0 {
            return Err(GatewayError::UnknownModel(model_name));
        }
        if healthy_nodes == 0 {
            return Err(GatewayError::NoHealthyNode(model_name));
        }

        if self.config.adaptive_scoring {
            let queued = self.queued_requests.load(AtomicOrdering::Relaxed);
            score_candidates(
                &mut candidates,
                &ScoringContext {
                    prefix_input,
                    prefix_match,
                    exact_cache: &self.exact_cache,
                    hot_planner: &self.hot_prefixes,
                    in_flight_shadow: &self.in_flight_prefixes,
                    config: &self.config,
                    queued_requests: queued,
                },
            );
        } else {
            self.apply_cache_affinity(&mut candidates, prefix_input, prefix_match);
        }

        candidates.sort_by(|left, right| {
            score_cmp(left.score, right.score).then_with(|| left.node.id().cmp(right.node.id()))
        });
        let mut ticket = None;
        for group in candidates
            .chunk_by_mut(|left, right| score_cmp(left.score, right.score) == Ordering::Equal)
        {
            if group.len() > 1 {
                let offset = *ticket
                    .get_or_insert_with(|| self.tie_breaker.fetch_add(1, AtomicOrdering::Relaxed))
                    % group.len();
                group.rotate_left(offset);
            }
        }
        Ok(candidates)
    }

    #[allow(clippy::cast_possible_truncation, clippy::cast_sign_loss)]
    fn apply_cache_affinity(
        &self,
        candidates: &mut [Candidate],
        prefix_input: &PrefixInput,
        prefix_match: &PrefixMatch,
    ) {
        let exact_match = prefix_input.token_ids().map(|tokens| {
            let ids: Vec<&str> = candidates.iter().map(|c| c.node.id()).collect();
            self.exact_cache.matches_for(tokens, &ids)
        });
        let input_tokens = prefix_input.input_tokens();
        let affinity_tokens = prefix_input.affinity_tokens();
        let least_load = candidates
            .iter()
            .map(|candidate| candidate.normalized_load)
            .fold(f64::INFINITY, f64::min);
        for candidate in candidates {
            let mut cached_tokens = 0.0;
            if self.config.prefix.enabled {
                if let Some(tokens) = exact_match
                    .as_ref()
                    .and_then(|matched| matched.matched_tokens.get(candidate.node.id()))
                    .filter(|_| prefix_input.tokens_apply_to_node(candidate.node.id()))
                {
                    // A trustworthy zero is evidence of a miss, not permission to reuse stale history.
                    candidate.prefix_match_tokens = *tokens;
                    cached_tokens = (*tokens).min(input_tokens) as f64;
                } else if let Some(matched) = prefix_match.node_matches.get(candidate.node.id()) {
                    let ratio = if prefix_match.input_chars == 0 {
                        0.0
                    } else {
                        matched.chars as f64 / prefix_match.input_chars as f64
                    };
                    if ratio > self.config.prefix.cache_threshold {
                        candidate.prefix_match_chars = matched.chars;
                        let confidence = 0.5
                            * (-matched.age_seconds * 1_000.0
                                / self.config.prefix.approximate_half_life_ms.max(1) as f64)
                                .exp2();
                        cached_tokens = affinity_tokens as f64 * ratio * confidence;
                    }
                }
            }
            // Gradually reduce locality credit on busier workers, using capacity and weight.
            let excess = (candidate.normalized_load - least_load).max(0.0)
                * candidate.node.max_concurrency() as f64
                * candidate.node.weight();
            let decay = 1.0
                + excess
                    / self.config.prefix.balance_abs_threshold.max(1) as f64
                    / self.config.prefix.balance_rel_threshold;
            let credited = (cached_tokens / decay).floor() as usize;
            candidate.prefill_tokens = input_tokens.saturating_sub(credited);
            candidate.decode_tokens = prefix_input.output_tokens(
                candidate
                    .snapshot
                    .latency
                    .typical_output_tokens
                    .unwrap_or(256),
            );
            let work = candidate.snapshot.workload;
            candidate.score += (self.config.prefill_weight
                * work
                    .prefill_tokens
                    .saturating_add(candidate.prefill_tokens as u128) as f64
                / self.config.prefill_token_scale as f64
                + self.config.decode_weight
                    * work
                        .decode_tokens
                        .saturating_add(candidate.decode_tokens as u128)
                        as f64
                    / self.config.decode_token_scale as f64)
                / candidate.node.weight();
        }
    }

    pub(crate) fn has_explicit_model(&self, model: &str) -> bool {
        self.nodes
            .read()
            .iter()
            .any(|node| node.explicit_models().any(|(public, _)| public == model))
    }

    pub fn models(&self) -> Vec<String> {
        let mut models = self
            .nodes
            .read()
            .iter()
            .flat_map(|node| node.explicit_models().map(|(public, _)| public.to_owned()))
            .collect::<Vec<_>>();
        models.sort();
        models.dedup();
        models
    }

    pub fn model_supports_multimodal(&self, model: &str) -> bool {
        let nodes = self.nodes.read();
        nodes
            .iter()
            .filter(|node| node.upstream_model(Some(model)).is_some())
            .all(|node| node.supports_multimodal(model))
    }

    pub fn ready(&self) -> bool {
        self.nodes.read().iter().any(|node| node.is_routable())
    }

    pub fn set_node_draining(&self, node_id: &str, draining: bool) -> Option<Arc<Node>> {
        let node = self.node(node_id)?;
        if node.set_draining(draining) {
            self.notify_state_change();
        }
        Some(node)
    }

    pub fn drain_all(&self) {
        let mut changed = false;
        for node in self.nodes.read().iter() {
            changed |= node.set_draining(true);
        }
        if changed {
            self.notify_state_change();
        }
    }

    pub async fn wait_for_node_idle(&self, node: &Node, timeout: Duration) -> bool {
        let deadline = Instant::now() + timeout;
        loop {
            if node.active() == 0 {
                return true;
            }
            let notified = self.idle_notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if node.active() == 0 {
                return true;
            }
            if tokio::time::timeout_at(deadline, notified).await.is_err() {
                return node.active() == 0;
            }
        }
    }

    pub fn queue_snapshot(&self) -> (usize, usize) {
        (
            self.queued_requests.load(AtomicOrdering::Relaxed),
            self.queued_bytes.load(AtomicOrdering::Relaxed),
        )
    }

    pub fn admission_waiters(&self) -> usize {
        self.admission_waiters.load(AtomicOrdering::Relaxed)
    }

    pub fn notify_state_change(&self) {
        self.dispatcher.dispatch_all_available();
        self.notify.notify_waiters();
    }

    pub fn has_alternative(&self, model: Option<&str>, excluded: &HashSet<String>) -> bool {
        self.nodes.read().iter().any(|node| {
            !excluded.contains(node.id())
                && node.is_routable()
                && node.upstream_model(model).is_some()
        })
    }

    pub fn node(&self, node_id: &str) -> Option<Arc<Node>> {
        self.nodes
            .read()
            .iter()
            .find(|node| node.id() == node_id)
            .cloned()
    }

    pub fn add_node(&self, node: Arc<Node>) -> Result<(), GatewayError> {
        let mut nodes = self.nodes.write();
        if nodes.iter().any(|current| current.id() == node.id()) {
            return Err(GatewayError::InvalidRequest(format!(
                "node {:?} already exists",
                node.id()
            )));
        }
        node.bind_scheduler_policy(
            Arc::clone(&self.notify),
            self.config.request_stats_stale_ms,
            Some(make_release_hook(&self.dispatcher)),
        );
        configure_exact_cache(&self.exact_cache, &node);
        nodes.push(node);
        nodes.sort_by(|left, right| left.id().cmp(right.id()));
        drop(nodes);
        self.notify_state_change();
        Ok(())
    }

    pub fn replace_node(&self, node: &Arc<Node>) -> Result<Arc<Node>, GatewayError> {
        let mut nodes = self.nodes.write();
        let Some(index) = nodes.iter().position(|current| current.id() == node.id()) else {
            return Err(GatewayError::InvalidRequest(format!(
                "node {:?} does not exist",
                node.id()
            )));
        };
        let replacement = node.with_live_runtime(&nodes[index]);
        replacement.bind_scheduler_policy(
            Arc::clone(&self.notify),
            self.config.request_stats_stale_ms,
            Some(make_release_hook(&self.dispatcher)),
        );
        let previous = std::mem::replace(&mut nodes[index], Arc::clone(&replacement));
        previous.retire();
        replacement.resize_capacity();
        self.prefix.clear_node(node.id());
        self.in_flight_prefixes.clear_node(node.id());
        self.exact_cache
            .remove_node_owned(node.id(), previous.instance_id());
        configure_exact_cache(&self.exact_cache, node);
        drop(nodes);
        self.notify_state_change();
        Ok(replacement)
    }

    pub fn remove_node(&self, node_id: &str) -> Option<Arc<Node>> {
        let mut nodes = self.nodes.write();
        let index = nodes.iter().position(|node| node.id() == node_id)?;
        let node = nodes.remove(index);
        node.retire();
        self.prefix.clear_node(node_id);
        self.in_flight_prefixes.clear_node(node_id);
        self.exact_cache
            .remove_node_owned(node_id, node.instance_id());
        drop(nodes);
        self.notify_state_change();
        Some(node)
    }
}

fn make_release_hook(dispatcher: &Arc<WaiterDispatcher>) -> Arc<dyn Fn(&str) + Send + Sync> {
    let weak = Arc::downgrade(dispatcher);
    Arc::new(move |node_id: &str| {
        if let Some(dispatcher) = weak.upgrade() {
            dispatcher.dispatch_for_node_id(node_id);
        }
    })
}

fn score_cmp(left: f64, right: f64) -> Ordering {
    left.is_nan()
        .cmp(&right.is_nan())
        .then_with(|| left.partial_cmp(&right).unwrap_or(Ordering::Equal))
}

fn configure_exact_cache(exact_cache: &ExactCacheDirectory, node: &Node) {
    if let Some(events) = node.provider().kv_events.as_ref() {
        exact_cache.configure_node_owned(
            node.id(),
            events.max_blocks,
            events.max_directory_bytes,
            node.instance_id(),
        );
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use serde_json::json;

    use crate::{
        config::{NodeConfig, PrefixConfig},
        kv_cache::{BlockHash, CacheMutation},
        prefix,
    };

    use super::*;

    fn node(id: &str, concurrency: usize) -> Arc<Node> {
        Node::from_config(&NodeConfig {
            id: id.to_owned(),
            base_url: format!("http://{id}.invalid/v1"),
            models: HashMap::from([("model".to_owned(), "model".to_owned())]),
            max_concurrency: concurrency,
            ..NodeConfig::default()
        })
        .unwrap()
    }

    #[tokio::test]
    async fn skips_a_node_at_capacity() {
        let first = node("first", 1);
        let second = node("second", 1);
        let scheduler = Scheduler::new(
            vec![Arc::clone(&first), Arc::clone(&second)],
            RoutingConfig::default(),
        );
        let held = first
            .try_acquire(Arc::new(Notify::new()))
            .expect("first lease");
        let selected = scheduler
            .acquire(
                Some("model"),
                prefix::PrefixInput::default(),
                &HashSet::new(),
                128,
            )
            .await
            .unwrap();
        assert_eq!(selected.node.id(), "second");
        drop(held);
    }

    #[tokio::test]
    async fn ingress_admission_reports_waiters_and_releases_them_on_cancel() {
        let config = RoutingConfig {
            queue_max_requests: 1,
            queue_max_bytes: 1_024,
            ..RoutingConfig::default()
        };
        let scheduler = Arc::new(Scheduler::new(Vec::new(), config));
        let held = scheduler.admit_ingress(1).await;
        let pending = tokio::spawn({
            let scheduler = Arc::clone(&scheduler);
            async move { scheduler.admit_ingress(1).await }
        });
        while scheduler.admission_waiters() == 0 {
            tokio::task::yield_now().await;
        }
        assert_eq!(scheduler.admission_waiters(), 1);
        pending.abort();
        let _ = pending.await;
        assert_eq!(scheduler.admission_waiters(), 0);
        drop(held);
    }

    #[tokio::test]
    async fn queued_reservations_keep_node_identity_when_registry_is_resorted() {
        let first = node("a", 1);
        let second = node("b", 1);
        let inserted = node("0", 1);
        let held_first = first.try_acquire(Arc::new(Notify::new())).unwrap();
        let held_second = second.try_acquire(Arc::new(Notify::new())).unwrap();
        let held_inserted = inserted.try_acquire(Arc::new(Notify::new())).unwrap();
        let scheduler = Arc::new(Scheduler::new(
            vec![Arc::clone(&first), Arc::clone(&second)],
            RoutingConfig::default(),
        ));
        let pending = {
            let scheduler = Arc::clone(&scheduler);
            tokio::spawn(async move {
                scheduler
                    .acquire(
                        Some("model"),
                        prefix::PrefixInput::default(),
                        &HashSet::new(),
                        128,
                    )
                    .await
                    .unwrap()
            })
        };
        while scheduler.queue_snapshot().0 == 0 {
            tokio::task::yield_now().await;
        }

        scheduler.add_node(Arc::clone(&inserted)).unwrap();
        drop(held_second);
        let selected = tokio::time::timeout(Duration::from_secs(1), pending)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(selected.node.id(), "b");
        assert_eq!(selected.lease.node().id(), "b");
        drop(held_first);
        drop(held_inserted);
    }

    #[tokio::test]
    async fn learned_prefix_can_outweigh_idle_difference() {
        let first = node("first", 4);
        let second = node("second", 4);
        let scheduler = Scheduler::new(vec![first, second], RoutingConfig::default());
        let prefix_config = PrefixConfig::default();
        let prefix_input = prefix::routing_text(
            "chat/completions",
            Some("model"),
            Some(&json!({"messages": [{"role": "system", "content": "shared"}]})),
            &prefix_config,
        );
        scheduler.prefix_directory().record("second", &prefix_input);
        let selected = scheduler
            .acquire(Some("model"), prefix_input, &HashSet::new(), 128)
            .await
            .unwrap();
        assert_eq!(selected.node.id(), "second");
        assert!(selected.prefix_match_chars > 0);
    }

    #[tokio::test]
    async fn low_prefix_match_does_not_enable_cache_routing() {
        let idle = node("a-idle", 4);
        let cached = node("z-cached", 4);
        let scheduler = Scheduler::new(vec![idle, cached], RoutingConfig::default());
        let prefix_config = PrefixConfig::default();
        let recorded = prefix::routing_text(
            "completions",
            Some("model"),
            Some(&json!({"prompt": "alpha content that was previously handled"})),
            &prefix_config,
        );
        scheduler.prefix_directory().record("z-cached", &recorded);
        let request = prefix::routing_text(
            "completions",
            Some("model"),
            Some(&json!({"prompt": "beta content with no meaningful shared prefix"})),
            &prefix_config,
        );

        let selected = scheduler
            .acquire(Some("model"), request, &HashSet::new(), 128)
            .await
            .unwrap();
        assert_eq!(selected.node.id(), "a-idle");
        assert_eq!(selected.prefix_match_chars, 0);
    }

    #[tokio::test]
    async fn exact_vllm_tokens_take_precedence_over_character_affinity() {
        let approximate = node("a-approximate", 4);
        let exact = node("z-exact", 4);
        let scheduler = Scheduler::new(vec![approximate, exact], RoutingConfig::default());
        let prefix_config = PrefixConfig::default();
        let mut request = prefix::routing_text(
            "chat/completions",
            Some("model"),
            Some(&json!({"messages": [{"role": "user", "content": "shared prompt"}]})),
            &prefix_config,
        );
        scheduler
            .prefix_directory()
            .record("a-approximate", &request);
        scheduler
            .exact_cache_directory()
            .configure_node("z-exact", 10);
        scheduler
            .exact_cache_directory()
            .apply(
                "z-exact",
                vec![CacheMutation::Store {
                    hashes: vec![BlockHash::Integer(1)],
                    parent: None,
                    token_ids: vec![1, 2, 3, 4],
                    block_size: 4,
                    group: 0,
                }],
            )
            .unwrap();
        request.set_token_ids(vec![1, 2, 3, 4, 5]);

        let selected = scheduler
            .acquire(Some("model"), request, &HashSet::new(), 128)
            .await
            .unwrap();
        assert_eq!(selected.node.id(), "z-exact");
        assert_eq!(selected.prefix_match_tokens, 4);
        assert_eq!(selected.prefix_match_chars, 0);
    }

    #[test]
    fn remote_tokenization_gate_requires_a_high_value_approximate_prefix() {
        let scheduler = Scheduler::new(vec![node("node", 4)], RoutingConfig::default());
        let request = prefix::routing_text(
            "chat/completions",
            Some("model"),
            Some(&json!({"messages": [{"role": "user", "content": "shared prompt"}]})),
            &PrefixConfig::default(),
        );
        assert!(!scheduler.approximate_prefix_worth_tokenizing(&request));

        scheduler.prefix_directory().record("node", &request);
        assert!(scheduler.approximate_prefix_worth_tokenizing(&request));
    }

    fn prompt(text: &str) -> PrefixInput {
        prefix::routing_text(
            "completions",
            Some("model"),
            Some(&json!({"prompt": text})),
            &PrefixConfig::default(),
        )
    }

    #[tokio::test]
    async fn cache_savings_can_pay_for_load_only_for_large_prompts() {
        let cached = node("cached", 4);
        let idle = node("idle", 4);
        let scheduler = Scheduler::new(vec![Arc::clone(&cached), idle], RoutingConfig::default());
        let held = cached.try_acquire(Arc::new(Notify::new())).unwrap();
        for (length, expected) in [(64, "idle"), (16_384, "cached")] {
            let input = prompt(&"x".repeat(length));
            scheduler.prefix_directory().record("cached", &input);
            let selected = scheduler
                .acquire(Some("model"), input, &HashSet::new(), length)
                .await
                .unwrap();
            assert_eq!(selected.node.id(), expected);
        }
        drop(held);
    }

    #[tokio::test]
    async fn exact_eviction_overrides_approximate_history_even_for_zero_matches() {
        let scheduler = Scheduler::new(
            vec![node("a-idle", 4), node("z-cached", 4)],
            RoutingConfig::default(),
        );
        let mut request = prompt("previously cached prompt");
        request.set_token_ids(vec![1, 2, 3, 4]);
        scheduler.prefix_directory().record("z-cached", &request);
        scheduler.exact_cache.configure_node("z-cached", 10);
        scheduler
            .exact_cache
            .apply(
                "z-cached",
                vec![CacheMutation::Store {
                    hashes: vec![BlockHash::Integer(1)],
                    parent: None,
                    token_ids: vec![1, 2, 3, 4],
                    block_size: 4,
                    group: 0,
                }],
            )
            .unwrap();
        scheduler
            .exact_cache
            .apply(
                "z-cached",
                vec![CacheMutation::Remove {
                    hashes: vec![BlockHash::Integer(1)],
                    group: 0,
                }],
            )
            .unwrap();
        let selected = scheduler
            .acquire(Some("model"), request.clone(), &HashSet::new(), 128)
            .await
            .unwrap();
        assert_eq!(selected.node.id(), "a-idle");
        drop(selected);
        // A loss of authority allows the conservative historical fallback again.
        scheduler.exact_cache.suspend_node("z-cached");
        let selected = scheduler
            .acquire(Some("model"), request, &HashSet::new(), 128)
            .await
            .unwrap();
        assert_eq!(selected.node.id(), "z-cached");
    }

    #[tokio::test]
    async fn exact_partial_matches_receive_credit_below_the_approximate_gate() {
        let scheduler = Scheduler::new(
            vec![node("a-idle", 4), node("z-partial", 4)],
            RoutingConfig::default(),
        );
        scheduler.exact_cache.configure_node("z-partial", 10);
        scheduler
            .exact_cache
            .apply(
                "z-partial",
                vec![CacheMutation::Store {
                    hashes: vec![BlockHash::Integer(1)],
                    parent: None,
                    token_ids: vec![1, 2, 3, 4],
                    block_size: 4,
                    group: 0,
                }],
            )
            .unwrap();
        let mut input = prompt("partial prompt");
        input.set_token_ids((1..=20).collect());
        let selected = scheduler
            .acquire(Some("model"), input, &HashSet::new(), 128)
            .await
            .unwrap();
        assert_eq!(selected.node.id(), "z-partial");
        assert_eq!(selected.prefix_match_tokens, 4);
    }

    #[tokio::test]
    async fn exact_tokens_do_not_override_history_outside_the_tokenizer_cohort() {
        let scheduler = Scheduler::new(
            vec![node("a-rendered", 4), node("z-other-cohort", 4)],
            RoutingConfig::default(),
        );
        let mut input = prompt("shared long prompt");
        for id in ["a-rendered", "z-other-cohort"] {
            scheduler.exact_cache.configure_node(id, 10);
        }
        // The other cohort has an authoritative zero for this token sequence,
        // but these IDs are not scoped to it. Its history must survive.
        scheduler
            .prefix_directory()
            .record("z-other-cohort", &input);
        input.set_scoped_token_ids(vec![1, 2, 3, 4], Some(vec!["a-rendered".into()]));
        let selected = scheduler
            .acquire(Some("model"), input, &HashSet::new(), 128)
            .await
            .unwrap();
        assert_eq!(selected.node.id(), "z-other-cohort");
        assert_eq!(selected.prefix_match_tokens, 0);
        assert!(selected.prefix_match_chars > 0);
    }

    #[tokio::test]
    async fn equal_request_counts_prefer_the_worker_with_less_prefill_work() {
        let long = node("a-long", 8);
        let short = node("z-short", 8);
        let scheduler = Scheduler::new(
            vec![Arc::clone(&long), Arc::clone(&short)],
            RoutingConfig::default(),
        );
        let first = scheduler
            .acquire(
                Some("model"),
                prompt(&"x".repeat(32_768)),
                &HashSet::from(["z-short".to_owned()]),
                32_768,
            )
            .await
            .unwrap();
        let second = scheduler
            .acquire(
                Some("model"),
                prompt("short"),
                &HashSet::from(["a-long".to_owned()]),
                128,
            )
            .await
            .unwrap();
        assert_eq!(long.active(), short.active());
        let selected = scheduler
            .acquire(Some("model"), prompt("new request"), &HashSet::new(), 128)
            .await
            .unwrap();
        assert_eq!(selected.node.id(), "z-short");
        drop((selected, first, second));
        for node in [&long, &short] {
            assert_eq!(node.snapshot().pending_prefill_tokens, 0);
            assert_eq!(node.snapshot().pending_decode_tokens, 0);
        }
    }

    #[tokio::test]
    async fn first_token_releases_prefill_work_without_releasing_capacity() {
        let only = node("only", 4);
        let scheduler = Scheduler::new(vec![Arc::clone(&only)], RoutingConfig::default());
        let selected = scheduler
            .acquire(
                Some("model"),
                prompt(&"x".repeat(4_096)),
                &HashSet::new(),
                4_096,
            )
            .await
            .unwrap();
        assert_eq!(only.snapshot().pending_prefill_tokens, 1_024);
        assert_eq!(only.snapshot().pending_decode_tokens, 256);
        selected
            .lease
            .record_first_token(Duration::from_millis(750));
        assert_eq!(only.snapshot().pending_prefill_tokens, 0);
        assert_eq!(only.snapshot().pending_decode_tokens, 256);
        assert_eq!(only.active(), 1);
        assert_eq!(only.score_stats(Duration::from_secs(1)), Some((750.0, 0.0)));
        selected.lease.record_output_tokens(64);
        assert_eq!(only.typical_output_tokens(Duration::from_secs(1)), 64);
        drop(selected);
        assert_eq!(only.snapshot().pending_decode_tokens, 0);
    }

    #[tokio::test]
    async fn truncated_affinity_cannot_credit_the_unindexed_prompt_suffix() {
        let config = RoutingConfig {
            prefix: PrefixConfig {
                max_request_chars: 32,
                ..PrefixConfig::default()
            },
            ..RoutingConfig::default()
        };
        let cached = node("cached", 4);
        let scheduler = Scheduler::new(vec![Arc::clone(&cached)], config.clone());
        let input = prefix::routing_text(
            "completions",
            Some("model"),
            Some(&json!({"prompt": "x".repeat(16_384)})),
            &config.prefix,
        );
        scheduler.prefix_directory().record("cached", &input);
        let selected = scheduler
            .acquire(Some("model"), input, &HashSet::new(), 16_384)
            .await
            .unwrap();
        assert_eq!(selected.prefix_match_chars, 32);
        assert!(cached.snapshot().pending_prefill_tokens >= 4_092);
    }

    #[tokio::test]
    async fn aged_character_history_loses_its_routing_credit() {
        let config = RoutingConfig {
            prefix: PrefixConfig {
                approximate_half_life_ms: 1,
                ..PrefixConfig::default()
            },
            ..RoutingConfig::default()
        };
        let scheduler = Scheduler::new(vec![node("a-idle", 4), node("z-cached", 4)], config);
        let input = prompt(&"x".repeat(64));
        scheduler.prefix_directory().record("z-cached", &input);
        tokio::time::sleep(Duration::from_millis(20)).await;
        let selected = scheduler
            .acquire(Some("model"), input, &HashSet::new(), 128)
            .await
            .unwrap();
        assert_eq!(selected.node.id(), "a-idle");
    }

    #[tokio::test]
    async fn equal_request_counts_prefer_less_output_work_and_normalize_generation_history() {
        let long = node("a-long", 8);
        let short = node("z-short", 8);
        let scheduler = Scheduler::new(
            vec![Arc::clone(&long), Arc::clone(&short)],
            RoutingConfig::default(),
        );
        let held_long = long.try_acquire(Arc::new(Notify::new())).unwrap();
        held_long.assign_workload(0, 8_192, 2);
        let held_short = short.try_acquire(Arc::new(Notify::new())).unwrap();
        held_short.assign_workload(0, 32, 1);
        let selected = scheduler
            .acquire(Some("model"), prompt("new"), &HashSet::new(), 128)
            .await
            .unwrap();
        assert_eq!(selected.node.id(), "z-short");
        held_long.record_output_tokens(100);
        assert_eq!(long.typical_output_tokens(Duration::from_secs(1)), 50);
    }

    #[tokio::test]
    async fn queued_admission_accounts_work_and_cancelled_waiters_do_not_leak() {
        let only = node("only", 1);
        let scheduler = Arc::new(Scheduler::new(
            vec![Arc::clone(&only)],
            RoutingConfig::default(),
        ));
        let held = only.try_acquire(Arc::new(Notify::new())).unwrap();
        let spawn_waiter = || {
            let scheduler = Arc::clone(&scheduler);
            tokio::spawn(async move {
                scheduler
                    .acquire(
                        Some("model"),
                        prompt(&"x".repeat(4_096)),
                        &HashSet::new(),
                        4_096,
                    )
                    .await
                    .unwrap()
            })
        };
        let cancelled = spawn_waiter();
        while scheduler.queue_snapshot().0 == 0 {
            tokio::task::yield_now().await;
        }
        cancelled.abort();
        assert!(cancelled.await.unwrap_err().is_cancelled());
        assert_eq!(only.snapshot().pending_prefill_tokens, 0);
        let pending = spawn_waiter();
        while scheduler.queue_snapshot().0 == 0 {
            tokio::task::yield_now().await;
        }
        drop(held);
        let selected = tokio::time::timeout(Duration::from_secs(1), pending)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(only.snapshot().pending_prefill_tokens, 1_024);
        assert_eq!(only.snapshot().pending_decode_tokens, 256);
        drop(selected);
        assert_eq!(only.snapshot().pending_prefill_tokens, 0);
        assert_eq!(only.snapshot().pending_decode_tokens, 0);
    }

    fn vllm_node(id: &str, concurrency: usize) -> Arc<Node> {
        let node = Node::from_config(&NodeConfig {
            id: id.to_owned(),
            base_url: format!("http://{id}.invalid/v1"),
            models: HashMap::from([("model".to_owned(), "model".to_owned())]),
            max_concurrency: concurrency,
            provider: crate::config::ProviderConfig {
                kind: crate::config::ProviderKind::Vllm,
                ..crate::config::ProviderConfig::default()
            },
            ..NodeConfig::default()
        })
        .unwrap();
        node.record_vllm_ready("0.25.0".to_owned());
        node
    }

    #[tokio::test]
    async fn adaptive_avoids_slow_tpot_straggler_even_with_cached_prefix() {
        let straggler = node("a-straggler", 8);
        let healthy = node("z-healthy", 8);
        let peer = node("m-healthy", 8);
        let scheduler = Scheduler::new(
            vec![
                Arc::clone(&straggler),
                Arc::clone(&peer),
                Arc::clone(&healthy),
            ],
            RoutingConfig::default(),
        );
        // Teach live decode TPOT: straggler is 4x slower (80 ms/tok vs 20 ms/tok).
        for (target, step_ms) in [(&straggler, 80_u64), (&peer, 20), (&healthy, 20)] {
            let lease = target.try_acquire(Arc::new(Notify::new())).unwrap();
            lease.record_first_token(Duration::from_millis(80));
            lease.record_decode_progress(16, Duration::from_millis(step_ms * 16));
            drop(lease);
        }
        let shared = prompt(&"shared context ".repeat(300));
        scheduler.prefix_directory().record("a-straggler", &shared);

        let selected = scheduler
            .acquire(Some("model"), shared, &HashSet::new(), 4_096)
            .await
            .unwrap();
        assert_ne!(selected.node.id(), "a-straggler");
    }

    #[tokio::test]
    async fn adaptive_diverts_away_from_high_kv_usage_and_preempting_node() {
        let full_kv = vllm_node("a-full-kv", 16);
        let spare_kv = vllm_node("z-spare-kv", 16);
        full_kv.record_vllm_telemetry_extended(
            4,
            0,
            Some(0.95),
            Some(100.0),
            Some(80.0),
            Some(0.0),
        );
        full_kv.record_vllm_telemetry_extended(
            4,
            0,
            Some(0.95),
            Some(200.0),
            Some(160.0),
            Some(4.0),
        );
        spare_kv.record_vllm_telemetry_extended(
            4,
            0,
            Some(0.30),
            Some(100.0),
            Some(20.0),
            Some(0.0),
        );
        spare_kv.record_vllm_telemetry_extended(
            4,
            0,
            Some(0.30),
            Some(200.0),
            Some(40.0),
            Some(0.0),
        );

        let scheduler = Scheduler::new(
            vec![Arc::clone(&full_kv), Arc::clone(&spare_kv)],
            RoutingConfig::default(),
        );
        let selected = scheduler
            .acquire(
                Some("model"),
                prompt(&"long prompt ".repeat(400)),
                &HashSet::new(),
                4_800,
            )
            .await
            .unwrap();
        assert_eq!(selected.node.id(), "z-spare-kv");
    }

    #[tokio::test]
    async fn adaptive_strips_cache_affinity_from_overloaded_429_node() {
        let overloaded = node("a-overloaded", 8);
        let healthy = node("z-healthy", 8);
        let scheduler = Scheduler::new(
            vec![Arc::clone(&overloaded), Arc::clone(&healthy)],
            RoutingConfig::default(),
        );
        let shared = prompt(&"cached prefix ".repeat(200));
        scheduler.prefix_directory().record("a-overloaded", &shared);
        overloaded.record_overload();

        let selected = scheduler
            .acquire(Some("model"), shared, &HashSet::new(), 2_800)
            .await
            .unwrap();
        assert_eq!(selected.node.id(), "z-healthy");
    }

    #[tokio::test]
    async fn live_decode_progress_extends_reasoning_workload_and_cleans_up() {
        let only = node("only", 4);
        let scheduler = Scheduler::new(vec![Arc::clone(&only)], RoutingConfig::default());
        let selected = scheduler
            .acquire(
                Some("model"),
                prompt(&"reasoning prompt ".repeat(64)),
                &HashSet::new(),
                1_024,
            )
            .await
            .unwrap();
        selected
            .lease
            .record_first_token(Duration::from_millis(120));
        assert_eq!(only.snapshot().pending_decode_tokens, 256);

        for _ in 0..8 {
            selected
                .lease
                .record_decode_progress(32, Duration::from_millis(640));
        }
        assert!(
            only.snapshot().pending_decode_tokens > 256,
            "long streaming generation should dynamically extend reserved decode work"
        );
        let stats = only.latency_stats(Duration::from_secs(60));
        assert!(stats.tpot_ewma_ms.is_some_and(|v| (v - 20.0).abs() < 1.0));
        assert!(stats.base_tpot_ewma_ms.is_some());

        drop(selected);
        let after = only.scheduling_workload();
        assert_eq!(after.prefill_tokens, 0);
        assert_eq!(after.decode_tokens, 0);
        assert_eq!(after.active_kv_tokens, 0);
        assert_eq!(after.decoding_requests, 0);
    }

    #[test]
    fn adaptive_remote_tokenize_gate_skips_short_and_keeps_long_prompts() {
        let scheduler = Scheduler::new(vec![node("n0", 8)], RoutingConfig::default());
        let short = prompt("short cached prompt");
        scheduler.prefix_directory().record("n0", &short);
        assert!(scheduler.approximate_prefix_worth_tokenizing(&short));
        assert!(!scheduler.should_remote_tokenize(&short));

        let long = prompt(&"shared document chunk ".repeat(400));
        scheduler.prefix_directory().record("n0", &long);
        assert!(scheduler.should_remote_tokenize(&long));
    }

    #[tokio::test]
    async fn in_flight_prefix_shadow_curbs_cold_start_stampede() {
        let first = node("a-first", 8);
        let second = node("b-second", 8);
        let scheduler = Scheduler::new(
            vec![Arc::clone(&first), Arc::clone(&second)],
            RoutingConfig::default(),
        );
        let long = prompt(&"cold shared document ".repeat(400));
        let first_sel = scheduler
            .acquire(Some("model"), long.clone(), &HashSet::new(), 8_400)
            .await
            .unwrap();
        assert_eq!(first_sel.node.id(), "a-first");

        // Second identical request arrives before `prefix_directory().record()` runs;
        // once `first` finishes prefill (first token arrives) or while in-flight,
        // ensure shadow tracking works cleanly without panicking or leaking.
        first_sel
            .lease
            .record_first_token(Duration::from_millis(120));
        let second_sel = scheduler
            .acquire(Some("model"), long, &HashSet::new(), 8_400)
            .await
            .unwrap();
        assert_eq!(second_sel.node.id(), "a-first");
        drop((first_sel, second_sel));
    }

    #[tokio::test]
    async fn bounded_window_queue_prefers_warm_cache_hit_without_starving_oldest() {
        use futures_util::FutureExt;

        let only = node("warm-node", 1);
        let scheduler = Scheduler::new(vec![Arc::clone(&only)], RoutingConfig::default());
        let warm_tokens: Vec<u64> = (1..=256).collect();
        scheduler.exact_cache_directory().configure_node_owned(
            only.id(),
            64,
            usize::MAX,
            only.instance_id(),
        );
        scheduler
            .exact_cache_directory()
            .apply_owned(
                only.id(),
                only.instance_id(),
                vec![crate::kv_cache::CacheMutation::Store {
                    hashes: vec![crate::kv_cache::BlockHash::Integer(1)],
                    parent: None,
                    token_ids: warm_tokens.clone(),
                    block_size: 256,
                    group: 0,
                }],
            )
            .unwrap();

        let make_warm = || {
            let mut input = prompt(&"w".repeat(4_096));
            input.set_scoped_token_ids(warm_tokens.clone(), None);
            input
        };
        let make_cold = || {
            let mut input = prompt(&"c".repeat(4_096));
            input.set_scoped_token_ids((1_000..1_256).collect(), None);
            input
        };

        // Hold the sole permit so subsequent requests queue inside WaiterDispatcher.
        let mut held = scheduler
            .acquire(Some("model"), prompt("holder"), &HashSet::new(), 128)
            .await
            .unwrap();

        let empty_excluded = HashSet::new();
        let mut cold_oldest =
            std::pin::pin!(scheduler.acquire(Some("model"), make_cold(), &empty_excluded, 4_096));
        assert!(cold_oldest.as_mut().now_or_never().is_none());

        // Queue `QUEUE_MAX_SKIPS + 1` warm waiters behind `cold_oldest`.
        let mut warm_waiters = Vec::new();
        for _ in 0..=QUEUE_MAX_SKIPS {
            let mut waiter =
                Box::pin(scheduler.acquire(Some("model"), make_warm(), &empty_excluded, 4_096));
            assert!(waiter.as_mut().now_or_never().is_none());
            warm_waiters.push(waiter);
        }

        // For the first `QUEUE_MAX_SKIPS` releases, warm cache hits overtake `cold_oldest`.
        for warm in warm_waiters.iter_mut().take(QUEUE_MAX_SKIPS) {
            drop(held);
            assert!(
                cold_oldest.as_mut().now_or_never().is_none(),
                "warm waiter should overtake cold waiter while skips < QUEUE_MAX_SKIPS"
            );
            held = warm
                .as_mut()
                .now_or_never()
                .expect("warm waiter must receive the released permit")
                .unwrap();
            assert_eq!(held.prefix_match_tokens, 256);
        }

        // Once `cold_oldest` has been skipped `QUEUE_MAX_SKIPS` times, the next
        // release MUST serve `cold_oldest` despite another warm waiter still queued.
        drop(held);
        let served_oldest = cold_oldest
            .as_mut()
            .now_or_never()
            .expect("cold oldest waiter must not starve past QUEUE_MAX_SKIPS")
            .unwrap();
        assert_eq!(served_oldest.prefix_match_tokens, 0);
        drop(served_oldest);

        // Remaining warm waiter receives the final release cleanly.
        let final_warm = warm_waiters
            .pop()
            .unwrap()
            .as_mut()
            .now_or_never()
            .expect("remaining warm waiter must complete")
            .unwrap();
        assert_eq!(final_warm.prefix_match_tokens, 256);
        drop(final_warm);
    }
}
