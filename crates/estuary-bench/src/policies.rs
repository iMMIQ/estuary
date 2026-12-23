//! Routing policies compared in the benchmark: classical baselines plus real
//! Estuary `Scheduler` configurations and ablation variants.

use std::{
    cmp::Ordering,
    collections::{HashSet, VecDeque},
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, AtomicUsize, Ordering as AtomicOrdering},
    },
};

use clap::ValueEnum;
use estuary::{
    config::{PrefixConfig, RoutingConfig},
    error::GatewayError,
    node::{Node, NodeLease},
    prefix::{PrefixDirectory, PrefixInput},
    scheduler::Scheduler,
};
use tokio::sync::Notify;

use crate::rng::SimRng;

#[derive(Clone, Copy, Debug, Eq, PartialEq, ValueEnum)]
pub enum PolicyKind {
    /// Stateless round-robin across routable nodes.
    RoundRobin,
    /// Lowest active utilization `(active + 1) / max_concurrency / weight`.
    LeastActive,
    /// Power-of-two random choices picking the less loaded of two candidates.
    PowerOfTwo,
    /// Greedy prefix affinity (longest approximate prefix match regardless of load).
    PrefixSticky,
    /// Legacy Estuary v1 `Scheduler` with exact KV directory (`adaptive_physics = false`).
    EstuaryV1,
    /// Real Estuary v2 (PSKS) `Scheduler` using approximate radix-tree prefix affinity.
    EstuaryApprox,
    /// Real Estuary v2 (PSKS) `Scheduler` with authoritative exact KV directory + adaptive `/render` gate.
    EstuaryFull,
    /// Ablation: real Estuary v2 `Scheduler` with prefix affinity disabled.
    EstuaryNoPrefix,
    /// Ablation: real Estuary v2 `Scheduler` with prefill & decode token scoring disabled.
    EstuaryNoTokens,
    /// Ablation: real Estuary v2 `Scheduler` with cache-affinity imbalance decay disabled.
    EstuaryNoDecay,
}

impl PolicyKind {
    pub const DEFAULT_SUITE: [Self; 7] = [
        Self::RoundRobin,
        Self::LeastActive,
        Self::PowerOfTwo,
        Self::PrefixSticky,
        Self::EstuaryV1,
        Self::EstuaryApprox,
        Self::EstuaryFull,
    ];

    pub const ABLATION_SUITE: [Self; 6] = [
        Self::EstuaryFull,
        Self::EstuaryV1,
        Self::EstuaryApprox,
        Self::EstuaryNoPrefix,
        Self::EstuaryNoTokens,
        Self::EstuaryNoDecay,
    ];

    pub fn slug(self) -> &'static str {
        match self {
            Self::RoundRobin => "round-robin",
            Self::LeastActive => "least-active",
            Self::PowerOfTwo => "power-of-two",
            Self::PrefixSticky => "prefix-sticky",
            Self::EstuaryV1 => "estuary-v1",
            Self::EstuaryApprox => "estuary-approx",
            Self::EstuaryFull => "estuary-full",
            Self::EstuaryNoPrefix => "estuary-no-prefix",
            Self::EstuaryNoTokens => "estuary-no-tokens",
            Self::EstuaryNoDecay => "estuary-no-decay",
        }
    }

    pub fn uses_estuary_scheduler(self) -> bool {
        matches!(
            self,
            Self::EstuaryV1
                | Self::EstuaryApprox
                | Self::EstuaryFull
                | Self::EstuaryNoPrefix
                | Self::EstuaryNoTokens
                | Self::EstuaryNoDecay
        )
    }

    pub fn uses_exact_kv(self) -> bool {
        matches!(
            self,
            Self::EstuaryV1 | Self::EstuaryFull | Self::EstuaryNoDecay
        )
    }

    pub fn routing_config(self) -> RoutingConfig {
        match self {
            Self::EstuaryV1 => RoutingConfig {
                adaptive_physics: false,
                ..RoutingConfig::default()
            },
            Self::EstuaryNoPrefix => RoutingConfig {
                prefix: PrefixConfig {
                    enabled: false,
                    ..PrefixConfig::default()
                },
                ..RoutingConfig::default()
            },
            Self::EstuaryNoTokens => RoutingConfig {
                prefill_weight: 0.0,
                decode_weight: 0.0,
                ..RoutingConfig::default()
            },
            Self::EstuaryNoDecay => RoutingConfig {
                prefix: PrefixConfig {
                    balance_abs_threshold: usize::MAX,
                    ..PrefixConfig::default()
                },
                ..RoutingConfig::default()
            },
            _ => RoutingConfig::default(),
        }
    }
}

/// Selected node and active concurrency lease returned by a router policy.
pub struct RoutedLease {
    pub node: Arc<Node>,
    pub lease: NodeLease,
}

type WaiterQueue = Arc<Mutex<VecDeque<(u64, Arc<Notify>)>>>;

/// Unified router facade driving either real [`Scheduler`] or a baseline policy
/// over the exact same [`Node`] instances and hard concurrency semaphores.
pub struct PolicyRouter {
    kind: PolicyKind,
    scheduler: Arc<Scheduler>,
    baseline_nodes: Vec<Arc<Node>>,
    baseline_prefix: Arc<PrefixDirectory>,
    rr_cursor: AtomicUsize,
    idle_notify: Arc<Notify>,
    baseline_wake: Arc<Notify>,
    fifo_waiters: WaiterQueue,
    next_waiter_ticket: AtomicU64,
    rng: Mutex<SimRng>,
}

struct FifoWaiterGuard {
    queue: WaiterQueue,
    ticket: u64,
}

impl Drop for FifoWaiterGuard {
    fn drop(&mut self) {
        let mut queue = self
            .queue
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let was_front = queue.front().is_some_and(|(id, _)| *id == self.ticket);
        if let Some(pos) = queue.iter().position(|(id, _)| *id == self.ticket) {
            queue.remove(pos);
        }
        if was_front && let Some((_, next)) = queue.front() {
            next.notify_one();
        }
    }
}

impl PolicyRouter {
    pub fn new(kind: PolicyKind, nodes: Vec<Arc<Node>>, seed: u64) -> Arc<Self> {
        let routing = kind.routing_config();
        let baseline_prefix = Arc::new(PrefixDirectory::new(&routing.prefix));
        let scheduler = Arc::new(Scheduler::new(nodes.clone(), routing));
        Arc::new(Self {
            kind,
            scheduler,
            baseline_nodes: nodes,
            baseline_prefix,
            rr_cursor: AtomicUsize::new(0),
            idle_notify: Arc::new(Notify::new()),
            baseline_wake: Arc::new(Notify::new()),
            fifo_waiters: Arc::new(Mutex::new(VecDeque::new())),
            next_waiter_ticket: AtomicU64::new(1),
            rng: Mutex::new(SimRng::seeded(seed ^ 0x4242_5555_1234_9999)),
        })
    }

    pub fn kind(&self) -> PolicyKind {
        self.kind
    }

    pub fn scheduler(&self) -> &Arc<Scheduler> {
        &self.scheduler
    }

    pub fn notify_capacity_or_state(&self) {
        self.scheduler.notify_state_change();
        self.baseline_wake.notify_waiters();
        if let Some((_, front)) = self
            .fifo_waiters
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .front()
        {
            front.notify_one();
        }
    }

    pub fn record_prefix(&self, node_id: &str, input: &PrefixInput) {
        if self.kind.uses_estuary_scheduler() {
            self.scheduler.prefix_directory().record(node_id, input);
        } else if self.kind == PolicyKind::PrefixSticky {
            self.baseline_prefix.record(node_id, input);
        }
    }

    pub fn clear_node_prefix(&self, node_id: &str) {
        self.scheduler.prefix_directory().clear_node(node_id);
        self.baseline_prefix.clear_node(node_id);
    }

    pub async fn acquire(
        &self,
        prefix_input: PrefixInput,
        excluded: &HashSet<String>,
        body_bytes: usize,
    ) -> Result<RoutedLease, GatewayError> {
        if self.kind.uses_estuary_scheduler() {
            let selection = self
                .scheduler
                .acquire(Some("bench"), prefix_input, excluded, body_bytes)
                .await?;
            return Ok(RoutedLease {
                node: selection.node,
                lease: selection.lease,
            });
        }

        // Baseline policies use the exact same `Node` health/circuit/concurrency
        // primitives and strict FIFO backpressure queueing as Estuary so
        // differences come strictly from node ranking.
        let queue_empty = self
            .fifo_waiters
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .is_empty();
        if queue_empty {
            let candidates = self.rank_baseline(&prefix_input, excluded)?;
            for node in candidates {
                if let Some(lease) = node.try_acquire(Arc::clone(&self.idle_notify)) {
                    return Ok(RoutedLease { node, lease });
                }
            }
        }

        let ticket = self
            .next_waiter_ticket
            .fetch_add(1, AtomicOrdering::Relaxed);
        let my_notify = Arc::new(Notify::new());
        {
            let mut queue = self
                .fifo_waiters
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            queue.push_back((ticket, Arc::clone(&my_notify)));
        }
        let _guard = FifoWaiterGuard {
            queue: Arc::clone(&self.fifo_waiters),
            ticket,
        };

        loop {
            let is_front = self
                .fifo_waiters
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .front()
                .is_some_and(|(id, _)| *id == ticket);
            if !is_front {
                let turn = my_notify.notified();
                tokio::pin!(turn);
                turn.as_mut().enable();
                let became_front = self
                    .fifo_waiters
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .front()
                    .is_some_and(|(id, _)| *id == ticket);
                if !became_front {
                    turn.await;
                }
                continue;
            }

            let wake = self.baseline_wake.notified();
            tokio::pin!(wake);
            wake.as_mut().enable();
            let idle = self.idle_notify.notified();
            tokio::pin!(idle);
            idle.as_mut().enable();

            let candidates = self.rank_baseline(&prefix_input, excluded)?;
            for node in candidates {
                if let Some(lease) = node.try_acquire(Arc::clone(&self.idle_notify)) {
                    return Ok(RoutedLease { node, lease });
                }
            }
            // Wait until any lease completes or node state changes (with small safety timer
            // for circuit_open_ms expiry).
            tokio::select! {
                () = wake => {}
                () = idle => {}
                () = tokio::time::sleep(std::time::Duration::from_millis(25)) => {}
            }
        }
    }

    fn rank_baseline(
        &self,
        prefix_input: &PrefixInput,
        excluded: &HashSet<String>,
    ) -> Result<Vec<Arc<Node>>, GatewayError> {
        let mut routable: Vec<Arc<Node>> = self
            .baseline_nodes
            .iter()
            .filter(|node| !excluded.contains(node.id()) && node.is_routable())
            .cloned()
            .collect();
        if routable.is_empty() {
            return Err(GatewayError::NoHealthyNode("bench".to_owned()));
        }

        match self.kind {
            PolicyKind::RoundRobin => {
                let offset = self.rr_cursor.fetch_add(1, AtomicOrdering::Relaxed) % routable.len();
                routable.rotate_left(offset);
                Ok(routable)
            }
            PolicyKind::LeastActive => {
                let offset = self.rr_cursor.fetch_add(1, AtomicOrdering::Relaxed) % routable.len();
                routable.sort_by(|left, right| {
                    normalized_active(left)
                        .total_cmp(&normalized_active(right))
                        .then_with(|| left.id().cmp(right.id()))
                });
                rotate_equal_groups(&mut routable, offset, normalized_active);
                Ok(routable)
            }
            PolicyKind::PowerOfTwo => {
                if routable.len() <= 2 {
                    routable.sort_by(|left, right| {
                        normalized_active(left).total_cmp(&normalized_active(right))
                    });
                    return Ok(routable);
                }
                let mut rng = self
                    .rng
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                let first = rng.gen_range(routable.len());
                let mut second = rng.gen_range(routable.len() - 1);
                if second >= first {
                    second += 1;
                }
                let chosen = if normalized_active(&routable[first])
                    <= normalized_active(&routable[second])
                {
                    first
                } else {
                    second
                };
                routable.swap(0, chosen);
                Ok(routable)
            }
            PolicyKind::PrefixSticky => {
                let matched = self.baseline_prefix.best_match(prefix_input);
                let offset = self.rr_cursor.fetch_add(1, AtomicOrdering::Relaxed) % routable.len();
                routable.sort_by(|left, right| {
                    let left_chars = matched
                        .node_matches
                        .get(left.id())
                        .map_or(0, |entry| entry.chars);
                    let right_chars = matched
                        .node_matches
                        .get(right.id())
                        .map_or(0, |entry| entry.chars);
                    right_chars
                        .cmp(&left_chars)
                        .then_with(|| normalized_active(left).total_cmp(&normalized_active(right)))
                        .then_with(|| left.id().cmp(right.id()))
                });
                if routable.len() > 1 {
                    let best_chars = matched
                        .node_matches
                        .get(routable[0].id())
                        .map_or(0, |entry| entry.chars);
                    let best_load = normalized_active(&routable[0]);
                    let tie_len = routable
                        .iter()
                        .take_while(|node| {
                            let chars = matched
                                .node_matches
                                .get(node.id())
                                .map_or(0, |entry| entry.chars);
                            chars == best_chars
                                && normalized_active(node).total_cmp(&best_load) == Ordering::Equal
                        })
                        .count();
                    if tie_len > 1 {
                        routable[..tie_len].rotate_left(offset % tie_len);
                    }
                }
                Ok(routable)
            }
            _ => unreachable!("estuary policies route via Scheduler"),
        }
    }
}

fn normalized_active(node: &Arc<Node>) -> f64 {
    ((node.active() as f64 + 1.0) / node.max_concurrency() as f64) / node.weight()
}

fn rotate_equal_groups(
    nodes: &mut [Arc<Node>],
    ticket: usize,
    score_fn: impl Fn(&Arc<Node>) -> f64,
) {
    for group in nodes
        .chunk_by_mut(|left, right| score_fn(left).total_cmp(&score_fn(right)) == Ordering::Equal)
    {
        if group.len() > 1 {
            group.rotate_left(ticket % group.len());
        }
    }
}
