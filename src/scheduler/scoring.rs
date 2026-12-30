//! Adaptive candidate scoring for LLM inference nodes.
//!
//! Combines concurrency load, token workload (prefill, decode, active KV),
//! recent TTFT/TPOT latency with idle recovery, engine KV pressure / waiting
//! depth, cold-request eviction risk, and prefix cache affinity (exact vLLM KV
//! blocks, approximate radix history, in-flight cold-start shadow, and bounded
//! hot-prefix replica expansion).

use std::{collections::HashSet, num::NonZeroUsize};

use lru::LruCache;
use parking_lot::Mutex;

use crate::{
    config::RoutingConfig,
    kv_cache::ExactCacheDirectory,
    node::{HealthState, NodeSchedulingSnapshot},
    prefix::{PrefixInput, PrefixMatch},
    time::Instant,
};

use super::Candidate;

const DEFAULT_PREFILL_MS_PER_TOKEN: f64 = 0.08;
const DEFAULT_TPOT_MS: f64 = 20.0;
const DEFAULT_TYPICAL_OUTPUT_TOKENS: usize = 256;

const MIN_SHADOW_PROMPT_TOKENS: usize = 512;
const MIN_SHADOW_UNCACHED_TOKENS: usize = 256;
const SHADOW_TTL_SECS: f64 = 3.0;
const SHADOW_MAX_ACTIVE_RATIO: f64 = 0.70;
const SHADOW_CACHE_DISCOUNT: f64 = 0.65;

const HOT_PREFIX_CAPACITY: usize = 256;
const SHADOW_CAPACITY: usize = 1_024;
const HOT_RATE_HALF_LIFE_SECS: f64 = 10.0;
const HOT_EXPANSION_CLUSTER_LOAD_CAP: f64 = 0.80;
const WARM_SET_TIE_BONUS: f64 = -0.06;

const IDLE_EXPLORE_GRACE_SECS: f64 = 12.0;
const IDLE_EXPLORE_HALF_LIFE_SECS: f64 = 12.0;
const ACTIVE_MEDIAN_MAX_AGE_SECS: f64 = 6.0;

const HETEROGENEOUS_TPOT_RATIO: f64 = 1.45;
const STRAGGLER_TPOT_RATIO: f64 = 1.55;
const STRAGGLER_CACHE_RATIO: f64 = 1.60;
const HW_SPEED_DEADBAND: f64 = 0.35;

const KV_BARRIER_FLOOR: f64 = 0.84;
const KV_BARRIER_HIGH_WATER: f64 = 0.90;
const EVICTION_KV_FLOOR: f64 = 0.80;
const EVICTION_HIT_RATIO_MIN: f64 = 0.35;
const EVICTION_MISS_RATIO_MIN: f64 = 0.60;

#[derive(Clone, Copy, Debug)]
struct HotPrefixEntry {
    rate_rps: f64,
    last_seen: Instant,
}

#[derive(Debug)]
pub(super) struct HotPrefixPlanner {
    entries: Mutex<LruCache<u64, HotPrefixEntry>>,
}

impl Default for HotPrefixPlanner {
    fn default() -> Self {
        Self {
            entries: Mutex::new(LruCache::new(
                NonZeroUsize::new(HOT_PREFIX_CAPACITY).expect("non-zero"),
            )),
        }
    }
}

impl HotPrefixPlanner {
    /// Observe an arrival for `fingerprint` and return its smoothed arrival rate (RPS).
    pub(super) fn observe(&self, fingerprint: u64) -> f64 {
        let now = Instant::now();
        let mut cache = self.entries.lock();
        if let Some(entry) = cache.get_mut(&fingerprint) {
            let dt = now.saturating_duration_since(entry.last_seen).as_secs_f64();
            let decay = (-dt * std::f64::consts::LN_2 / HOT_RATE_HALF_LIFE_SECS).exp();
            // Steady Poisson rate converges under a ln(2)/T_half impulse per arrival.
            entry.rate_rps =
                entry.rate_rps * decay + (std::f64::consts::LN_2 / HOT_RATE_HALF_LIFE_SECS);
            entry.last_seen = now;
            entry.rate_rps
        } else {
            let initial = std::f64::consts::LN_2 / HOT_RATE_HALF_LIFE_SECS;
            cache.put(
                fingerprint,
                HotPrefixEntry {
                    rate_rps: initial,
                    last_seen: now,
                },
            );
            initial
        }
    }

    pub(super) fn current_rate(&self, fingerprint: u64) -> f64 {
        let now = Instant::now();
        let mut cache = self.entries.lock();
        let Some(entry) = cache.get(&fingerprint).copied() else {
            return 0.0;
        };
        let dt = now.saturating_duration_since(entry.last_seen).as_secs_f64();
        let decay = (-dt * std::f64::consts::LN_2 / HOT_RATE_HALF_LIFE_SECS).exp();
        entry.rate_rps * decay
    }
}

#[derive(Clone, Debug)]
struct ShadowEntry {
    node_id: String,
    building_tokens: usize,
    dispatched_at: Instant,
    est_prefill_ms: f64,
}

#[derive(Debug)]
pub(super) struct InFlightPrefixTracker {
    entries: Mutex<LruCache<u64, ShadowEntry>>,
}

impl Default for InFlightPrefixTracker {
    fn default() -> Self {
        Self {
            entries: Mutex::new(LruCache::new(
                NonZeroUsize::new(SHADOW_CAPACITY).expect("non-zero"),
            )),
        }
    }
}

impl InFlightPrefixTracker {
    pub(super) fn record_dispatch(
        &self,
        fingerprint: u64,
        node_id: &str,
        prompt_tokens: usize,
        uncached_tokens: usize,
        est_prefill_ms: f64,
    ) {
        if prompt_tokens < MIN_SHADOW_PROMPT_TOKENS || uncached_tokens < MIN_SHADOW_UNCACHED_TOKENS
        {
            return;
        }
        let mut cache = self.entries.lock();
        cache.put(
            fingerprint,
            ShadowEntry {
                node_id: node_id.to_owned(),
                building_tokens: prompt_tokens,
                dispatched_at: Instant::now(),
                est_prefill_ms: est_prefill_ms.max(1.0),
            },
        );
    }

    pub(super) fn lookup(&self, fingerprint: u64) -> Option<(String, usize, f64)> {
        let now = Instant::now();
        let mut cache = self.entries.lock();
        let entry = cache.get(&fingerprint)?.clone();
        let age_secs = now
            .saturating_duration_since(entry.dispatched_at)
            .as_secs_f64();
        if age_secs > SHADOW_TTL_SECS {
            cache.pop(&fingerprint);
            return None;
        }
        let remaining_ms = (entry.est_prefill_ms - age_secs * 1_000.0).max(0.0);
        Some((entry.node_id, entry.building_tokens, remaining_ms))
    }

    pub(super) fn clear_node(&self, node_id: &str) {
        let mut cache = self.entries.lock();
        let stale_keys: Vec<u64> = cache
            .iter()
            .filter_map(|(&key, entry)| (entry.node_id == node_id).then_some(key))
            .collect();
        for key in stale_keys {
            cache.pop(&key);
        }
    }
}

pub(super) struct ScoringContext<'a> {
    pub prefix_input: &'a PrefixInput,
    pub prefix_match: &'a PrefixMatch,
    pub exact_cache: &'a ExactCacheDirectory,
    pub hot_planner: &'a HotPrefixPlanner,
    pub in_flight_shadow: &'a InFlightPrefixTracker,
    pub config: &'a RoutingConfig,
    pub queued_requests: usize,
}

struct CandidateTelemetry {
    snap: NodeSchedulingSnapshot,
    active_ratio: f64,
    effective_waiting: f64,
    est_kv_capacity_tokens: f64,
}

struct FleetBaselines {
    cluster_load_avg: f64,
    min_base_tpot: Option<f64>,
    median_base_tpot: Option<f64>,
    min_tpot: Option<f64>,
    median_tpot: Option<f64>,
    median_ttft: Option<f64>,
    fleet_typical_output: usize,
    heterogeneous_hw: bool,
    least_load: f64,
    min_kv_usage: Option<f64>,
}

struct CacheHits {
    raw_cached: Vec<f64>,
    exact_authoritative: Vec<bool>,
    any_real_hit: bool,
    warm_owners: usize,
}

struct EffectiveLatencies {
    tpot: Option<f64>,
    base_tpot: Option<f64>,
    ttft: Option<f64>,
}

/// Rendezvous-hashed subset of `k` node IDs for hot-prefix replica expansion.
fn hrw_warm_set(fingerprint: u64, candidates: &[Candidate], k: usize) -> HashSet<String> {
    if k == 0 || k >= candidates.len() {
        return candidates
            .iter()
            .map(|candidate| candidate.node.id().to_owned())
            .collect();
    }
    let mut ranked: Vec<(u64, &str)> = candidates
        .iter()
        .map(|candidate| {
            let mut hasher = blake3::Hasher::new();
            hasher.update(&fingerprint.to_le_bytes());
            hasher.update(candidate.node.id().as_bytes());
            let digest = hasher.finalize();
            let weight = u64::from_le_bytes(
                digest.as_bytes()[0..8]
                    .try_into()
                    .expect("blake3 digest has 32 bytes"),
            );
            (weight, candidate.node.id())
        })
        .collect();
    ranked.sort_unstable_by(|left, right| right.0.cmp(&left.0).then_with(|| left.1.cmp(right.1)));
    ranked
        .into_iter()
        .take(k)
        .map(|(_, id)| id.to_owned())
        .collect()
}

fn median_f64(values: &mut [f64]) -> Option<f64> {
    if values.is_empty() {
        return None;
    }
    values.sort_by(f64::total_cmp);
    let mid = values.len() / 2;
    if values.len() % 2 == 1 {
        Some(values[mid])
    } else {
        Some(f64::midpoint(values[mid - 1], values[mid]))
    }
}

fn decay_idle_toward_median(
    observed: Option<f64>,
    age_secs: Option<f64>,
    local_active: usize,
    median: Option<f64>,
) -> Option<f64> {
    let value = observed?;
    if local_active > 0 {
        return Some(value);
    }
    let (Some(age), Some(med)) = (age_secs, median) else {
        return Some(value);
    };
    if age <= IDLE_EXPLORE_GRACE_SECS || value <= med {
        return Some(value);
    }
    let idle_dt = age - IDLE_EXPLORE_GRACE_SECS;
    let keep = (-idle_dt * std::f64::consts::LN_2 / IDLE_EXPLORE_HALF_LIFE_SECS).exp();
    Some(keep.mul_add(value, (1.0 - keep) * med))
}

fn collect_candidate_telemetry(candidates: &[Candidate]) -> Vec<CandidateTelemetry> {
    let mut telemetries = Vec::with_capacity(candidates.len());
    for candidate in candidates {
        let snap = candidate.snapshot;
        let cap = candidate.node.max_concurrency().max(1) as f64;
        let active_ratio = (snap.scheduling_load as f64 / cap).clamp(0.0, 2.0);
        let kv_usage = snap.vllm.and_then(|pressure| pressure.kv_cache_usage);

        // Project local dispatch surge onto the waiting queue only while the engine is
        // already queuing so healthy busy nodes with waiting == 0 are not penalized between scrapes.
        let effective_waiting = snap.vllm.map_or(0.0, |pressure| {
            if pressure.waiting > 0 {
                let reported_total = pressure.running.saturating_add(pressure.waiting);
                let local_surge = snap.local_active.saturating_sub(reported_total);
                pressure.waiting as f64 + 0.5 * local_surge as f64
            } else {
                0.0
            }
        });

        let default_kv_cap = (candidate.node.max_concurrency().max(1) * 2_048) as f64;
        let est_kv_capacity_tokens = match kv_usage {
            Some(usage) if usage >= 0.15 && snap.workload.active_kv_tokens >= 1_024 => {
                (snap.workload.active_kv_tokens as f64 / usage).clamp(2_048.0, 4_194_304.0)
            }
            _ => default_kv_cap,
        };

        telemetries.push(CandidateTelemetry {
            snap,
            active_ratio,
            effective_waiting,
            est_kv_capacity_tokens,
        });
    }
    telemetries
}

fn recent_or_all_samples(
    telemetries: &[CandidateTelemetry],
    value_of: impl Fn(&CandidateTelemetry) -> Option<f64>,
    age_of: impl Fn(&CandidateTelemetry) -> Option<f64>,
) -> Vec<f64> {
    let mut fresh = Vec::with_capacity(telemetries.len());
    let mut all = Vec::with_capacity(telemetries.len());
    for telem in telemetries {
        if let Some(val) = value_of(telem) {
            all.push(val);
            if age_of(telem).is_some_and(|age| age <= ACTIVE_MEDIAN_MAX_AGE_SECS) {
                fresh.push(val);
            }
        }
    }
    if fresh.is_empty() { all } else { fresh }
}

#[allow(clippy::cast_possible_truncation, clippy::cast_sign_loss)]
fn compute_fleet_baselines(
    candidates: &[Candidate],
    telemetries: &[CandidateTelemetry],
) -> FleetBaselines {
    let cluster_load_sum: f64 = telemetries
        .iter()
        .map(|telem| {
            let kv_usage = telem.snap.vllm.and_then(|pressure| pressure.kv_cache_usage);
            telem.active_ratio.max(kv_usage.unwrap_or(0.0))
        })
        .sum();

    let mut base_tpot_pool = recent_or_all_samples(
        telemetries,
        |t| t.snap.latency.base_tpot_ewma_ms,
        |t| t.snap.latency.tpot_age_secs,
    );
    let min_base_tpot = base_tpot_pool.iter().copied().reduce(f64::min);
    let max_base_tpot = base_tpot_pool.iter().copied().reduce(f64::max);
    let median_base_tpot = median_f64(&mut base_tpot_pool);

    let mut tpot_pool = recent_or_all_samples(
        telemetries,
        |t| t.snap.latency.tpot_ewma_ms,
        |t| t.snap.latency.tpot_age_secs,
    );
    let min_tpot = tpot_pool.iter().copied().reduce(f64::min);
    let median_tpot = median_f64(&mut tpot_pool);

    let mut ttft_pool = recent_or_all_samples(
        telemetries,
        |t| t.snap.latency.ttft_ewma_ms,
        |t| t.snap.latency.ttft_age_secs,
    );
    let median_ttft = median_f64(&mut ttft_pool);

    let mut observed_outputs: Vec<f64> = telemetries
        .iter()
        .filter_map(|t| t.snap.latency.typical_output_tokens.map(|v| v as f64))
        .collect();
    let fleet_typical_output = median_f64(&mut observed_outputs)
        .map_or(DEFAULT_TYPICAL_OUTPUT_TOKENS, |value| {
            (value.ceil() as usize).max(1)
        });
    let heterogeneous_hw = match (min_base_tpot, max_base_tpot) {
        (Some(lo), Some(hi)) if lo > 0.0 => hi / lo > HETEROGENEOUS_TPOT_RATIO,
        _ => false,
    };

    // Measure least load across healthy, non-slow peers so a drained straggler or
    // erroring node at active == 0 does not strip cache affinity from healthy peers.
    let healthy_least_load = candidates
        .iter()
        .zip(telemetries.iter())
        .filter(|(_, telem)| {
            let lat = telem.snap.latency;
            let is_straggler = match (lat.base_tpot_ewma_ms, median_base_tpot) {
                (Some(base_i), Some(med_base)) if med_base > 0.0 => {
                    base_i > med_base * STRAGGLER_TPOT_RATIO
                }
                _ => false,
            };
            telem.snap.health != HealthState::Degraded
                && lat.error_ewma_decayed < 0.10
                && lat.overload_backoff <= 0.0
                && telem.effective_waiting <= 0.0
                && !is_straggler
        })
        .map(|(candidate, _)| candidate.normalized_load)
        .reduce(f64::min);
    let least_load = healthy_least_load.unwrap_or_else(|| {
        candidates
            .iter()
            .map(|candidate| candidate.normalized_load)
            .fold(f64::INFINITY, f64::min)
    });
    let min_kv_usage = telemetries
        .iter()
        .filter_map(|t| t.snap.vllm.and_then(|p| p.kv_cache_usage))
        .reduce(f64::min);

    FleetBaselines {
        cluster_load_avg: cluster_load_sum / candidates.len() as f64,
        min_base_tpot,
        median_base_tpot,
        min_tpot,
        median_tpot,
        median_ttft,
        fleet_typical_output,
        heterogeneous_hw,
        least_load,
        min_kv_usage,
    }
}

fn resolve_cache_hits(candidates: &mut [Candidate], ctx: &ScoringContext<'_>) -> CacheHits {
    let exact_match = ctx.prefix_input.token_ids().map(|tokens| {
        let ids: Vec<&str> = candidates.iter().map(|c| c.node.id()).collect();
        ctx.exact_cache.matches_for(tokens, &ids)
    });
    let input_tokens = ctx.prefix_input.input_tokens();
    let affinity_tokens = ctx.prefix_input.affinity_tokens();

    let mut raw_cached = vec![0.0_f64; candidates.len()];
    let mut exact_authoritative = vec![false; candidates.len()];
    let mut any_real_hit = false;
    let mut warm_owners = 0usize;

    if !ctx.config.prefix.enabled {
        return CacheHits {
            raw_cached,
            exact_authoritative,
            any_real_hit,
            warm_owners,
        };
    }

    for (idx, candidate) in candidates.iter_mut().enumerate() {
        if let Some(tokens) = exact_match
            .as_ref()
            .and_then(|matched| matched.matched_tokens.get(candidate.node.id()))
            .filter(|_| ctx.prefix_input.tokens_apply_to_node(candidate.node.id()))
        {
            exact_authoritative[idx] = true;
            candidate.prefix_match_tokens = *tokens;
            let matched_tokens = (*tokens).min(input_tokens) as f64;
            raw_cached[idx] = matched_tokens;
            if matched_tokens >= 64.0 {
                any_real_hit = true;
                warm_owners += 1;
            }
        } else if let Some(matched) = ctx.prefix_match.node_matches.get(candidate.node.id()) {
            let ratio = if ctx.prefix_match.input_chars == 0 {
                0.0
            } else {
                matched.chars as f64 / ctx.prefix_match.input_chars as f64
            };
            if ratio > ctx.config.prefix.cache_threshold {
                candidate.prefix_match_chars = matched.chars;
                let confidence = 0.5
                    * (-matched.age_seconds * 1_000.0
                        / ctx.config.prefix.approximate_half_life_ms.max(1) as f64)
                        .exp2();
                let matched_tokens = affinity_tokens as f64 * ratio * confidence;
                raw_cached[idx] = matched_tokens;
                if matched_tokens >= 64.0 {
                    any_real_hit = true;
                    warm_owners += 1;
                }
            }
        }
    }

    CacheHits {
        raw_cached,
        exact_authoritative,
        any_real_hit,
        warm_owners,
    }
}

#[allow(clippy::cast_possible_truncation, clippy::cast_sign_loss)]
fn select_hot_prefix_replicas(
    candidates: &[Candidate],
    baselines: &FleetBaselines,
    warm_owners: usize,
    ctx: &ScoringContext<'_>,
) -> Option<HashSet<String>> {
    if !ctx.config.prefix.enabled
        || ctx.prefix_input.input_tokens() < MIN_SHADOW_PROMPT_TOKENS
        || baselines.cluster_load_avg >= HOT_EXPANSION_CLUSTER_LOAD_CAP
    {
        return None;
    }
    let (hot_fp, _) = ctx.prefix_input.prefix_fingerprint()?;
    let rate_rps = ctx.hot_planner.current_rate(hot_fp);
    let avg_cap = candidates
        .iter()
        .map(|c| c.node.max_concurrency() as f64)
        .sum::<f64>()
        / candidates.len() as f64;
    let decode_sec = (baselines.fleet_typical_output as f64
        * baselines.median_tpot.unwrap_or(DEFAULT_TPOT_MS)
        / 1_000.0)
        .max(0.5);
    let replica_rps = (avg_cap / decode_sec).clamp(1.5, 25.0);
    let target_k = (rate_rps / (0.55 * replica_rps)).ceil() as usize;
    if target_k >= 2 && warm_owners < target_k && target_k < candidates.len() {
        Some(hrw_warm_set(hot_fp, candidates, target_k))
    } else {
        None
    }
}

fn effective_latencies(
    telem: &CandidateTelemetry,
    baselines: &FleetBaselines,
) -> EffectiveLatencies {
    let lat = telem.snap.latency;
    // Let idle slow nodes gradually recover toward the fleet median after the grace period
    // so they are re-probed once healthy instead of staying blackholed for the full stale window.
    EffectiveLatencies {
        tpot: decay_idle_toward_median(
            lat.tpot_ewma_ms,
            lat.tpot_age_secs,
            telem.snap.local_active,
            baselines.median_tpot,
        ),
        base_tpot: decay_idle_toward_median(
            lat.base_tpot_ewma_ms,
            lat.tpot_age_secs,
            telem.snap.local_active,
            baselines.median_base_tpot,
        ),
        ttft: decay_idle_toward_median(
            lat.ttft_ewma_ms,
            lat.ttft_age_secs,
            telem.snap.local_active,
            baselines.median_ttft,
        ),
    }
}

#[allow(clippy::cast_possible_truncation, clippy::cast_sign_loss)]
fn compute_cache_credit(
    candidate: &Candidate,
    telem: &CandidateTelemetry,
    lat: &EffectiveLatencies,
    baselines: &FleetBaselines,
    raw_cached_tokens: f64,
    is_exact: bool,
    ctx: &ScoringContext<'_>,
) -> usize {
    let config = ctx.config;
    let global_decay = if config.prefix.balance_abs_threshold == usize::MAX {
        1.0
    } else if ctx.queued_requests > 0 && ctx.prefix_input.input_tokens() < 1_536 {
        1.25
    } else {
        1.0
    };
    let cap = candidate.node.max_concurrency().max(1) as f64;
    let weight = candidate.node.weight();
    let excess = (candidate.normalized_load - baselines.least_load).max(0.0) * cap * weight;

    let rel_decay = if config.prefix.balance_abs_threshold == usize::MAX {
        1.0
    } else {
        let abs_thresh = config.prefix.balance_abs_threshold.max(1) as f64;
        let rel_floor = baselines.least_load * config.prefix.balance_rel_threshold;
        // Narrow the imbalance deadzone as utilization rises so busy nodes shed stickiness
        // before queueing while lightly loaded nodes keep locality.
        let deadzone = abs_thresh * (1.0 - telem.active_ratio).clamp(0.0, 1.0);
        let effective_excess = if candidate.normalized_load > rel_floor && excess > deadzone {
            let rel_excess = (candidate.normalized_load - rel_floor) * cap * weight;
            (excess - deadzone).min(rel_excess).max(0.0)
        } else {
            0.0
        };
        let pressure_mult = if is_exact {
            (0.35 + 1.15 * telem.active_ratio).clamp(0.35, 1.75)
        } else {
            1.0
        };
        1.0 + pressure_mult * effective_excess / (abs_thresh * config.prefix.balance_rel_threshold)
    };

    // Suppress cache affinity on degraded, erroring, 429-ing, or slow nodes so stale warm
    // prefixes do not keep pulling traffic into impaired replicas.
    let degraded_penalty = if telem.snap.health == HealthState::Degraded {
        0.35
    } else {
        0.0
    };
    let straggler_cache_excess = match (lat.base_tpot, baselines.median_base_tpot) {
        (Some(base_i), Some(med_base)) if med_base > 0.0 => {
            (base_i / med_base - STRAGGLER_CACHE_RATIO).max(0.0)
        }
        _ => 0.0,
    };
    let health_decay = 1.0
        + 4.0 * telem.snap.latency.error_ewma_decayed
        + 3.0 * degraded_penalty
        + 2.5 * telem.snap.latency.overload_backoff
        + 3.0 * straggler_cache_excess;

    (raw_cached_tokens / (rel_decay * global_decay * health_decay)).floor() as usize
}

fn token_workload_score(
    candidate: &Candidate,
    telem: &CandidateTelemetry,
    lat: &EffectiveLatencies,
    baselines: &FleetBaselines,
    scored_prefill_tokens: usize,
    incoming_decode_tokens: usize,
    config: &RoutingConfig,
) -> f64 {
    let hw_speed_ratio = match (lat.base_tpot, baselines.median_base_tpot) {
        (Some(base_i), Some(med_base)) if med_base > 0.0 => {
            let ratio = (base_i / med_base).clamp(0.55, 3.5);
            if (ratio - 1.0).abs() < HW_SPEED_DEADBAND {
                1.0
            } else {
                ratio
            }
        }
        _ => 1.0,
    };
    let work = telem.snap.workload;
    let pending_prefill = work
        .prefill_tokens
        .saturating_add(scored_prefill_tokens as u128) as f64;
    let pending_decode = work
        .decode_tokens
        .saturating_add(incoming_decode_tokens as u128) as f64;
    let active_kv_term = if config.decode_weight > 0.0 {
        let kv_ratio =
            (work.active_kv_tokens as f64 / telem.est_kv_capacity_tokens.max(1.0)).min(1.5);
        config.decode_weight * 2.0 * kv_ratio * kv_ratio
    } else {
        0.0
    };
    (config.prefill_weight * (pending_prefill / config.prefill_token_scale as f64) * hw_speed_ratio
        + config.decode_weight * (pending_decode / config.decode_token_scale as f64)
        + active_kv_term)
        / candidate.node.weight()
}

fn latency_score(
    telem: &CandidateTelemetry,
    lat: &EffectiveLatencies,
    baselines: &FleetBaselines,
    tpot_floor: f64,
    config: &RoutingConfig,
) -> f64 {
    if config.latency_weight <= 0.0 {
        return 0.0;
    }
    let observed_ttft_ms = lat
        .ttft
        .or(telem.snap.latency.latency_ewma_ms)
        .unwrap_or(0.0);
    let ttft_base = config.latency_weight * (observed_ttft_ms / config.target_latency_ms);
    let tpot_extra = if let Some(tpot_i) = lat.tpot {
        let latency_scale = config.latency_weight / 0.20;
        let avoidable_excess = ((tpot_i - tpot_floor).max(0.0)) / config.target_tpot_ms;
        let slo_penalty = 2.0 * avoidable_excess * avoidable_excess;
        let spread_excess = baselines.min_tpot.map_or(0.0, |lo| {
            ((tpot_i - lo * 1.15).max(0.0)) / config.target_tpot_ms
        });
        let spread_penalty = 0.50 * spread_excess;
        let straggler_penalty = match (lat.base_tpot, baselines.median_base_tpot) {
            (Some(base_i), Some(med_base)) if med_base > 0.0 => {
                2.0 * (base_i / med_base - STRAGGLER_TPOT_RATIO).max(0.0)
            }
            _ => 0.0,
        };
        let hetero_bias = if baselines.heterogeneous_hw
            && let (Some(base_i), Some(best_base)) = (lat.base_tpot, baselines.min_base_tpot)
            && best_base > 0.0
        {
            0.15 * ((base_i / best_base - 1.35).max(0.0))
        } else {
            0.0
        };
        latency_scale * (slo_penalty + spread_penalty + straggler_penalty + hetero_bias)
    } else {
        0.0
    };
    ttft_base + tpot_extra
}

fn kv_pressure_score(
    candidate: &Candidate,
    telem: &CandidateTelemetry,
    kv_floor: f64,
    config: &RoutingConfig,
) -> f64 {
    let Some(pressure) = telem.snap.vllm else {
        return 0.0;
    };
    let kv_barrier = if config.kv_pressure_weight > 0.0
        && let Some(usage) = pressure.kv_cache_usage
    {
        let kv_delta_tokens = (telem.snap.workload.active_kv_tokens as f64)
            - (pressure.active_kv_tokens_at_scrape as f64);
        let adjusted_usage = (usage
            + (kv_delta_tokens / telem.est_kv_capacity_tokens).clamp(-0.20, 0.40))
        .clamp(0.0, 1.25);
        let new_kv = (candidate.prefill_tokens + candidate.decode_tokens) as f64;
        let projected = (adjusted_usage + new_kv / telem.est_kv_capacity_tokens).clamp(0.0, 1.25);
        let rel_over = ((projected - kv_floor).max(0.0)) / (1.0 - kv_floor).max(0.10);
        let abs_over = ((projected - KV_BARRIER_HIGH_WATER).max(0.0)) / 0.10;
        config.kv_pressure_weight
            * (0.35 * rel_over * rel_over + 0.65 * abs_over * abs_over * abs_over)
    } else {
        0.0
    };
    let preempt_penalty = if config.kv_pressure_weight > 0.0 {
        0.8 * pressure.preemptions_per_minute.min(5.0)
    } else {
        0.0
    };
    let wait_ratio = telem.effective_waiting / pressure.waiting_threshold as f64;
    kv_barrier + preempt_penalty + wait_ratio * wait_ratio
}

fn eviction_risk_score(
    candidate: &Candidate,
    telem: &CandidateTelemetry,
    input_tokens: usize,
    raw_cached_tokens: f64,
    config: &RoutingConfig,
) -> f64 {
    if !config.prefix.enabled
        || config.eviction_weight <= 0.0
        || input_tokens < MIN_SHADOW_PROMPT_TOKENS
    {
        return 0.0;
    }
    let Some(pressure) = telem.snap.vllm else {
        return 0.0;
    };
    let Some(usage) = pressure.kv_cache_usage.filter(|&u| u > EVICTION_KV_FLOOR) else {
        return 0.0;
    };
    let Some(hit_ratio) = pressure
        .cache_hit_ratio
        .filter(|&r| r > EVICTION_HIT_RATIO_MIN)
    else {
        return 0.0;
    };
    let miss_ratio = 1.0 - (raw_cached_tokens / input_tokens.max(1) as f64).clamp(0.0, 1.0);
    if miss_ratio <= EVICTION_MISS_RATIO_MIN {
        return 0.0;
    }
    let pressure_factor = ((usage - EVICTION_KV_FLOOR) / (1.0 - EVICTION_KV_FLOOR)).clamp(0.0, 1.0);
    let size_factor = (candidate.prefill_tokens as f64 / 4_096.0).min(2.0);
    config.eviction_weight * pressure_factor * hit_ratio * miss_ratio * size_factor
}

fn apply_shadow_cache_estimate(
    node_id: &str,
    telem: &CandidateTelemetry,
    input_tokens: usize,
    shadow_match: Option<&(String, usize, f64)>,
) -> f64 {
    if telem.active_ratio >= SHADOW_MAX_ACTIVE_RATIO {
        return 0.0;
    }
    let Some((shadow_node, building_tokens, shadow_remaining_ms)) = shadow_match else {
        return 0.0;
    };
    if shadow_node != node_id {
        return 0.0;
    }
    let effective_remaining_ms = if telem.snap.workload.prefill_tokens == 0 {
        0.0
    } else {
        *shadow_remaining_ms
    };
    let cold_est_ms = (input_tokens as f64) * DEFAULT_PREFILL_MS_PER_TOKEN;
    if effective_remaining_ms <= cold_est_ms {
        ((*building_tokens).min(input_tokens) as f64) * SHADOW_CACHE_DISCOUNT
    } else {
        0.0
    }
}

#[allow(clippy::cast_possible_truncation, clippy::cast_sign_loss)]
pub(super) fn score_candidates(candidates: &mut [Candidate], ctx: &ScoringContext<'_>) {
    if candidates.is_empty() {
        return;
    }

    let telemetries = collect_candidate_telemetry(candidates);
    let baselines = compute_fleet_baselines(candidates, &telemetries);
    let cache_hits = resolve_cache_hits(candidates, ctx);

    let input_tokens = ctx.prefix_input.input_tokens();
    let incoming_decode_tokens = ctx
        .prefix_input
        .output_tokens(baselines.fleet_typical_output);
    let config = ctx.config;

    let shadow_match = if config.prefix.enabled
        && !cache_hits.any_real_hit
        && input_tokens >= MIN_SHADOW_PROMPT_TOKENS
    {
        ctx.prefix_input
            .prefix_fingerprint()
            .and_then(|(_, full_fp)| ctx.in_flight_shadow.lookup(full_fp))
    } else {
        None
    };
    let expansion_set =
        select_hot_prefix_replicas(candidates, &baselines, cache_hits.warm_owners, ctx);
    let tpot_floor = (0.82 * config.target_tpot_ms).max(baselines.min_tpot.unwrap_or(0.0));
    let kv_floor = KV_BARRIER_FLOOR.max(baselines.min_kv_usage.unwrap_or(0.0));

    for (idx, (candidate, telem)) in candidates.iter_mut().zip(telemetries.iter()).enumerate() {
        let mut raw_cached_tokens = cache_hits.raw_cached[idx];
        if config.prefix.enabled
            && !cache_hits.any_real_hit
            && !cache_hits.exact_authoritative[idx]
            && raw_cached_tokens < 1.0
        {
            raw_cached_tokens = apply_shadow_cache_estimate(
                candidate.node.id(),
                telem,
                input_tokens,
                shadow_match.as_ref(),
            );
        }

        // Keep actual uncached prompt work separate from decayed scoring credit so warm hits
        // do not inflate pending prefill or per-token prefill rate estimates.
        candidate.prefill_tokens =
            input_tokens.saturating_sub((raw_cached_tokens.floor() as usize).min(input_tokens));
        candidate.decode_tokens = incoming_decode_tokens;

        let lat = effective_latencies(telem, &baselines);
        let credited = compute_cache_credit(
            candidate,
            telem,
            &lat,
            &baselines,
            raw_cached_tokens,
            cache_hits.exact_authoritative[idx],
            ctx,
        );
        let scored_prefill_tokens = input_tokens.saturating_sub(credited);

        let health_penalty = match telem.snap.health {
            HealthState::Healthy => 0.0,
            HealthState::Degraded => 0.35,
            HealthState::Starting => 0.15,
            HealthState::Unhealthy => unreachable!("unhealthy nodes were filtered"),
        };
        let load_term = config.load_weight * candidate.normalized_load;
        let error_term = config.error_weight
            * (1.25 * telem.snap.latency.error_ewma_decayed
                + health_penalty
                + 0.80 * telem.snap.latency.overload_backoff);
        let token_term = token_workload_score(
            candidate,
            telem,
            &lat,
            &baselines,
            scored_prefill_tokens,
            incoming_decode_tokens,
            config,
        );
        let lat_term = latency_score(telem, &lat, &baselines, tpot_floor, config);
        let barrier_term = kv_pressure_score(candidate, telem, kv_floor, config);
        let eviction_term =
            eviction_risk_score(candidate, telem, input_tokens, raw_cached_tokens, config);
        let warm_set_bonus = if credited == 0
            && let Some(ref set) = expansion_set
            && set.contains(candidate.node.id())
        {
            WARM_SET_TIE_BONUS
        } else {
            0.0
        };

        candidate.score = load_term
            + error_term
            + token_term
            + lat_term
            + barrier_term
            + eviction_term
            + warm_set_bonus;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn idle_straggler_decays_toward_fleet_median_only_after_grace_period() {
        assert_eq!(
            decay_idle_toward_median(Some(80.0), Some(30.0), 1, Some(20.0)),
            Some(80.0)
        );
        assert_eq!(
            decay_idle_toward_median(Some(80.0), Some(IDLE_EXPLORE_GRACE_SECS), 0, Some(20.0)),
            Some(80.0)
        );
        let half = decay_idle_toward_median(
            Some(80.0),
            Some(IDLE_EXPLORE_GRACE_SECS + IDLE_EXPLORE_HALF_LIFE_SECS),
            0,
            Some(20.0),
        )
        .unwrap();
        assert!((half - 50.0).abs() < 1e-6, "expected 50.0, got {half}");
        assert_eq!(
            decay_idle_toward_median(Some(15.0), Some(40.0), 0, Some(20.0)),
            Some(15.0)
        );
    }
}
