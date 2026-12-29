//! Physics-grounded, SLO-aware KV scheduler (PSKS v2) components:
//!
//! - Online per-node prefill/TPOT latency estimation with optimistic UCB stale
//!   exploration priors.
//! - Avoidable TPOT SLO excess hinge and fleet-median straggler detector (zero
//!   noise on healthy homogeneous nodes, rapid diversion on slow/overloaded ones).
//! - Smooth KV-memory preemption barrier, surge-compensated pre-watermark
//!   waiting ramp, and Preble-style high-water eviction protection.
//! - Health/error/429 cache-affinity suppression so failing nodes never attract
//!   traffic via stale warm prefixes.
//! - CacheRoute-style hot-prefix bounded replica expansion via HRW hashing and
//!   short-TTL in-flight cold-start prefix shadow tracking.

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
const MIN_SHADOW_PROMPT_TOKENS: usize = 512;
const MIN_SHADOW_UNCACHED_TOKENS: usize = 256;
const SHADOW_TTL_SECS: f64 = 3.0;
const HOT_PREFIX_CAPACITY: usize = 256;
const SHADOW_CAPACITY: usize = 1_024;
const HOT_RATE_HALF_LIFE_SECS: f64 = 10.0;
const IDLE_EXPLORE_GRACE_SECS: f64 = 12.0;
const IDLE_EXPLORE_HALF_LIFE_SECS: f64 = 12.0;
const ACTIVE_MEDIAN_MAX_AGE_SECS: f64 = 6.0;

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
            // Steady Poisson rate λ converges to λ under +ln(2)/T_half impulse per event.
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

/// Deterministic Highest-Random-Weight (Rendezvous Hash) subset of `k` node IDs
/// for hot-prefix bounded replica expansion.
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

struct CandidateTelemetry {
    snap: NodeSchedulingSnapshot,
    active_ratio: f64,
    effective_waiting: f64,
    est_kv_capacity_tokens: f64,
}

#[allow(
    clippy::cast_possible_truncation,
    clippy::cast_sign_loss,
    clippy::too_many_arguments,
    clippy::too_many_lines
)]
pub(super) fn apply_psks_scoring(
    candidates: &mut [Candidate],
    prefix_input: &PrefixInput,
    prefix_match: &PrefixMatch,
    exact_cache: &ExactCacheDirectory,
    hot_planner: &HotPrefixPlanner,
    in_flight_shadow: &InFlightPrefixTracker,
    config: &RoutingConfig,
    queued_requests: usize,
) {
    if candidates.is_empty() {
        return;
    }

    let exact_match = prefix_input.token_ids().map(|tokens| {
        let ids: Vec<&str> = candidates.iter().map(|c| c.node.id()).collect();
        exact_cache.matches_for(tokens, &ids)
    });
    let input_tokens = prefix_input.input_tokens();
    let affinity_tokens = prefix_input.affinity_tokens();
    let fingerprint = prefix_input.prefix_fingerprint();

    let mut telemetries = Vec::with_capacity(candidates.len());
    let mut fresh_base_tpots = Vec::with_capacity(candidates.len());
    let mut all_base_tpots = Vec::with_capacity(candidates.len());
    let mut fresh_tpots = Vec::with_capacity(candidates.len());
    let mut all_tpots = Vec::with_capacity(candidates.len());
    let mut fresh_ttfts = Vec::with_capacity(candidates.len());
    let mut all_ttfts = Vec::with_capacity(candidates.len());
    let mut observed_outputs = Vec::with_capacity(candidates.len());
    let mut cluster_load_sum = 0.0_f64;

    for candidate in candidates.iter() {
        let snap = candidate.snapshot;
        let cap = candidate.node.max_concurrency().max(1) as f64;
        let active_ratio = (snap.scheduling_load as f64 / cap).clamp(0.0, 2.0);
        let kv_usage = snap.vllm.and_then(|pressure| pressure.kv_cache_usage);
        cluster_load_sum += active_ratio.max(kv_usage.unwrap_or(0.0));

        // Project local dispatch surge onto waiting queue only when vLLM is
        // actively queuing so healthy busy nodes with waiting == 0 are not
        // falsely penalized between 1s scrapes.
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

        let tpot_recent = snap
            .physics
            .tpot_age_secs
            .is_some_and(|age| age <= ACTIVE_MEDIAN_MAX_AGE_SECS);
        if let Some(base_tpot) = snap.physics.base_tpot_ewma_ms {
            all_base_tpots.push(base_tpot);
            if tpot_recent {
                fresh_base_tpots.push(base_tpot);
            }
        }
        if let Some(tpot) = snap.physics.tpot_ewma_ms {
            all_tpots.push(tpot);
            if tpot_recent {
                fresh_tpots.push(tpot);
            }
        }
        if let Some(ttft) = snap.physics.ttft_ewma_ms {
            all_ttfts.push(ttft);
            if snap
                .physics
                .ttft_age_secs
                .is_some_and(|age| age <= ACTIVE_MEDIAN_MAX_AGE_SECS)
            {
                fresh_ttfts.push(ttft);
            }
        }
        if let Some(out_tokens) = snap.physics.typical_output_tokens {
            observed_outputs.push(out_tokens as f64);
        }

        telemetries.push(CandidateTelemetry {
            snap,
            active_ratio,
            effective_waiting,
            est_kv_capacity_tokens,
        });
    }

    let cluster_load_avg = cluster_load_sum / candidates.len() as f64;
    let base_tpot_pool = if fresh_base_tpots.is_empty() {
        &mut all_base_tpots
    } else {
        &mut fresh_base_tpots
    };
    let min_base_tpot = base_tpot_pool.iter().copied().reduce(f64::min);
    let max_base_tpot = base_tpot_pool.iter().copied().reduce(f64::max);
    let median_base_tpot = median_f64(base_tpot_pool);

    let tpot_pool = if fresh_tpots.is_empty() {
        &mut all_tpots
    } else {
        &mut fresh_tpots
    };
    let min_tpot = tpot_pool.iter().copied().reduce(f64::min);
    let median_tpot = median_f64(tpot_pool);

    let ttft_pool = if fresh_ttfts.is_empty() {
        &mut all_ttfts
    } else {
        &mut fresh_ttfts
    };
    let median_ttft = median_f64(ttft_pool);

    let fleet_typical_output =
        median_f64(&mut observed_outputs).map_or(256usize, |value| (value.ceil() as usize).max(1));
    let incoming_decode_tokens = prefix_input.output_tokens(fleet_typical_output);

    let heterogeneous_hw = match (min_base_tpot, max_base_tpot) {
        (Some(lo), Some(hi)) if lo > 0.0 => hi / lo > 1.45,
        _ => false,
    };

    // Compute `least_load` across healthy, non-impaired, non-straggler peers so
    // an intentionally drained straggler or erroring node at active == 0 does not
    // artificially inflate `excess` and strip cache affinity from healthy nodes.
    let healthy_least_load = candidates
        .iter()
        .zip(telemetries.iter())
        .filter(|(_, telem)| {
            let p = telem.snap.physics;
            let is_straggler = match (p.base_tpot_ewma_ms, median_base_tpot) {
                (Some(base_i), Some(med_base)) if med_base > 0.0 => base_i > med_base * 1.55,
                _ => false,
            };
            telem.snap.health != HealthState::Degraded
                && p.error_ewma_decayed < 0.10
                && p.overload_backoff <= 0.0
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

    let global_decay = if config.prefix.balance_abs_threshold == usize::MAX {
        1.0
    } else if queued_requests > 0 && input_tokens < 1_536 {
        1.25
    } else {
        1.0
    };

    // First pass: resolve exact/approximate matches across all candidates so we
    // know existing warm owners before cold-start shadow or replica expansion.
    let mut raw_cached = vec![0.0_f64; candidates.len()];
    let mut authoritative_exact = vec![false; candidates.len()];
    let mut any_real_cache_hit = false;
    let mut warm_owners = 0usize;
    if config.prefix.enabled {
        for (idx, candidate) in candidates.iter_mut().enumerate() {
            if let Some(tokens) = exact_match
                .as_ref()
                .and_then(|matched| matched.matched_tokens.get(candidate.node.id()))
                .filter(|_| prefix_input.tokens_apply_to_node(candidate.node.id()))
            {
                authoritative_exact[idx] = true;
                candidate.prefix_match_tokens = *tokens;
                let matched_tokens = (*tokens).min(input_tokens) as f64;
                raw_cached[idx] = matched_tokens;
                if matched_tokens >= 64.0 {
                    any_real_cache_hit = true;
                    warm_owners += 1;
                }
            } else if let Some(matched) = prefix_match.node_matches.get(candidate.node.id()) {
                let ratio = if prefix_match.input_chars == 0 {
                    0.0
                } else {
                    matched.chars as f64 / prefix_match.input_chars as f64
                };
                if ratio > config.prefix.cache_threshold {
                    candidate.prefix_match_chars = matched.chars;
                    let confidence = 0.5
                        * (-matched.age_seconds * 1_000.0
                            / config.prefix.approximate_half_life_ms.max(1) as f64)
                            .exp2();
                    let matched_tokens = affinity_tokens as f64 * ratio * confidence;
                    raw_cached[idx] = matched_tokens;
                    if matched_tokens >= 64.0 {
                        any_real_cache_hit = true;
                        warm_owners += 1;
                    }
                }
            }
        }
    }

    let shadow_match =
        if config.prefix.enabled && !any_real_cache_hit && input_tokens >= MIN_SHADOW_PROMPT_TOKENS
        {
            fingerprint.and_then(|(_, full_fp)| in_flight_shadow.lookup(full_fp))
        } else {
            None
        };

    // CacheRoute-style bounded hot-prefix expansion set: guides cold spills onto
    // deterministic HRW replicas only when `warm_owners < target_k`.
    let expansion_set = if config.prefix.enabled
        && input_tokens >= MIN_SHADOW_PROMPT_TOKENS
        && cluster_load_avg < 0.80
        && let Some((hot_fp, _)) = fingerprint
    {
        let rate_rps = hot_planner.current_rate(hot_fp);
        let avg_cap = candidates
            .iter()
            .map(|c| c.node.max_concurrency() as f64)
            .sum::<f64>()
            / candidates.len() as f64;
        let decode_sec = (fleet_typical_output as f64 * median_tpot.unwrap_or(DEFAULT_TPOT_MS)
            / 1_000.0)
            .max(0.5);
        let replica_rps = (avg_cap / decode_sec).clamp(1.5, 25.0);
        let target_k = (rate_rps / (0.55 * replica_rps)).ceil() as usize;
        if target_k >= 2 && warm_owners < target_k && target_k < candidates.len() {
            Some(hrw_warm_set(hot_fp, candidates, target_k))
        } else {
            None
        }
    } else {
        None
    };

    let latency_scale = config.latency_weight / 0.20;
    let tpot_floor = (0.82 * config.target_tpot_ms).max(min_tpot.unwrap_or(0.0));
    let kv_floor = 0.84_f64.max(min_kv_usage.unwrap_or(0.0));

    for (idx, (candidate, telem)) in candidates.iter_mut().zip(telemetries.iter()).enumerate() {
        let mut raw_cached_tokens = raw_cached[idx];
        let work = telem.snap.workload;
        let physics = telem.snap.physics;

        if config.prefix.enabled
            && !any_real_cache_hit
            && !authoritative_exact[idx]
            && raw_cached_tokens < 1.0
            && telem.active_ratio < 0.70
            && let Some((ref shadow_node, building_tokens, shadow_remaining_ms)) = shadow_match
            && shadow_node == candidate.node.id()
        {
            let effective_remaining_ms = if work.prefill_tokens == 0 {
                0.0
            } else {
                shadow_remaining_ms
            };
            let cold_est_ms = (input_tokens as f64) * DEFAULT_PREFILL_MS_PER_TOKEN;
            if effective_remaining_ms <= cold_est_ms {
                raw_cached_tokens = (building_tokens.min(input_tokens) as f64) * 0.65;
            }
        }

        // True uncached prompt work for workload accounting & KV growth projection
        // (never inflated by load-balancing decay so warm hits don't pollute
        // `pending_prefill_tokens` or `prefill_ms_per_token`).
        candidate.prefill_tokens =
            input_tokens.saturating_sub((raw_cached_tokens.floor() as usize).min(input_tokens));
        candidate.decode_tokens = incoming_decode_tokens;

        let cap = candidate.node.max_concurrency().max(1) as f64;
        let weight = candidate.node.weight();
        let excess = (candidate.normalized_load - least_load).max(0.0) * cap * weight;
        let rel_decay = if config.prefix.balance_abs_threshold == usize::MAX {
            1.0
        } else {
            let abs_thresh = config.prefix.balance_abs_threshold.max(1) as f64;
            let rel_floor = least_load * config.prefix.balance_rel_threshold;
            // Shrink the load-imbalance deadzone smoothly as node utilization
            // approaches saturation so busy nodes shed cache stickiness before
            // hitting concurrency queueing, while idle/moderate nodes stay sticky.
            let deadzone = abs_thresh * (1.0 - telem.active_ratio).clamp(0.0, 1.0);
            let effective_excess = if candidate.normalized_load > rel_floor && excess > deadzone {
                let rel_excess = (candidate.normalized_load - rel_floor) * cap * weight;
                (excess - deadzone).min(rel_excess).max(0.0)
            } else {
                0.0
            };
            let pressure_mult = if authoritative_exact[idx] {
                (0.35 + 1.15 * telem.active_ratio).clamp(0.35, 1.75)
            } else {
                1.0
            };
            1.0 + pressure_mult * effective_excess
                / (abs_thresh * config.prefix.balance_rel_threshold)
        };
        let health_penalty = match telem.snap.health {
            HealthState::Healthy => 0.0,
            HealthState::Degraded => 0.35,
            HealthState::Starting => 0.15,
            HealthState::Unhealthy => unreachable!("unhealthy nodes were filtered"),
        };

        // Idle-time optimistic decay toward fleet median prevents recovered
        // stragglers from remaining blackholed for the full 60s staleness window,
        // while a 15s grace period avoids re-probing active stragglers too early.
        let eff_tpot = decay_idle_toward_median(
            physics.tpot_ewma_ms,
            physics.tpot_age_secs,
            telem.snap.local_active,
            median_tpot,
        );
        let eff_base_tpot = decay_idle_toward_median(
            physics.base_tpot_ewma_ms,
            physics.tpot_age_secs,
            telem.snap.local_active,
            median_base_tpot,
        );
        let eff_ttft = decay_idle_toward_median(
            physics.ttft_ewma_ms,
            physics.ttft_age_secs,
            telem.snap.local_active,
            median_ttft,
        );

        // Strip cache affinity on actively erroring, degraded, 429-ing, or
        // straggler nodes so warm prefixes never pull traffic into impaired replicas
        // (never penalize normal `Starting` nodes before their first active probe).
        let degraded_penalty = if telem.snap.health == HealthState::Degraded {
            0.35
        } else {
            0.0
        };
        let straggler_cache_excess = match (eff_base_tpot, median_base_tpot) {
            (Some(base_i), Some(med_base)) if med_base > 0.0 => (base_i / med_base - 1.60).max(0.0),
            _ => 0.0,
        };
        let health_decay = 1.0
            + 4.0 * physics.error_ewma_decayed
            + 3.0 * degraded_penalty
            + 2.5 * physics.overload_backoff
            + 3.0 * straggler_cache_excess;
        let credited =
            (raw_cached_tokens / (rel_decay * global_decay * health_decay)).floor() as usize;
        let scored_prefill_tokens = input_tokens.saturating_sub(credited);

        // 1. Concurrency utilization + health/error/429 backoff.
        let load_term = config.load_weight * candidate.normalized_load;
        let error_term = config.error_weight
            * (1.25 * physics.error_ewma_decayed
                + health_penalty
                + 0.80 * physics.overload_backoff);

        // 2. Token-level prefill, decode, and active-KV HBM bandwidth work,
        //    modulated by load-invariant hardware speed when heterogeneous.
        let hw_speed_ratio = match (eff_base_tpot, median_base_tpot) {
            (Some(base_i), Some(med_base)) if med_base > 0.0 => {
                let ratio = (base_i / med_base).clamp(0.55, 3.5);
                if (ratio - 1.0).abs() < 0.35 {
                    1.0
                } else {
                    ratio
                }
            }
            _ => 1.0,
        };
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
        let token_term = (config.prefill_weight
            * (pending_prefill / config.prefill_token_scale as f64)
            * hw_speed_ratio
            + config.decode_weight * (pending_decode / config.decode_token_scale as f64)
            + active_kv_term)
            / weight;

        // 3. Observed TTFT baseline + relative TPOT spread + avoidable TPOT SLO
        //    hinge + load-invariant straggler detector.
        let latency_term = if config.latency_weight <= 0.0 {
            0.0
        } else {
            let observed_ttft_ms = eff_ttft.or(physics.latency_ewma_ms).unwrap_or(0.0);
            let ttft_base = config.latency_weight * (observed_ttft_ms / config.target_latency_ms);
            let tpot_extra = if let Some(tpot_i) = eff_tpot {
                let avoidable_excess = ((tpot_i - tpot_floor).max(0.0)) / config.target_tpot_ms;
                let slo_penalty = 2.0 * avoidable_excess * avoidable_excess;
                let spread_excess = min_tpot.map_or(0.0, |lo| {
                    ((tpot_i - lo * 1.15).max(0.0)) / config.target_tpot_ms
                });
                let spread_penalty = 0.50 * spread_excess;
                let straggler_penalty = match (eff_base_tpot, median_base_tpot) {
                    (Some(base_i), Some(med_base)) if med_base > 0.0 => {
                        2.0 * (base_i / med_base - 1.55).max(0.0)
                    }
                    _ => 0.0,
                };
                let hetero_bias = if heterogeneous_hw
                    && let (Some(base_i), Some(best_base)) = (eff_base_tpot, min_base_tpot)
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
        };

        // 4. Smooth KV-memory preemption barrier (with 1s-window local KV delta
        //    compensation) & pre-watermark waiting ramp.
        let barrier_term = if let Some(pressure) = telem.snap.vllm {
            let kv_barrier = if config.kv_pressure_weight > 0.0
                && let Some(usage) = pressure.kv_cache_usage
            {
                let kv_delta_tokens =
                    (work.active_kv_tokens as f64) - (pressure.active_kv_tokens_at_scrape as f64);
                let adjusted_usage = (usage
                    + (kv_delta_tokens / telem.est_kv_capacity_tokens).clamp(-0.20, 0.40))
                .clamp(0.0, 1.25);
                let new_kv = (candidate.prefill_tokens + candidate.decode_tokens) as f64;
                let projected =
                    (adjusted_usage + new_kv / telem.est_kv_capacity_tokens).clamp(0.0, 1.25);
                let rel_over = ((projected - kv_floor).max(0.0)) / (1.0 - kv_floor).max(0.10);
                let abs_over = ((projected - 0.90).max(0.0)) / 0.10;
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
            let wait_ramp = 1.0 * wait_ratio * wait_ratio;
            kv_barrier + preempt_penalty + wait_ramp
        } else {
            0.0
        };

        // 5. High-water Preble eviction cost protecting hot KV pools from cold requests.
        let eviction_term = if config.prefix.enabled
            && config.eviction_weight > 0.0
            && input_tokens >= MIN_SHADOW_PROMPT_TOKENS
            && let Some(pressure) = telem.snap.vllm
            && let Some(usage) = pressure.kv_cache_usage
            && usage > 0.80
            && let Some(hit_ratio) = pressure.cache_hit_ratio
            && hit_ratio > 0.35
        {
            let miss_ratio = 1.0 - (raw_cached_tokens / input_tokens.max(1) as f64).clamp(0.0, 1.0);
            if miss_ratio > 0.60 {
                let pressure_factor = ((usage - 0.80) / 0.20).clamp(0.0, 1.0);
                let size_factor = (candidate.prefill_tokens as f64 / 4_096.0).min(2.0);
                config.eviction_weight * pressure_factor * hit_ratio * miss_ratio * size_factor
            } else {
                0.0
            }
        } else {
            0.0
        };

        // 6. Hot-prefix bounded replica expansion tie-breaker.
        let warm_set_bonus = if credited == 0
            && let Some(ref set) = expansion_set
            && set.contains(candidate.node.id())
        {
            -0.06
        } else {
            0.0
        };

        candidate.score = load_term
            + error_term
            + token_term
            + latency_term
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
        // Busy node never decays optimistically.
        assert_eq!(
            decay_idle_toward_median(Some(80.0), Some(30.0), 1, Some(20.0)),
            Some(80.0)
        );
        // Idle within grace window does not decay prematurely.
        assert_eq!(
            decay_idle_toward_median(Some(80.0), Some(IDLE_EXPLORE_GRACE_SECS), 0, Some(20.0)),
            Some(80.0)
        );
        // After one half-life past grace, excess above median halves.
        let half = decay_idle_toward_median(
            Some(80.0),
            Some(IDLE_EXPLORE_GRACE_SECS + IDLE_EXPLORE_HALF_LIFE_SECS),
            0,
            Some(20.0),
        )
        .unwrap();
        assert!((half - 50.0).abs() < 1e-6, "expected 50.0, got {half}");
        // Healthy fast nodes below median are never pushed up.
        assert_eq!(
            decay_idle_toward_median(Some(15.0), Some(40.0), 0, Some(20.0)),
            Some(15.0)
        );
    }
}
