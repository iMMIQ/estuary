//! Benchmark metrics, SLO Goodput calculation, Jain's fairness index, and
//! Markdown/JSON reporting.

use std::fmt::Write as _;

use serde::Serialize;

/// Per-request outcome collected by the simulator.
#[derive(Clone, Debug)]
pub struct RequestOutcome {
    pub req_id: u64,
    pub arrived_us: u64,
    pub completed_us: u64,
    pub queue_wait_ms: f64,
    pub ttft_ms: Option<f64>,
    pub tpot_ms: Option<f64>,
    pub e2e_ms: Option<f64>,
    pub prompt_tokens: usize,
    pub cached_tokens: usize,
    pub output_tokens: usize,
    pub preemptions: usize,
    pub node_id: Option<String>,
    pub status: RequestStatus,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RequestStatus {
    Ok,
    Error,
    TimedOut,
}

/// Aggregated steady-state metrics for one `(scenario, policy)` benchmark run.
#[derive(Clone, Debug, Serialize)]
pub struct RunReport {
    pub scenario: String,
    pub policy: String,
    pub rate_scale: f64,
    pub total_requests: usize,
    pub measured_requests: usize,
    pub completed_requests: usize,
    pub errors: usize,
    pub timeouts: usize,
    pub slo_attainment_pct: f64,
    pub goodput_rps: f64,
    pub output_tok_s: f64,
    pub ttft_p50_ms: f64,
    pub ttft_p95_ms: f64,
    pub ttft_p99_ms: f64,
    pub tpot_p50_ms: f64,
    pub tpot_p95_ms: f64,
    pub tpot_p99_ms: f64,
    pub e2e_p50_ms: f64,
    pub e2e_p95_ms: f64,
    pub e2e_p99_ms: f64,
    pub queue_wait_p95_ms: f64,
    pub queue_wait_p99_ms: f64,
    pub cache_hit_rate_pct: f64,
    pub preemptions: usize,
    pub jain_fairness: f64,
    pub max_min_load_ratio: f64,
    pub remote_tokenizations: usize,
    pub tokenization_cache_hit_pct: f64,
    pub wall_ms: u64,
}

pub struct ReportInputs<'a> {
    pub scenario: &'a str,
    pub policy: &'a str,
    pub rate_scale: f64,
    pub warmup_fraction: f64,
    pub ttft_slo_ms: f64,
    pub tpot_slo_ms: f64,
    pub node_weights: &'a [(String, f64)],
    pub outcomes: &'a [RequestOutcome],
    pub total_preemptions: usize,
    pub remote_tokenizations: usize,
    pub tokenization_hits: usize,
    pub wall_ms: u64,
}

#[allow(clippy::too_many_lines)]
pub fn summarize_run(input: &ReportInputs<'_>) -> RunReport {
    let mut ordered: Vec<&RequestOutcome> = input.outcomes.iter().collect();
    ordered.sort_by_key(|item| (item.arrived_us, item.req_id));
    let total_requests = ordered.len();
    #[allow(clippy::cast_possible_truncation, clippy::cast_sign_loss)]
    let warmup_count =
        ((total_requests as f64) * input.warmup_fraction.clamp(0.0, 0.5)).floor() as usize;
    let steady = if warmup_count < ordered.len() {
        &ordered[warmup_count..]
    } else {
        &ordered[..]
    };
    let measured_requests = steady.len();

    let mut ttfts = Vec::with_capacity(measured_requests);
    let mut tpots = Vec::with_capacity(measured_requests);
    let mut e2es = Vec::with_capacity(measured_requests);
    let mut waits = Vec::with_capacity(measured_requests);

    let mut completed = 0usize;
    let mut errors = 0usize;
    let mut timeouts = 0usize;
    let mut slo_met = 0usize;
    let mut prompt_tokens = 0_u64;
    let mut cached_tokens = 0_u64;
    let mut output_tokens = 0_u64;

    let mut per_node_counts: std::collections::HashMap<&str, usize> =
        std::collections::HashMap::new();
    let mut first_arrival_us = u64::MAX;
    let mut last_complete_us = 0_u64;

    for item in steady {
        first_arrival_us = first_arrival_us.min(item.arrived_us);
        last_complete_us = last_complete_us.max(item.completed_us);
        waits.push(item.queue_wait_ms);
        if let Some(node_id) = item.node_id.as_deref() {
            *per_node_counts.entry(node_id).or_default() += 1;
        }
        match item.status {
            RequestStatus::Ok => {
                completed += 1;
                prompt_tokens = prompt_tokens.saturating_add(item.prompt_tokens as u64);
                cached_tokens = cached_tokens.saturating_add(item.cached_tokens as u64);
                output_tokens = output_tokens.saturating_add(item.output_tokens as u64);
                let ttft = item.ttft_ms.unwrap_or(f64::INFINITY);
                let tpot = item.tpot_ms.unwrap_or(0.0);
                let e2e = item.e2e_ms.unwrap_or(f64::INFINITY);
                ttfts.push(ttft);
                tpots.push(tpot);
                e2es.push(e2e);
                if ttft <= input.ttft_slo_ms && tpot <= input.tpot_slo_ms {
                    slo_met += 1;
                }
            }
            RequestStatus::Error => errors += 1,
            RequestStatus::TimedOut => timeouts += 1,
        }
    }

    let steady_secs = if last_complete_us > first_arrival_us {
        (last_complete_us - first_arrival_us) as f64 / 1_000_000.0
    } else {
        1.0
    };
    let slo_attainment_pct = if measured_requests > 0 {
        (slo_met as f64 / measured_requests as f64) * 100.0
    } else {
        0.0
    };
    let goodput_rps = slo_met as f64 / steady_secs;
    let output_tok_s = output_tokens as f64 / steady_secs;
    let cache_hit_rate_pct = if prompt_tokens > 0 {
        (cached_tokens as f64 / prompt_tokens as f64) * 100.0
    } else {
        0.0
    };

    // Normalized per-node load (requests / weight) for Jain's fairness index.
    let normalized_loads: Vec<f64> = input
        .node_weights
        .iter()
        .map(|(id, weight)| {
            let count = per_node_counts.get(id.as_str()).copied().unwrap_or(0) as f64;
            count / weight.max(1e-9)
        })
        .collect();
    let jain_fairness = jain_index(&normalized_loads);
    let max_load = normalized_loads.iter().copied().fold(0.0_f64, f64::max);
    let min_positive = normalized_loads
        .iter()
        .copied()
        .fold(f64::INFINITY, f64::min);
    let max_min_load_ratio = if min_positive > 0.0 && min_positive.is_finite() {
        max_load / min_positive
    } else if max_load == 0.0 {
        1.0
    } else {
        f64::INFINITY
    };

    let tok_total = input.remote_tokenizations + input.tokenization_hits;
    let tokenization_cache_hit_pct = if tok_total > 0 {
        (input.tokenization_hits as f64 / tok_total as f64) * 100.0
    } else {
        0.0
    };

    RunReport {
        scenario: input.scenario.to_owned(),
        policy: input.policy.to_owned(),
        rate_scale: input.rate_scale,
        total_requests,
        measured_requests,
        completed_requests: completed,
        errors,
        timeouts,
        slo_attainment_pct,
        goodput_rps,
        output_tok_s,
        ttft_p50_ms: percentile(&mut ttfts, 50.0),
        ttft_p95_ms: percentile(&mut ttfts, 95.0),
        ttft_p99_ms: percentile(&mut ttfts, 99.0),
        tpot_p50_ms: percentile(&mut tpots, 50.0),
        tpot_p95_ms: percentile(&mut tpots, 95.0),
        tpot_p99_ms: percentile(&mut tpots, 99.0),
        e2e_p50_ms: percentile(&mut e2es, 50.0),
        e2e_p95_ms: percentile(&mut e2es, 95.0),
        e2e_p99_ms: percentile(&mut e2es, 99.0),
        queue_wait_p95_ms: percentile(&mut waits, 95.0),
        queue_wait_p99_ms: percentile(&mut waits, 99.0),
        cache_hit_rate_pct,
        preemptions: input.total_preemptions,
        jain_fairness,
        max_min_load_ratio: if max_min_load_ratio.is_finite() {
            max_min_load_ratio
        } else {
            999.0
        },
        remote_tokenizations: input.remote_tokenizations,
        tokenization_cache_hit_pct,
        wall_ms: input.wall_ms,
    }
}

fn percentile(values: &mut [f64], p: f64) -> f64 {
    if values.is_empty() {
        return 0.0;
    }
    values.sort_by(f64::total_cmp);
    #[allow(clippy::cast_possible_truncation, clippy::cast_sign_loss)]
    let idx = (((values.len() - 1) as f64) * (p / 100.0)).round() as usize;
    values[idx.min(values.len() - 1)]
}

fn jain_index(values: &[f64]) -> f64 {
    if values.is_empty() {
        return 1.0;
    }
    let sum: f64 = values.iter().sum();
    let sum_sq: f64 = values.iter().map(|v| v * v).sum();
    if sum_sq <= 0.0 {
        return 1.0;
    }
    (sum * sum) / (values.len() as f64 * sum_sq)
}

/// Format benchmark reports grouped by `(scenario, rate_scale)` as a clean
/// Markdown comparison table.
pub fn format_markdown(reports: &[RunReport]) -> String {
    let mut out = String::new();
    let mut current_group: Option<(&str, i64)> = None;
    for report in reports {
        #[allow(clippy::cast_possible_truncation)]
        let rate_key = (report.rate_scale * 1000.0).round() as i64;
        let group = (report.scenario.as_str(), rate_key);
        if current_group != Some(group) {
            if current_group.is_some() {
                out.push('\n');
            }
            let _ = writeln!(
                out,
                "### Scenario: `{}` (rate_scale={:.2}, measured={}/{})\n",
                report.scenario, report.rate_scale, report.measured_requests, report.total_requests,
            );
            out.push_str("| Policy | SLO% | Goodput (rps) | TTFT p50 | TTFT p95 | TTFT p99 | TPOT p95 | TPOT p99 | E2E p95 | Cache Hit% | Preempt | Err/TO | Jain |\n");
            out.push_str(
                "| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |\n",
            );
            current_group = Some(group);
        }
        let _ = writeln!(
            out,
            "| `{}` | {:.1}% | {:.2} | {:.0}ms | {:.0}ms | {:.0}ms | {:.1}ms | {:.1}ms | {:.0}ms | {:.1}% | {} | {}/{} | {:.3} |",
            report.policy,
            report.slo_attainment_pct,
            report.goodput_rps,
            report.ttft_p50_ms,
            report.ttft_p95_ms,
            report.ttft_p99_ms,
            report.tpot_p95_ms,
            report.tpot_p99_ms,
            report.e2e_p95_ms,
            report.cache_hit_rate_pct,
            report.preemptions,
            report.errors,
            report.timeouts,
            report.jain_fairness,
        );
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn jain_index_is_one_for_equal_loads_and_drops_on_skew() {
        assert!((jain_index(&[10.0, 10.0, 10.0, 10.0]) - 1.0).abs() < 1e-9);
        let skewed = jain_index(&[40.0, 0.0, 0.0, 0.0]);
        assert!((skewed - 0.25).abs() < 1e-9);
    }
}
