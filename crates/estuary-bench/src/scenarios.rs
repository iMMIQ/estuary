//! Eight realistic LLM load-balancing benchmark scenarios spanning multi-turn
//! coding agents, Zipf hot prefixes, prefill/decode co-location, `BurstGPT`
//! bursts, reasoning output variance, heterogeneous fleets, gray failures, and
//! rolling restarts with multimodal chunks.

use std::collections::{HashMap, VecDeque};

use clap::ValueEnum;

use crate::{
    engine::{BLOCK_SIZE, NodeHardwareProfile},
    rng::SimRng,
    trace::{ClusterNodeSpec, FaultAction, FaultEvent, ScenarioSpec, WorkloadItem},
};

#[derive(Clone, Copy, Debug, Eq, PartialEq, ValueEnum)]
pub enum ScenarioKind {
    /// Multi-turn coding agent sessions (Claude Code / Codex style) with
    /// growing context and shared repository system/tool prompts.
    AgentCoding,
    /// Zipf-skewed hot system/document prefix exceeding single-node capacity.
    HotPrefixSkew,
    /// Co-located prefill-heavy RAG/summarization and decode-heavy chat.
    MixedPrefillDecode,
    /// BurstGPT-style alternating quiet baseline and 1.4x capacity bursts.
    BurstTraffic,
    /// Reasoning model workload with high bimodal output-length variance.
    ReasoningVariance,
    /// Mixed 2x-fast strong workers and standard workers with weighted caps.
    HeterogeneousFleet,
    /// Straggler slowdown, gray 5xx failure + recovery, and external vLLM load.
    StragglerAndNoisy,
    /// Rolling node restart (KV clear), drain/resume, and multimodal chunks.
    RollingRestartMultimodal,
}

impl ScenarioKind {
    pub const ALL: [Self; 8] = [
        Self::AgentCoding,
        Self::HotPrefixSkew,
        Self::MixedPrefillDecode,
        Self::BurstTraffic,
        Self::ReasoningVariance,
        Self::HeterogeneousFleet,
        Self::StragglerAndNoisy,
        Self::RollingRestartMultimodal,
    ];

    pub fn slug(self) -> &'static str {
        match self {
            Self::AgentCoding => "agent-coding",
            Self::HotPrefixSkew => "hot-prefix-skew",
            Self::MixedPrefillDecode => "mixed-prefill-decode",
            Self::BurstTraffic => "burst-traffic",
            Self::ReasoningVariance => "reasoning-variance",
            Self::HeterogeneousFleet => "heterogeneous-fleet",
            Self::StragglerAndNoisy => "straggler-and-noisy",
            Self::RollingRestartMultimodal => "rolling-restart-multimodal",
        }
    }
}

/// Build a deterministic benchmark scenario. `scale` multiplies request count
/// (default `1.0`), and `rate_scale` multiplies arrival rate (default `1.0`).
pub fn build_scenario(
    kind: ScenarioKind,
    seed: u64,
    rate_scale: f64,
    request_scale: f64,
) -> ScenarioSpec {
    let mut rng = SimRng::seeded(seed ^ ((kind as u64).wrapping_mul(0x9e37_79b9_7f4a_7c15)));
    let rate = rate_scale.max(0.05);
    let scale = request_scale.max(0.1);
    match kind {
        ScenarioKind::AgentCoding => build_agent_coding(&mut rng, rate, scale),
        ScenarioKind::HotPrefixSkew => build_hot_prefix_skew(&mut rng, rate, scale),
        ScenarioKind::MixedPrefillDecode => build_mixed_prefill_decode(&mut rng, rate, scale),
        ScenarioKind::BurstTraffic => build_burst_traffic(&mut rng, rate, scale),
        ScenarioKind::ReasoningVariance => build_reasoning_variance(&mut rng, rate, scale),
        ScenarioKind::HeterogeneousFleet => build_heterogeneous_fleet(&mut rng, rate, scale),
        ScenarioKind::StragglerAndNoisy => build_straggler_and_noisy(&mut rng, rate, scale),
        ScenarioKind::RollingRestartMultimodal => {
            build_rolling_restart_multimodal(&mut rng, rate, scale)
        }
    }
}

#[allow(clippy::cast_possible_truncation, clippy::cast_sign_loss)]
fn scaled(base: usize, scale: f64) -> usize {
    ((base as f64) * scale).round().max(8.0) as usize
}

fn shared_prefix_blocks(namespace: u64, count: usize) -> Vec<u64> {
    (0..count)
        .map(|idx| namespace.wrapping_mul(1_000_003).wrapping_add(idx as u64))
        .collect()
}

fn build_agent_coding(rng: &mut SimRng, rate: f64, scale: f64) -> ScenarioSpec {
    let sessions = scaled(70, scale);
    let mut initial_requests = Vec::with_capacity(sessions);
    let mut session_followups: HashMap<u64, VecDeque<WorkloadItem>> = HashMap::new();
    let mut req_id = 1_u64;
    let mut now_us = 0_u64;

    // 4 shared repo/system prompts (each 1,536 tokens = 96 blocks) so sessions
    // share base system+tools prefixes and also accumulate long per-session history.
    let system_templates: Vec<Vec<u64>> = (0_u64..4)
        .map(|idx| shared_prefix_blocks(10 + idx, 96))
        .collect();

    for session_idx in 0..sessions {
        let session_id = (session_idx as u64) + 1;
        now_us = now_us.saturating_add(rng.exp_interarrival_us(1.4 * rate));
        let turns = rng.gen_inclusive(6, 10);
        let template_idx = rng.zipf(system_templates.len(), 1.1);
        let mut history_blocks = system_templates[template_idx].clone();

        for turn in 0..turns {
            // Each agent turn appends tool output + user/assistant delta (256..768 tokens).
            let delta_blocks = rng.gen_inclusive(16, 48);
            for offset in 0..delta_blocks {
                history_blocks.push(
                    session_id
                        .wrapping_mul(100_003)
                        .wrapping_add((turn as u64).wrapping_mul(997))
                        .wrapping_add(offset as u64),
                );
            }
            let prompt_tokens = history_blocks.len() * BLOCK_SIZE;
            let output_tokens = rng.log_normal_usize(140.0, 0.55, 32, 480);
            let think_time_us = (rng.gen_inclusive(600, 2_500) as u64) * 1_000;
            let item = WorkloadItem {
                req_id,
                arrival_us: if turn == 0 { now_us } else { 0 },
                session_id: Some(session_id),
                think_time_us,
                prompt_tokens,
                output_tokens,
                max_tokens: Some(1_024),
                raw_block_ids: history_blocks.clone(),
                special_block_index: None,
                multimodal: false,
            };
            req_id += 1;
            if turn == 0 {
                initial_requests.push(item);
            } else {
                session_followups
                    .entry(session_id)
                    .or_default()
                    .push_back(item);
            }
        }
    }

    ScenarioSpec {
        name: ScenarioKind::AgentCoding.slug().to_owned(),
        description: "Multi-turn coding agents with shared repo prompts and snowballing context"
            .to_owned(),
        nodes: ClusterNodeSpec::homogeneous(8, 16, 2_048),
        initial_requests,
        session_followups,
        faults: Vec::new(),
        ttft_slo_ms: 1_500.0,
        tpot_slo_ms: 60.0,
        client_timeout_ms: 30_000,
        warmup_fraction: 0.15,
    }
}

fn build_hot_prefix_skew(rng: &mut SimRng, rate: f64, scale: f64) -> ScenarioSpec {
    let total = scaled(500, scale);
    let mut initial_requests = Vec::with_capacity(total);
    let mut now_us = 0_u64;

    // 16 RAG / system prompt templates (each 4,096 tokens = 256 blocks), Zipf skewed
    // so rank-0 gets ~50% of traffic — exceeding single-node throughput and testing
    // cache-affinity spill/decay.
    let templates: Vec<Vec<u64>> = (0_u64..16)
        .map(|idx| shared_prefix_blocks(200 + idx, 256))
        .collect();

    for idx in 0..total {
        let req_id = (idx as u64) + 1;
        now_us = now_us.saturating_add(rng.exp_interarrival_us(12.0 * rate));
        let template_idx = rng.zipf(templates.len(), 1.35);
        let mut blocks = templates[template_idx].clone();
        let suffix_blocks = rng.gen_inclusive(8, 32);
        for offset in 0..suffix_blocks {
            blocks.push(req_id.wrapping_mul(10_007).wrapping_add(offset as u64));
        }
        let prompt_tokens = blocks.len() * BLOCK_SIZE;
        let output_tokens = rng.log_normal_usize(128.0, 0.45, 32, 384);
        initial_requests.push(WorkloadItem {
            req_id,
            arrival_us: now_us,
            session_id: None,
            think_time_us: 0,
            prompt_tokens,
            output_tokens,
            max_tokens: Some(512),
            raw_block_ids: blocks,
            special_block_index: None,
            multimodal: false,
        });
    }

    ScenarioSpec {
        name: ScenarioKind::HotPrefixSkew.slug().to_owned(),
        description: "Zipf hot-prefix RAG/system prompt overload testing cache affinity vs spill"
            .to_owned(),
        nodes: ClusterNodeSpec::homogeneous(8, 16, 2_048),
        initial_requests,
        session_followups: HashMap::new(),
        faults: Vec::new(),
        ttft_slo_ms: 1_500.0,
        tpot_slo_ms: 60.0,
        client_timeout_ms: 30_000,
        warmup_fraction: 0.15,
    }
}

fn build_mixed_prefill_decode(rng: &mut SimRng, rate: f64, scale: f64) -> ScenarioSpec {
    let total = scaled(500, scale);
    let mut initial_requests = Vec::with_capacity(total);
    let mut now_us = 0_u64;

    for idx in 0..total {
        let req_id = (idx as u64) + 1;
        now_us = now_us.saturating_add(rng.exp_interarrival_us(11.5 * rate));
        let prefill_heavy = rng.next_f64() < 0.18;
        let (prompt_blocks, output_tokens) = if prefill_heavy {
            (
                rng.gen_inclusive(400, 640), // 6,400..10,240 prompt tokens
                rng.gen_inclusive(24, 80),
            )
        } else {
            (
                rng.gen_inclusive(16, 40), // 256..640 prompt tokens
                rng.log_normal_usize(360.0, 0.45, 120, 900),
            )
        };
        let blocks = (0..prompt_blocks)
            .map(|offset| req_id.wrapping_mul(100_003).wrapping_add(offset as u64))
            .collect();
        initial_requests.push(WorkloadItem {
            req_id,
            arrival_us: now_us,
            session_id: None,
            think_time_us: 0,
            prompt_tokens: prompt_blocks * BLOCK_SIZE,
            output_tokens,
            max_tokens: Some(if prefill_heavy { 128 } else { 1_024 }),
            raw_block_ids: blocks,
            special_block_index: None,
            multimodal: false,
        });
    }

    ScenarioSpec {
        name: ScenarioKind::MixedPrefillDecode.slug().to_owned(),
        description:
            "18% long-prefill summarization co-located with 82% long-decode interactive chat"
                .to_owned(),
        nodes: ClusterNodeSpec::homogeneous(8, 16, 3_072),
        initial_requests,
        session_followups: HashMap::new(),
        faults: Vec::new(),
        ttft_slo_ms: 1_500.0,
        tpot_slo_ms: 55.0,
        client_timeout_ms: 30_000,
        warmup_fraction: 0.15,
    }
}

fn build_burst_traffic(rng: &mut SimRng, rate: f64, scale: f64) -> ScenarioSpec {
    let total = scaled(520, scale);
    let mut initial_requests = Vec::with_capacity(total);
    let mut now_us = 0_u64;
    let templates: Vec<Vec<u64>> = (0_u64..8)
        .map(|idx| shared_prefix_blocks(400 + idx, 128))
        .collect();

    for idx in 0..total {
        let req_id = (idx as u64) + 1;
        // 25s period: 15s quiet (4 RPS) + 10s heavy burst (22 RPS).
        let phase_ms = (now_us / 1_000) % 25_000;
        let instant_rps = if phase_ms >= 15_000 { 22.0 } else { 4.5 };
        now_us = now_us.saturating_add(rng.exp_interarrival_us(instant_rps * rate));

        let use_shared = rng.next_f64() < 0.65;
        let mut blocks = if use_shared {
            templates[rng.zipf(templates.len(), 1.1)].clone()
        } else {
            Vec::new()
        };
        let unique_blocks = rng.log_normal_usize(48.0, 0.7, 8, 256);
        for offset in 0..unique_blocks {
            blocks.push(req_id.wrapping_mul(50_021).wrapping_add(offset as u64));
        }
        let prompt_tokens = blocks.len() * BLOCK_SIZE;
        let output_tokens = rng.log_normal_usize(150.0, 0.6, 24, 512);
        initial_requests.push(WorkloadItem {
            req_id,
            arrival_us: now_us,
            session_id: None,
            think_time_us: 0,
            prompt_tokens,
            output_tokens,
            max_tokens: Some(1_024),
            raw_block_ids: blocks,
            special_block_index: None,
            multimodal: false,
        });
    }

    ScenarioSpec {
        name: ScenarioKind::BurstTraffic.slug().to_owned(),
        description: "BurstGPT-style alternating quiet periods and 5x arrival spikes".to_owned(),
        nodes: ClusterNodeSpec::homogeneous(8, 12, 2_048),
        initial_requests,
        session_followups: HashMap::new(),
        faults: Vec::new(),
        ttft_slo_ms: 2_500.0,
        tpot_slo_ms: 70.0,
        client_timeout_ms: 30_000,
        warmup_fraction: 0.15,
    }
}

fn build_reasoning_variance(rng: &mut SimRng, rate: f64, scale: f64) -> ScenarioSpec {
    let total = scaled(460, scale);
    let mut initial_requests = Vec::with_capacity(total);
    let mut now_us = 0_u64;
    let system = shared_prefix_blocks(600, 96); // 1,536-token reasoning system prompt

    for idx in 0..total {
        let req_id = (idx as u64) + 1;
        now_us = now_us.saturating_add(rng.exp_interarrival_us(8.5 * rate));
        let mut blocks = system.clone();
        let user_blocks = rng.gen_inclusive(16, 80);
        for offset in 0..user_blocks {
            blocks.push(req_id.wrapping_mul(70_001).wrapping_add(offset as u64));
        }
        // Bimodal reasoning output: 75% quick answers (40..140 tok), 25% deep chain-of-thought (800..1,800 tok).
        let deep_thought = rng.next_f64() < 0.25;
        let output_tokens = if deep_thought {
            rng.gen_inclusive(800, 1_800)
        } else {
            rng.gen_inclusive(40, 140)
        };
        initial_requests.push(WorkloadItem {
            req_id,
            arrival_us: now_us,
            session_id: None,
            think_time_us: 0,
            prompt_tokens: blocks.len() * BLOCK_SIZE,
            output_tokens,
            max_tokens: Some(4_096),
            raw_block_ids: blocks,
            special_block_index: None,
            multimodal: false,
        });
    }

    ScenarioSpec {
        name: ScenarioKind::ReasoningVariance.slug().to_owned(),
        description: "Bimodal reasoning outputs (short vs 1,800-token chain-of-thought)".to_owned(),
        nodes: ClusterNodeSpec::homogeneous(8, 16, 3_072),
        initial_requests,
        session_followups: HashMap::new(),
        faults: Vec::new(),
        ttft_slo_ms: 1_500.0,
        tpot_slo_ms: 45.0,
        client_timeout_ms: 45_000,
        warmup_fraction: 0.15,
    }
}

fn build_heterogeneous_fleet(rng: &mut SimRng, rate: f64, scale: f64) -> ScenarioSpec {
    let mut nodes = Vec::with_capacity(6);
    for idx in 0..2 {
        nodes.push(ClusterNodeSpec {
            id: format!("strong-{idx:02}"),
            max_concurrency: 24,
            weight: 1.5,
            hardware: NodeHardwareProfile::strong(),
            waiting_threshold: 12,
        });
    }
    for idx in 0..4 {
        nodes.push(ClusterNodeSpec {
            id: format!("standard-{idx:02}"),
            max_concurrency: 12,
            weight: 1.0,
            hardware: NodeHardwareProfile::default(),
            waiting_threshold: 8,
        });
    }

    let total = scaled(500, scale);
    let mut initial_requests = Vec::with_capacity(total);
    let mut now_us = 0_u64;
    let templates: Vec<Vec<u64>> = (0_u64..10)
        .map(|idx| shared_prefix_blocks(800 + idx, 160))
        .collect();

    for idx in 0..total {
        let req_id = (idx as u64) + 1;
        now_us = now_us.saturating_add(rng.exp_interarrival_us(8.5 * rate));
        let mut blocks = templates[rng.zipf(templates.len(), 1.15)].clone();
        let suffix_blocks = rng.gen_inclusive(16, 96);
        for offset in 0..suffix_blocks {
            blocks.push(req_id.wrapping_mul(80_021).wrapping_add(offset as u64));
        }
        initial_requests.push(WorkloadItem {
            req_id,
            arrival_us: now_us,
            session_id: None,
            think_time_us: 0,
            prompt_tokens: blocks.len() * BLOCK_SIZE,
            output_tokens: rng.log_normal_usize(180.0, 0.5, 32, 600),
            max_tokens: Some(1_024),
            raw_block_ids: blocks,
            special_block_index: None,
            multimodal: false,
        });
    }

    ScenarioSpec {
        name: ScenarioKind::HeterogeneousFleet.slug().to_owned(),
        description: "2x strong (weight=1.5, 2x speed) + 4x standard workers under mixed traffic"
            .to_owned(),
        nodes,
        initial_requests,
        session_followups: HashMap::new(),
        faults: Vec::new(),
        ttft_slo_ms: 1_500.0,
        tpot_slo_ms: 60.0,
        client_timeout_ms: 30_000,
        warmup_fraction: 0.15,
    }
}

fn build_straggler_and_noisy(rng: &mut SimRng, rate: f64, scale: f64) -> ScenarioSpec {
    let total = scaled(520, scale);
    let mut initial_requests = Vec::with_capacity(total);
    let mut now_us = 0_u64;
    let templates: Vec<Vec<u64>> = (0_u64..8)
        .map(|idx| shared_prefix_blocks(900 + idx, 128))
        .collect();

    for idx in 0..total {
        let req_id = (idx as u64) + 1;
        now_us = now_us.saturating_add(rng.exp_interarrival_us(9.0 * rate));
        let mut blocks = templates[rng.zipf(templates.len(), 1.1)].clone();
        let suffix_blocks = rng.gen_inclusive(16, 64);
        for offset in 0..suffix_blocks {
            blocks.push(req_id.wrapping_mul(90_001).wrapping_add(offset as u64));
        }
        initial_requests.push(WorkloadItem {
            req_id,
            arrival_us: now_us,
            session_id: None,
            think_time_us: 0,
            prompt_tokens: blocks.len() * BLOCK_SIZE,
            output_tokens: rng.log_normal_usize(140.0, 0.45, 32, 420),
            max_tokens: Some(1_024),
            raw_block_ids: blocks,
            special_block_index: None,
            multimodal: false,
        });
    }

    let faults = vec![
        // node-00 slows down 4x (straggler) from 12s..45s then recovers.
        FaultEvent {
            at_us: 12_000_000,
            node_id: "node-00".to_owned(),
            action: FaultAction::SetSpeed(4.0),
        },
        FaultEvent {
            at_us: 45_000_000,
            node_id: "node-00".to_owned(),
            action: FaultAction::SetSpeed(1.0),
        },
        // node-01 suffers 45% 5xx gray failures from 18s..36s, then recovers cleanly.
        FaultEvent {
            at_us: 18_000_000,
            node_id: "node-01".to_owned(),
            action: FaultAction::SetFailureRate(0.45),
        },
        FaultEvent {
            at_us: 36_000_000,
            node_id: "node-01".to_owned(),
            action: FaultAction::SetFailureRate(0.0),
        },
        // node-02 receives external noisy-neighbor load directly on vLLM from 22s..48s.
        FaultEvent {
            at_us: 22_000_000,
            node_id: "node-02".to_owned(),
            action: FaultAction::SetExternalLoad {
                running: 12,
                waiting: 8,
            },
        },
        FaultEvent {
            at_us: 22_000_000,
            node_id: "node-02".to_owned(),
            action: FaultAction::SetSpeed(2.5),
        },
        FaultEvent {
            at_us: 48_000_000,
            node_id: "node-02".to_owned(),
            action: FaultAction::SetExternalLoad {
                running: 0,
                waiting: 0,
            },
        },
        FaultEvent {
            at_us: 48_000_000,
            node_id: "node-02".to_owned(),
            action: FaultAction::SetSpeed(1.0),
        },
        // node-03 returns 429 overload bursts briefly from 30s..40s.
        FaultEvent {
            at_us: 30_000_000,
            node_id: "node-03".to_owned(),
            action: FaultAction::SetOverloadRate(0.4),
        },
        FaultEvent {
            at_us: 40_000_000,
            node_id: "node-03".to_owned(),
            action: FaultAction::SetOverloadRate(0.0),
        },
    ];

    ScenarioSpec {
        name: ScenarioKind::StragglerAndNoisy.slug().to_owned(),
        description: "4x straggler, 45% gray 5xx + recovery, 429 overload, and external vLLM load"
            .to_owned(),
        nodes: ClusterNodeSpec::homogeneous(8, 16, 2_048),
        initial_requests,
        session_followups: HashMap::new(),
        faults,
        ttft_slo_ms: 2_000.0,
        tpot_slo_ms: 65.0,
        client_timeout_ms: 30_000,
        warmup_fraction: 0.10,
    }
}

fn build_rolling_restart_multimodal(rng: &mut SimRng, rate: f64, scale: f64) -> ScenarioSpec {
    let total = scaled(520, scale);
    let mut initial_requests = Vec::with_capacity(total);
    let mut now_us = 0_u64;
    let templates: Vec<Vec<u64>> = (0_u64..8)
        .map(|idx| shared_prefix_blocks(1_100 + idx, 160))
        .collect();

    for idx in 0..total {
        let req_id = (idx as u64) + 1;
        now_us = now_us.saturating_add(rng.exp_interarrival_us(11.5 * rate));
        let multimodal = rng.next_f64() < 0.20;
        let mut blocks = if multimodal {
            // Multimodal requests have unique image + trailing text blocks to
            // exercise special-key KV ignore + child text blocks.
            let mut b = Vec::with_capacity(80);
            for offset in 0_u64..80 {
                b.push(req_id.wrapping_mul(110_003).wrapping_add(offset));
            }
            b
        } else {
            let mut b = templates[rng.zipf(templates.len(), 1.2)].clone();
            let suffix = rng.gen_inclusive(16, 48);
            for offset in 0..suffix {
                b.push(req_id.wrapping_mul(110_017).wrapping_add(offset as u64));
            }
            b
        };
        if blocks.is_empty() {
            blocks.push(req_id);
        }
        let special_block_index = (multimodal && blocks.len() > 20).then_some(10);
        initial_requests.push(WorkloadItem {
            req_id,
            arrival_us: now_us,
            session_id: None,
            think_time_us: 0,
            prompt_tokens: blocks.len() * BLOCK_SIZE,
            output_tokens: rng.log_normal_usize(140.0, 0.45, 32, 420),
            max_tokens: Some(1_024),
            raw_block_ids: blocks,
            special_block_index,
            multimodal,
        });
    }

    let faults = vec![
        // node-00 restarts (KV cleared, in-flight aborted) and is briefly down for 4s.
        FaultEvent {
            at_us: 20_000_000,
            node_id: "node-00".to_owned(),
            action: FaultAction::RestartNode,
        },
        FaultEvent {
            at_us: 20_000_000,
            node_id: "node-00".to_owned(),
            action: FaultAction::SetDown(true),
        },
        FaultEvent {
            at_us: 24_000_000,
            node_id: "node-00".to_owned(),
            action: FaultAction::SetDown(false),
        },
        // node-01 drains cleanly for rolling maintenance from 34s..42s, then resumes.
        FaultEvent {
            at_us: 34_000_000,
            node_id: "node-01".to_owned(),
            action: FaultAction::SetDraining(true),
        },
        FaultEvent {
            at_us: 42_000_000,
            node_id: "node-01".to_owned(),
            action: FaultAction::SetDraining(false),
        },
    ];

    ScenarioSpec {
        name: ScenarioKind::RollingRestartMultimodal.slug().to_owned(),
        description: "Rolling restart (KV clear), drain/resume, and 20% multimodal chunked prefill"
            .to_owned(),
        nodes: ClusterNodeSpec::homogeneous(8, 16, 2_048),
        initial_requests,
        session_followups: HashMap::new(),
        faults,
        ttft_slo_ms: 2_000.0,
        tpot_slo_ms: 60.0,
        client_timeout_ms: 30_000,
        warmup_fraction: 0.15,
    }
}
