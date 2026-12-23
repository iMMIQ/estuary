//! Workload representations, prompt materialization, Mooncake JSONL loader, and
//! Estuary `session_log` SQLite importer.

use std::{
    collections::{HashMap, VecDeque},
    fs::File,
    io::{BufRead, BufReader},
    path::Path,
};

use anyhow::{Context, Result, ensure};
use estuary::{
    config::PrefixConfig,
    prefix::{PrefixInput, routing_text},
};
use serde::Deserialize;
use serde_json::{Value, json};

use crate::engine::{BLOCK_SIZE, BlockSpec, NodeHardwareProfile, build_block_chain};

/// Cluster worker specification for a benchmark scenario.
#[derive(Clone, Debug)]
pub struct ClusterNodeSpec {
    pub id: String,
    pub max_concurrency: usize,
    pub weight: f64,
    pub hardware: NodeHardwareProfile,
    pub waiting_threshold: usize,
}

impl ClusterNodeSpec {
    pub fn homogeneous(count: usize, max_concurrency: usize, kv_blocks: usize) -> Vec<Self> {
        (0..count)
            .map(|idx| Self {
                id: format!("node-{idx:02}"),
                max_concurrency,
                weight: 1.0,
                hardware: NodeHardwareProfile {
                    total_kv_blocks: kv_blocks,
                    ..NodeHardwareProfile::default()
                },
                waiting_threshold: 8,
            })
            .collect()
    }
}

/// Scheduled fault or operational event during a benchmark run.
#[derive(Clone, Debug)]
pub struct FaultEvent {
    pub at_us: u64,
    pub node_id: String,
    pub action: FaultAction,
}

#[derive(Clone, Debug)]
pub enum FaultAction {
    SetSpeed(f64),
    SetFailureRate(f64),
    SetOverloadRate(f64),
    SetDown(bool),
    SetExternalLoad { running: usize, waiting: usize },
    RestartNode,
    SetDraining(bool),
}

/// Single logical inference request in a benchmark trace.
#[derive(Clone, Debug)]
pub struct WorkloadItem {
    pub req_id: u64,
    pub arrival_us: u64,
    pub session_id: Option<u64>,
    pub think_time_us: u64,
    pub prompt_tokens: usize,
    pub output_tokens: usize,
    pub max_tokens: Option<usize>,
    pub raw_block_ids: Vec<u64>,
    pub special_block_index: Option<usize>,
    pub multimodal: bool,
}

impl WorkloadItem {
    pub fn block_chain(&self) -> Vec<BlockSpec> {
        build_block_chain(&self.raw_block_ids, self.special_block_index)
    }

    /// Synthesize a canonical [`PrefixInput`] whose shared character prefix
    /// matches `self.raw_block_ids` block-for-block and whose estimated token
    /// count equals `self.prompt_tokens`.
    pub fn prefix_input(&self, config: &PrefixConfig) -> PrefixInput {
        let prompt = synthesize_prompt_text(&self.raw_block_ids, self.prompt_tokens);
        let body = match self.max_tokens {
            Some(max_tokens) => json!({ "prompt": prompt, "max_tokens": max_tokens }),
            None => json!({ "prompt": prompt }),
        };
        routing_text("completions", Some("bench"), Some(&body), config)
    }

    pub fn token_ids(&self) -> Vec<u64> {
        let chain = self.block_chain();
        let mut tokens = Vec::with_capacity(self.prompt_tokens);
        for block in &chain {
            tokens.extend_from_slice(&block.token_ids);
        }
        let remainder = self.prompt_tokens.saturating_sub(tokens.len());
        for idx in 0..remainder {
            tokens.push(200_000 + self.req_id.wrapping_mul(31) + idx as u64);
        }
        tokens.truncate(self.prompt_tokens);
        tokens
    }
}

/// Complete scenario definition ready to execute across multiple routing policies.
#[derive(Clone, Debug)]
pub struct ScenarioSpec {
    pub name: String,
    pub description: String,
    pub nodes: Vec<ClusterNodeSpec>,
    /// Standalone open-loop requests plus turn-0 requests of multi-turn sessions.
    pub initial_requests: Vec<WorkloadItem>,
    /// Follow-up turns (turn >= 1) keyed by `session_id`, dispatched after the
    /// prior turn finishes plus `think_time_us` (semi-open multi-turn model).
    pub session_followups: HashMap<u64, VecDeque<WorkloadItem>>,
    pub faults: Vec<FaultEvent>,
    pub ttft_slo_ms: f64,
    pub tpot_slo_ms: f64,
    pub client_timeout_ms: u64,
    pub warmup_fraction: f64,
}

impl ScenarioSpec {
    pub fn total_requests(&self) -> usize {
        self.initial_requests.len()
            + self
                .session_followups
                .values()
                .map(VecDeque::len)
                .sum::<usize>()
    }
}

/// Synthesize deterministic ASCII text of length `prompt_tokens * 4` so each
/// `BLOCK_SIZE` (16-token) block occupies 64 characters and shares exact
/// character prefixes whenever `raw_block_ids` share leading blocks.
pub fn synthesize_prompt_text(raw_block_ids: &[u64], prompt_tokens: usize) -> String {
    const CHARS_PER_BLOCK: usize = BLOCK_SIZE * 4;
    let total_chars = prompt_tokens.saturating_mul(4);
    let mut out = String::with_capacity(total_chars);
    for &block_id in raw_block_ids {
        if out.len() >= total_chars {
            break;
        }
        let segment = format!("{block_id:016x}");
        // Repeat the 16-char hex tag 4 times -> 64 deterministic ASCII chars.
        for _ in 0..(CHARS_PER_BLOCK / 16) {
            let remaining = total_chars.saturating_sub(out.len());
            if remaining == 0 {
                break;
            }
            out.push_str(&segment[..remaining.min(segment.len())]);
        }
    }
    while out.len() < total_chars {
        out.push('z');
    }
    out
}

#[derive(Deserialize)]
struct MooncakeRecord {
    timestamp: f64,
    input_length: usize,
    output_length: usize,
    #[serde(default)]
    hash_ids: Vec<u64>,
    #[serde(default)]
    session_id: Option<u64>,
    #[serde(default)]
    think_time_ms: Option<u64>,
    #[serde(default)]
    multimodal: bool,
}

/// Load a Mooncake-format JSONL trace file.
///
/// Supports standard Mooncake records (`timestamp`, `input_length`,
/// `output_length`, `hash_ids`) and expands Mooncake's coarse prefix chunk IDs
/// into `BLOCK_SIZE`-token KV blocks while preserving exact prefix sharing.
#[allow(clippy::cast_possible_truncation, clippy::cast_sign_loss)]
pub fn load_mooncake_jsonl(
    path: &Path,
    rate_scale: f64,
    node_count: usize,
    kv_blocks_per_node: usize,
    max_requests: Option<usize>,
) -> Result<ScenarioSpec> {
    ensure!(
        rate_scale.is_finite() && rate_scale > 0.0,
        "rate_scale must be positive"
    );
    let file =
        File::open(path).with_context(|| format!("failed to open trace {}", path.display()))?;
    let reader = BufReader::new(file);
    let mut records = Vec::new();
    for (line_no, line) in reader.lines().enumerate() {
        let line = line.with_context(|| format!("failed to read line {}", line_no + 1))?;
        let trimmed = line.trim();
        if trimmed.is_empty() || trimmed.starts_with('#') {
            continue;
        }
        let record: MooncakeRecord = serde_json::from_str(trimmed)
            .with_context(|| format!("invalid Mooncake JSONL on line {}", line_no + 1))?;
        records.push(record);
        if max_requests.is_some_and(|limit| records.len() >= limit) {
            break;
        }
    }
    ensure!(
        !records.is_empty(),
        "trace file {} contains no records",
        path.display()
    );

    let first_ts = records
        .iter()
        .map(|record| record.timestamp)
        .fold(f64::INFINITY, f64::min);
    let mut initial_requests = Vec::new();
    let mut session_followups: HashMap<u64, VecDeque<WorkloadItem>> = HashMap::new();
    let mut seen_sessions = HashMap::<u64, usize>::new();

    for (idx, record) in records.into_iter().enumerate() {
        let req_id = (idx as u64) + 1;
        let prompt_tokens = record.input_length.max(BLOCK_SIZE);
        let output_tokens = record.output_length.max(1);
        let target_blocks = prompt_tokens / BLOCK_SIZE;
        let raw_block_ids = expand_coarse_hashes(&record.hash_ids, target_blocks, req_id);
        let relative_ms = (record.timestamp - first_ts).max(0.0) / rate_scale;
        let arrival_us = (relative_ms * 1_000.0).round() as u64;
        let special_block_index =
            (record.multimodal && raw_block_ids.len() >= 2).then_some(raw_block_ids.len() / 3);
        let item = WorkloadItem {
            req_id,
            arrival_us,
            session_id: record.session_id,
            think_time_us: record.think_time_ms.unwrap_or(1_500).saturating_mul(1_000),
            prompt_tokens,
            output_tokens,
            max_tokens: None,
            raw_block_ids,
            special_block_index,
            multimodal: record.multimodal,
        };
        if let Some(session_id) = record.session_id {
            let turn = seen_sessions.entry(session_id).or_insert(0);
            if *turn == 0 {
                initial_requests.push(item);
            } else {
                session_followups
                    .entry(session_id)
                    .or_default()
                    .push_back(item);
            }
            *turn += 1;
        } else {
            initial_requests.push(item);
        }
    }
    initial_requests.sort_by_key(|item| (item.arrival_us, item.req_id));

    Ok(ScenarioSpec {
        name: format!(
            "trace:{}",
            path.file_name()
                .and_then(|name| name.to_str())
                .unwrap_or("mooncake")
        ),
        description: format!(
            "Mooncake JSONL replay from {} (rate_scale={rate_scale:.2})",
            path.display()
        ),
        nodes: ClusterNodeSpec::homogeneous(node_count.max(1), 16, kv_blocks_per_node.max(256)),
        initial_requests,
        session_followups,
        faults: Vec::new(),
        ttft_slo_ms: 2_000.0,
        tpot_slo_ms: 60.0,
        client_timeout_ms: 30_000,
        warmup_fraction: 0.15,
    })
}

/// Import anonymized real traffic profiles directly from an Estuary
/// `session_log` SQLite database (`requests` + `attempts`).
#[allow(
    clippy::cast_possible_truncation,
    clippy::cast_sign_loss,
    clippy::too_many_lines
)]
pub fn load_session_log(
    path: &Path,
    rate_scale: f64,
    node_count: usize,
    kv_blocks_per_node: usize,
    max_requests: Option<usize>,
) -> Result<ScenarioSpec> {
    ensure!(
        rate_scale.is_finite() && rate_scale > 0.0,
        "rate_scale must be positive"
    );
    let conn =
        rusqlite::Connection::open_with_flags(path, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)
            .with_context(|| format!("failed to open session_log database {}", path.display()))?;

    let mut stmt = conn.prepare(
        "SELECT r.started_at_ms, r.session_id, a.data
         FROM requests r
         LEFT JOIN attempts a
           ON a.request_id = r.id
          AND a.number = (SELECT MAX(a2.number) FROM attempts a2 WHERE a2.request_id = r.id)
         ORDER BY r.started_at_ms ASC, r.id ASC",
    )?;

    let mut rows = stmt.query([])?;
    let mut raw_rows = Vec::new();
    while let Some(row) = rows.next()? {
        let started_at_ms: i64 = row.get(0)?;
        let session_id: Option<String> = row.get(1)?;
        let attempt_json: Option<String> = row.get(2)?;
        raw_rows.push((started_at_ms, session_id, attempt_json));
        if max_requests.is_some_and(|limit| raw_rows.len() >= limit) {
            break;
        }
    }
    ensure!(
        !raw_rows.is_empty(),
        "session_log database {} contains no requests",
        path.display()
    );

    let first_ms = raw_rows[0].0;
    let mut initial_requests = Vec::new();
    let mut session_followups: HashMap<u64, VecDeque<WorkloadItem>> = HashMap::new();
    let mut session_history: HashMap<u64, Vec<u64>> = HashMap::new();
    let mut seen_sessions: std::collections::HashSet<u64> = std::collections::HashSet::new();
    let mut session_ids: HashMap<String, u64> = HashMap::new();
    let mut next_session_num = 1_u64;

    for (idx, (started_at_ms, session_key, attempt_json)) in raw_rows.into_iter().enumerate() {
        let req_id = (idx as u64) + 1;
        let (input_tokens, output_tokens, cached_tokens) =
            parse_attempt_usage(attempt_json.as_deref());

        let total_blocks = input_tokens / BLOCK_SIZE;
        let session_num = session_key.map(|key| {
            *session_ids.entry(key).or_insert_with(|| {
                let id = next_session_num;
                next_session_num += 1;
                id
            })
        });

        let raw_block_ids = build_session_block_chain(
            session_num,
            req_id,
            total_blocks,
            cached_tokens,
            &mut session_history,
        );

        let delta_ms = (started_at_ms.saturating_sub(first_ms) as f64) / rate_scale;
        let arrival_us = (delta_ms.max(0.0) * 1_000.0).round() as u64;
        let item = WorkloadItem {
            req_id,
            arrival_us,
            session_id: session_num,
            think_time_us: 1_500_000,
            prompt_tokens: input_tokens,
            output_tokens,
            max_tokens: None,
            raw_block_ids,
            special_block_index: None,
            multimodal: false,
        };
        if let Some(sid) = session_num {
            if seen_sessions.insert(sid) {
                initial_requests.push(item);
            } else {
                session_followups.entry(sid).or_default().push_back(item);
            }
        } else {
            initial_requests.push(item);
        }
    }

    Ok(ScenarioSpec {
        name: format!(
            "session_log:{}",
            path.file_name()
                .and_then(|name| name.to_str())
                .unwrap_or("db")
        ),
        description: format!(
            "Estuary session_log replay from {} (rate_scale={rate_scale:.2})",
            path.display()
        ),
        nodes: ClusterNodeSpec::homogeneous(node_count.max(1), 16, kv_blocks_per_node.max(256)),
        initial_requests,
        session_followups,
        faults: Vec::new(),
        ttft_slo_ms: 2_000.0,
        tpot_slo_ms: 60.0,
        client_timeout_ms: 30_000,
        warmup_fraction: 0.15,
    })
}

fn parse_attempt_usage(attempt_json: Option<&str>) -> (usize, usize, usize) {
    attempt_json
        .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
        .map_or((512, 128, 0), |value| {
            let usage = &value["usage"];
            let input = usage["input_tokens"]
                .as_u64()
                .and_then(|n| usize::try_from(n).ok())
                .unwrap_or(512)
                .max(BLOCK_SIZE);
            let output = usage["output_tokens"]
                .as_u64()
                .and_then(|n| usize::try_from(n).ok())
                .unwrap_or(128)
                .max(1);
            let cached = usage["cache_read_tokens"]
                .as_u64()
                .and_then(|n| usize::try_from(n).ok())
                .unwrap_or(0);
            (input, output, cached)
        })
}

fn build_session_block_chain(
    session_num: Option<u64>,
    req_id: u64,
    total_blocks: usize,
    cached_tokens: usize,
    session_history: &mut HashMap<u64, Vec<u64>>,
) -> Vec<u64> {
    if let Some(sid) = session_num {
        let history = session_history.entry(sid).or_default();
        let shared_blocks = if cached_tokens > 0 {
            (cached_tokens / BLOCK_SIZE)
                .min(history.len())
                .min(total_blocks)
        } else {
            history.len().min(total_blocks)
        };
        let mut blocks = history[..shared_blocks].to_vec();
        for offset in shared_blocks..total_blocks {
            blocks.push(
                sid.wrapping_mul(1_000_003)
                    .wrapping_add(req_id.wrapping_mul(97))
                    .wrapping_add(offset as u64),
            );
        }
        history.clone_from(&blocks);
        blocks
    } else {
        (0..total_blocks)
            .map(|offset| req_id.wrapping_mul(100_003).wrapping_add(offset as u64))
            .collect()
    }
}

fn expand_coarse_hashes(coarse: &[u64], target_blocks: usize, req_id: u64) -> Vec<u64> {
    if target_blocks == 0 {
        return Vec::new();
    }
    if coarse.is_empty() {
        return (0..target_blocks)
            .map(|offset| req_id.wrapping_mul(1_000_003).wrapping_add(offset as u64))
            .collect();
    }
    let blocks_per_chunk = target_blocks.div_ceil(coarse.len()).max(1);
    let mut out = Vec::with_capacity(target_blocks);
    for &chunk_hash in coarse {
        for sub in 0..blocks_per_chunk {
            if out.len() == target_blocks {
                return out;
            }
            out.push(
                chunk_hash
                    .wrapping_mul(0x517c_c1b7_2722_0a95)
                    .wrapping_add(sub as u64),
            );
        }
    }
    while out.len() < target_blocks {
        let offset = out.len() as u64;
        out.push(req_id.wrapping_mul(1_000_003).wrapping_add(offset));
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn synthesized_prompt_preserves_prefix_sharing_and_token_estimate() {
        let config = PrefixConfig::default();
        let a = WorkloadItem {
            req_id: 1,
            arrival_us: 0,
            session_id: None,
            think_time_us: 0,
            prompt_tokens: 128,
            output_tokens: 32,
            max_tokens: Some(64),
            raw_block_ids: vec![1, 2, 3, 4, 5, 6, 7, 8],
            special_block_index: None,
            multimodal: false,
        };
        let b = WorkloadItem {
            req_id: 2,
            raw_block_ids: vec![1, 2, 3, 4, 5, 6, 99, 100],
            ..a.clone()
        };
        let dir = estuary::prefix::PrefixDirectory::new(&config);
        let input_a = a.prefix_input(&config);
        let input_b = b.prefix_input(&config);
        assert_eq!(input_a.input_tokens(), 128);
        assert_eq!(input_b.input_tokens(), 128);
        dir.record("node-0", &input_a);
        let matched = dir.best_match(&input_b);
        let ratio = matched.matched_chars as f64 / matched.input_chars as f64;
        assert!(
            ratio > 0.70 && ratio < 0.85,
            "unexpected overlap ratio {ratio}"
        );
    }

    #[test]
    fn mooncake_jsonl_loader_expands_shared_chunks() {
        let path = std::env::temp_dir().join("estuary_bench_mooncake_test.jsonl");
        std::fs::write(
            &path,
            concat!(
                r#"{"timestamp":1000,"input_length":1024,"output_length":64,"hash_ids":[10,20]}"#,
                "\n",
                r#"{"timestamp":1500,"input_length":1024,"output_length":32,"hash_ids":[10,30]}"#,
                "\n"
            ),
        )
        .unwrap();
        let spec = load_mooncake_jsonl(&path, 1.0, 4, 1024, None).unwrap();
        let _ = std::fs::remove_file(&path);
        assert_eq!(spec.initial_requests.len(), 2);
        assert_eq!(spec.initial_requests[0].arrival_us, 0);
        assert_eq!(spec.initial_requests[1].arrival_us, 500_000);
        let shared = spec.initial_requests[0]
            .raw_block_ids
            .iter()
            .zip(&spec.initial_requests[1].raw_block_ids)
            .take_while(|(l, r)| l == r)
            .count();
        assert_eq!(shared, 32);
    }

    #[test]
    fn session_log_loader_reconstructs_multiturn_sessions() {
        let path = std::env::temp_dir().join(format!(
            "estuary_bench_session_log_test_{}.sqlite3",
            std::process::id()
        ));
        let _ = std::fs::remove_file(&path);
        {
            let conn = rusqlite::Connection::open(&path).unwrap();
            conn.execute_batch(
                "CREATE TABLE requests (
                    id TEXT PRIMARY KEY,
                    session_id TEXT,
                    started_at_ms INTEGER NOT NULL
                 );
                 CREATE TABLE attempts (
                    request_id TEXT NOT NULL,
                    number INTEGER NOT NULL,
                    data TEXT NOT NULL
                 );",
            )
            .unwrap();
            conn.execute(
                "INSERT INTO requests (id, session_id, started_at_ms) VALUES ('r1', 'sess-a', 1000)",
                [],
            )
            .unwrap();
            conn.execute(
                "INSERT INTO attempts (request_id, number, data) VALUES ('r1', 1, '{\"usage\":{\"input_tokens\":512,\"output_tokens\":64,\"cache_read_tokens\":0}}')",
                [],
            )
            .unwrap();
            conn.execute(
                "INSERT INTO requests (id, session_id, started_at_ms) VALUES ('r2', 'sess-a', 3000)",
                [],
            )
            .unwrap();
            conn.execute(
                "INSERT INTO attempts (request_id, number, data) VALUES ('r2', 1, '{\"usage\":{\"input_tokens\":1024,\"output_tokens\":128,\"cache_read_tokens\":512}}')",
                [],
            )
            .unwrap();
        }
        let spec = load_session_log(&path, 1.0, 4, 1024, None).unwrap();
        let _ = std::fs::remove_file(&path);
        assert_eq!(spec.initial_requests.len(), 1);
        assert_eq!(spec.total_requests(), 2);
        let first = &spec.initial_requests[0];
        let followup = &spec.session_followups[&first.session_id.unwrap()][0];
        assert_eq!(first.raw_block_ids.len(), 32);
        assert_eq!(followup.raw_block_ids.len(), 64);
        assert_eq!(&followup.raw_block_ids[..32], &first.raw_block_ids[..32]);
    }
}
