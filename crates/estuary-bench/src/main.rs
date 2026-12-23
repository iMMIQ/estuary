use std::path::PathBuf;

use anyhow::Result;
use clap::{Parser, ValueEnum};
use estuary_bench::{
    metrics::{RunReport, format_markdown},
    policies::PolicyKind,
    runner::{SimulationOptions, run_simulation},
    scenarios::{ScenarioKind, build_scenario},
    trace::{load_mooncake_jsonl, load_session_log},
};

#[derive(Clone, Copy, Debug, Eq, PartialEq, ValueEnum)]
enum OutputFormat {
    Markdown,
    Json,
}

#[derive(Debug, Parser)]
#[command(
    name = "estuary-bench",
    about = "Discrete-event LLM load-balancing benchmark and ablation simulator for Estuary"
)]
struct Cli {
    /// Built-in scenarios to run (omit to run all 8 scenarios unless --trace or --session-log is set).
    #[arg(long = "scenario", value_delimiter = ',')]
    scenarios: Vec<ScenarioKind>,

    /// Routing policies to evaluate (omit for default 6-policy suite, or pass --ablation).
    #[arg(long = "policy", value_delimiter = ',')]
    policies: Vec<PolicyKind>,

    /// Run Estuary ablation suite (full, approx, no-prefix, no-tokens, no-decay).
    #[arg(long)]
    ablation: bool,

    /// Replay a Mooncake-format JSONL trace file.
    #[arg(long, conflicts_with = "session_log")]
    trace: Option<PathBuf>,

    /// Replay anonymized traffic from an Estuary `session_log` SQLite database.
    #[arg(long, conflicts_with = "trace")]
    session_log: Option<PathBuf>,

    /// Node count used when replaying --trace or --session-log.
    #[arg(long, default_value_t = 8)]
    nodes: usize,

    /// Per-node KV block capacity (16 tokens/block) for --trace or --session-log.
    #[arg(long, default_value_t = 2_048)]
    kv_blocks: usize,

    /// Cap number of imported requests for --trace or --session-log.
    #[arg(long)]
    max_requests: Option<usize>,

    /// Comma-separated arrival rate multipliers for QPS sweeps (e.g. 0.5,1.0,1.5).
    #[arg(long, value_delimiter = ',', default_values_t = [1.0])]
    sweep: Vec<f64>,

    /// Scale request count in built-in scenarios (e.g. 0.5 for quick run, 2.0 for long run).
    #[arg(long, default_value_t = 1.0)]
    scale: f64,

    /// Deterministic PRNG seed.
    #[arg(long, default_value_t = 42)]
    seed: u64,

    /// Upstream retry attempts per request (1-3).
    #[arg(long, default_value_t = 1)]
    retry_attempts: usize,

    /// Override TTFT SLO threshold in milliseconds.
    #[arg(long)]
    ttft_slo_ms: Option<f64>,

    /// Override TPOT SLO threshold in milliseconds.
    #[arg(long)]
    tpot_slo_ms: Option<f64>,

    /// Override client TTFT abandonment timeout in milliseconds.
    #[arg(long)]
    client_timeout_ms: Option<u64>,

    /// Output format (markdown or json).
    #[arg(long, value_enum, default_value_t = OutputFormat::Markdown)]
    format: OutputFormat,
}

fn main() -> Result<()> {
    let cli = Cli::parse();
    let policies: Vec<PolicyKind> = if !cli.policies.is_empty() {
        cli.policies
    } else if cli.ablation {
        PolicyKind::ABLATION_SUITE.to_vec()
    } else {
        PolicyKind::DEFAULT_SUITE.to_vec()
    };

    let sweep_rates = if cli.sweep.is_empty() {
        vec![1.0]
    } else {
        cli.sweep
    };

    let mut reports: Vec<RunReport> = Vec::new();
    for &rate_scale in &sweep_rates {
        let specs = if let Some(path) = &cli.trace {
            vec![load_mooncake_jsonl(
                path,
                rate_scale,
                cli.nodes,
                cli.kv_blocks,
                cli.max_requests,
            )?]
        } else if let Some(path) = &cli.session_log {
            vec![load_session_log(
                path,
                rate_scale,
                cli.nodes,
                cli.kv_blocks,
                cli.max_requests,
            )?]
        } else {
            let kinds = if cli.scenarios.is_empty() {
                ScenarioKind::ALL.to_vec()
            } else {
                cli.scenarios.clone()
            };
            kinds
                .into_iter()
                .map(|kind| build_scenario(kind, cli.seed, rate_scale, cli.scale))
                .collect()
        };

        let opts = SimulationOptions {
            seed: cli.seed,
            retry_max_attempts: cli.retry_attempts.clamp(1, 3),
            ttft_slo_override_ms: cli.ttft_slo_ms,
            tpot_slo_override_ms: cli.tpot_slo_ms,
            client_timeout_override_ms: cli.client_timeout_ms,
            rate_scale,
        };

        for spec in &specs {
            for &policy in &policies {
                reports.push(run_simulation(spec, policy, opts)?);
            }
        }
    }

    match cli.format {
        OutputFormat::Markdown => print!("{}", format_markdown(&reports)),
        OutputFormat::Json => println!("{}", serde_json::to_string_pretty(&reports)?),
    }
    Ok(())
}
