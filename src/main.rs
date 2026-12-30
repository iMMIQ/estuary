use std::{ffi::OsString, path::PathBuf};

use anyhow::Result;
use clap::{ArgMatches, CommandFactory, FromArgMatches, Parser, parser::ValueSource};
use estuary::{Gateway, Settings};
use tracing::warn;
use tracing_subscriber::EnvFilter;

const LEGACY_ADAPTIVE_ENV: &str = "ESTUARY_ADAPTIVE_PHYSICS";

#[derive(Debug, Parser)]
#[command(version = estuary::VERSION, about)]
struct Cli {
    #[arg(long, env = "ESTUARY_DATABASE", default_value = "estuary.db")]
    database: PathBuf,
    #[command(flatten)]
    settings: Settings,
}

#[tokio::main]
async fn main() -> Result<()> {
    let (cli, used_legacy_adaptive_env) = parse_cli()?;
    init_tracing(cli.settings.server.log_json);
    if used_legacy_adaptive_env {
        warn!("ESTUARY_ADAPTIVE_PHYSICS is deprecated; set ESTUARY_ADAPTIVE_SCORING instead");
    }
    cli.settings.validate()?;
    Gateway::build_with_database(cli.settings, &cli.database)?
        .run()
        .await
}

fn parse_cli() -> Result<(Cli, bool)> {
    let matches = Cli::command().get_matches();
    let cli = Cli::from_arg_matches(&matches)?;
    apply_legacy_adaptive_env(cli, &matches, std::env::var_os(LEGACY_ADAPTIVE_ENV))
}

fn apply_legacy_adaptive_env(
    mut cli: Cli,
    matches: &ArgMatches,
    legacy_env: Option<OsString>,
) -> Result<(Cli, bool)> {
    if matches.value_source("adaptive_scoring") != Some(ValueSource::DefaultValue) {
        return Ok((cli, false));
    }
    let Some(raw) = legacy_env else {
        return Ok((cli, false));
    };
    let value = raw
        .to_str()
        .ok_or_else(|| anyhow::anyhow!("{LEGACY_ADAPTIVE_ENV} must be valid UTF-8"))?;
    if value.is_empty() {
        return Ok((cli, false));
    }
    cli.settings.routing.adaptive_scoring = match value {
        "true" => true,
        "false" => false,
        other => anyhow::bail!(
            "invalid {LEGACY_ADAPTIVE_ENV} value {other:?}; expected \"true\" or \"false\""
        ),
    };
    Ok((cli, true))
}

fn init_tracing(json: bool) {
    let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info"));
    if json {
        tracing_subscriber::fmt()
            .with_env_filter(filter)
            .json()
            .init();
    } else {
        tracing_subscriber::fmt()
            .with_env_filter(filter)
            .compact()
            .init();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cli_defaults_match_settings_default() {
        let cli = Cli::try_parse_from(["estuary"]).unwrap();
        let expected = Settings::default();
        assert_eq!(
            serde_json::to_value(&cli.settings).unwrap(),
            serde_json::to_value(&expected).unwrap()
        );
    }

    #[test]
    fn cli_overrides_global_runtime_policies() {
        let cli = Cli::try_parse_from([
            "estuary",
            "--log-json",
            "--session-log-database",
            "session-test.sqlite",
            "--session-log-capture-content",
            "false",
            "--session-log-queue-capacity",
            "128",
            "--queue-max-requests",
            "42",
            "--request-stats-stale-ms",
            "30000",
            "--prefill-weight",
            "0.75",
            "--decode-weight",
            "0.5",
            "--prefill-token-scale",
            "8192",
            "--decode-token-scale",
            "2048",
            "--prefix-approximate-half-life-ms",
            "120000",
            "--retry-max-attempts",
            "2",
            "--retry-statuses",
            "429,503",
            "--prefix-enabled",
            "false",
            "--health-interval-ms",
            "2500",
            "--max-buffered-response-bytes",
            "134217728",
        ])
        .unwrap();
        let settings = cli.settings;
        assert!(settings.server.log_json);
        assert_eq!(
            settings.session_log.database,
            Some(PathBuf::from("session-test.sqlite"))
        );
        assert!(!settings.session_log.capture_content);
        assert_eq!(settings.session_log.queue_capacity, 128);
        assert_eq!(settings.routing.queue_max_requests, 42);
        assert_eq!(settings.routing.request_stats_stale_ms, 30_000);
        assert!((settings.routing.prefill_weight - 0.75).abs() < f64::EPSILON);
        assert!((settings.routing.decode_weight - 0.5).abs() < f64::EPSILON);
        assert_eq!(settings.routing.prefill_token_scale, 8_192);
        assert_eq!(settings.routing.decode_token_scale, 2_048);
        assert_eq!(settings.routing.prefix.approximate_half_life_ms, 120_000);
        assert_eq!(settings.retry.max_attempts, 2);
        assert_eq!(settings.retry.statuses, vec![429, 503]);
        assert!(!settings.routing.prefix.enabled);
        assert_eq!(settings.health.interval_ms, 2500);
        assert_eq!(settings.server.max_buffered_response_bytes, 134_217_728);
    }

    #[test]
    fn legacy_adaptive_env_applies_only_when_unset_and_validates_value() {
        let matches = Cli::command().try_get_matches_from(["estuary"]).unwrap();
        let cli = Cli::from_arg_matches(&matches).unwrap();
        let (parsed, used_legacy) =
            apply_legacy_adaptive_env(cli, &matches, Some(OsString::from("false"))).unwrap();
        assert!(used_legacy);
        assert!(!parsed.settings.routing.adaptive_scoring);

        let cli = Cli::from_arg_matches(&matches).unwrap();
        let (parsed, used_legacy) =
            apply_legacy_adaptive_env(cli, &matches, Some(OsString::from(""))).unwrap();
        assert!(!used_legacy);
        assert!(parsed.settings.routing.adaptive_scoring);

        let cli = Cli::from_arg_matches(&matches).unwrap();
        assert!(apply_legacy_adaptive_env(cli, &matches, Some(OsString::from("maybe"))).is_err());

        let explicit = Cli::command()
            .try_get_matches_from(["estuary", "--adaptive-scoring", "true"])
            .unwrap();
        let cli = Cli::from_arg_matches(&explicit).unwrap();
        let (parsed, used_legacy) =
            apply_legacy_adaptive_env(cli, &explicit, Some(OsString::from("false"))).unwrap();
        assert!(!used_legacy);
        assert!(parsed.settings.routing.adaptive_scoring);
    }
}
