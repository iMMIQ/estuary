import type { Observability, ScopeMetrics } from "../src/types";

// Deterministic example data for browser tests; never used by the application.
export function observabilityFixture(
  nodeIds: string[],
  modelIds: string[],
  scope = "fleet",
  id = "",
  window = 300,
): Observability {
  const now = Date.now();
  const stepSeconds = window <= 60 ? 1 : window <= 900 ? 5 : 15;
  const pointCount = Math.max(2, Math.floor(window / stepSeconds));
  const rate = (value: number) => ({ raw: value, smoothed: value * 0.9, mean_60s: value * 0.8 });
  const counts = {
    started: 100,
    success: 90,
    failed: 3,
    failed_client: 1,
    failed_overloaded: 1,
    failed_upstream: 1,
    cancelled: 5,
    unknown: 2,
    retries: 4,
    retried_requests: 3,
    generation_requests: 100,
    input_tokens: 10000,
    output_tokens: 3000,
    cached_tokens: 5000,
    cache_input_tokens: 10000,
    input_samples: 98,
    output_samples: 98,
    cache_samples: 98,
    tpot_reported: 50,
    tpot_estimated: 40,
    route_exact: 50,
    route_approximate: 40,
    route_none: 10,
  };
  const distribution = { samples: 90, p50: 0.1, p95: 0.3, p99: 0.48, mean: 0.13, overflow: 0 };
  const create = (kind: ScopeMetrics["kind"], name: string): ScopeMetrics => ({
    peaks: { output: 450, active: 8, queued: 4, waiting: 2, kv_usage: 0.7 },
    kind,
    id: name,
    instance: kind === "node" ? 1 : null,
    retired: false,
    total: { ...counts },
    window: { ...counts },
    observed_seconds: window,
    rates: { incoming: rate(10), completed: rate(9), input: rate(1000), output: rate(300) },
    window_rates: { incoming: 9.8, completed: 9.0, input: 980, output: 285 },
    latency: {
      ttft: { ...distribution },
      upstream_ttft: { ...distribution, p50: 0.08, p95: 0.24, p99: 0.39 },
      duration: { ...distribution, p50: 1.4, p95: 3.0, p99: 4.6 },
      ingress: { ...distribution, p50: 0.004, p95: 0.012, p99: 0.025 },
      queue: { ...distribution, p50: 0.01, p95: 0.028, p99: 0.06 },
      tokenization: { ...distribution, p50: 0.005, p95: 0.014, p99: 0.03 },
      tpot: { ...distribution, p50: 0.02, p95: 0.04, p99: 0.062 },
      generation_rate: { ...distribution, p50: 50, p95: 70, p99: 85 },
    },
    success_ratio: 0.9,
    failure_ratio: 0.03,
    cancellation_ratio: 0.05,
    unknown_ratio: 0.02,
    usage_coverage: 0.98,
    cache_hit_ratio: 0.5,
    pressure: {
      active: nodeIds.length ? 5 : 0,
      upstream_active: nodeIds.length ? 5 : 0,
      capacity: nodeIds.length * 16,
      queued: 2,
      admission_waiters: 0,
      buffer_waiters: 0,
      buffer_bytes: 1024,
      buffer_limit: 1048576,
      pending_prefill_tokens: nodeIds.length ? 640 : 0,
      pending_decode_tokens: nodeIds.length ? 320 : 0,
      running: nodeIds.length ? 5 : null,
      waiting: nodeIds.length ? 2 : null,
      kv_usage: nodeIds.length ? 0.68 : null,
      kv_usage_avg: nodeIds.length ? 0.54 : null,
      fresh_nodes: nodeIds.length,
      provider_nodes: nodeIds.length,
      vllm_nodes: nodeIds.length,
      orinfer_nodes: 0,
      telemetry_age_ms: 500,
    },
    engine: {
      input: rate(1200),
      output: rate(400),
      requests: rate(12),
      cache_hit_ratio: 0.75,
      cache_hits_60s: 75,
      cache_queries_60s: 100,
      preemptions_per_minute: 0.4,
      reporting_nodes: nodeIds.length,
      expected_nodes: kind === "model" ? 0 : nodeIds.length,
      input_nodes: nodeIds.length,
      output_nodes: nodeIds.length,
      request_nodes: nodeIds.length,
      resets: 0,
    },
  });
  const fleet = create("fleet", "");
  const nodes = nodeIds.map((nodeId) => create("node", nodeId));
  const models = modelIds.map((modelId) => create("model", modelId));
  const selected =
    scope === "node"
      ? (nodes.find((node) => node.id === id) ?? null)
      : scope === "model"
        ? (models.find((model) => model.id === id) ?? null)
        : fleet;
  return {
    instance_id: "test-process",
    generated_at_unix_ms: now,
    retention_seconds: window,
    step_seconds: stepSeconds,
    window_seconds: window,
    scope_limit_per_kind: 32,
    limited_events: 0,
    fleet,
    nodes,
    models,
    selected,
    history: Array.from({ length: pointCount }, (_, index) => {
      const wave = Math.sin(index / 5);
      const ttftP50 = 0.1 + wave * 0.015;
      const ttftP95 = 0.3 + wave * 0.04;
      const ttftP99 = 0.46 + wave * 0.06;
      const tpotP50 = 0.02 + Math.cos(index / 6) * 0.003;
      const tpotP95 = 0.038 + Math.cos(index / 6) * 0.006;
      const spike = index % 17 === 0;
      return {
        peaks: {
          output: 300 + wave * 70,
          active: 5 + Math.round(Math.abs(wave) * 3),
          queued: spike ? 3 : 1,
          waiting: spike ? 2 : 1,
          kv_usage: 0.62 + wave * 0.08,
        },
        at_unix_ms: now - (pointCount - 1 - index) * stepSeconds * 1000,
        rates: {
          incoming: rate(10 + wave * 1.4),
          completed: rate(9 + wave * 1.1),
          input: rate(1000 + wave * 150),
          output: rate(300 + wave * 60),
        },
        latency: {
          ttft_p50: ttftP50,
          ttft_p95: ttftP95,
          ttft_p99: ttftP99,
          upstream_ttft_p95: ttftP95 * 0.8,
          queue_p95: 0.025 + Math.abs(wave) * 0.01,
          tpot_p50: tpotP50,
          tpot_p95: tpotP95,
        },
        events: {
          success: 8,
          failed: spike ? 2 : 0,
          failed_client: spike ? 1 : 0,
          failed_overloaded: 0,
          failed_upstream: spike ? 1 : 0,
          cancelled: index % 11 === 0 ? 1 : 0,
          unknown: 0,
          retries: spike ? 1 : 0,
          route_exact: 5,
          route_approximate: 3,
          route_none: 1,
        },
        cache_hit_ratio: 0.52 + wave * 0.07,
        ttft_p95: ttftP95,
        queue_p95: 0.025,
        pressure: {
          ...fleet.pressure,
          kv_usage: 0.62 + wave * 0.08,
          kv_usage_avg: 0.52 + wave * 0.05,
          pending_prefill_tokens: Math.round(640 + wave * 180),
          pending_decode_tokens: Math.round(320 + Math.cos(index / 4) * 90),
        },
        engine: {
          ...fleet.engine,
          cache_hit_ratio: 0.74 + wave * 0.05,
          preemptions_per_minute: spike ? 2 : 0,
        },
      };
    }),
  };
}
