import { Alert, Badge, Button, SegmentedControl, Select, Table, Tabs } from "@mantine/core";
import { RefreshCw } from "lucide-react";
import { useState } from "react";
import { ComboBarLineChart, StackedBreakdownBar, TimeSeriesChart } from "./charts/ChartPrimitives";
import { SyncedChartGroup } from "./charts/SyncedChartContext";
import { useTranslation } from "./i18n";
import { finiteMetric, metricDuration, metricNumber, metricPercent } from "./metric-series";
import type { Observability, ScopeMetrics } from "./types";
import { HelpTip } from "./ui";

function SummaryCard({
  label,
  value,
  sub,
  help,
  tone,
}: {
  label: string;
  value: string;
  sub?: string;
  help?: string;
  tone?: "warning" | "negative";
}) {
  const unit = value.match(/^(.*) (tok\/s|req\/s|ms|s)$/);
  return (
    <div className="metric-summary">
      <div className="metric-label">
        <span title={label}>{label}</span>
        {help && (
          <HelpTip subject={label}>
            <p>{help}</p>
          </HelpTip>
        )}
      </div>
      <strong className={tone ? `tone-${tone}` : undefined}>
        {unit ? (
          <>
            {unit[1]} <span className="metric-unit">{unit[2]}</span>
          </>
        ) : (
          value
        )}
      </strong>
      {sub && (
        <span className="metric-sub" title={sub}>
          {sub}
        </span>
      )}
    </div>
  );
}

function engineHeadingKey(scope: ScopeMetrics | null) {
  const vllm = scope?.pressure.vllm_nodes ?? 0;
  const orinfer = scope?.pressure.orinfer_nodes ?? 0;
  if (vllm > 0 && orinfer === 0) return "metrics.engineVllm" as const;
  if (orinfer > 0 && vllm === 0) return "metrics.engineOrinfer" as const;
  return "metrics.engineMixed" as const;
}

function preemptionLabelKey(scope: ScopeMetrics | null) {
  const vllm = scope?.pressure.vllm_nodes ?? 0;
  const orinfer = scope?.pressure.orinfer_nodes ?? 0;
  if (orinfer > 0 && vllm === 0) return "metrics.deferrals" as const;
  if (vllm > 0 && orinfer > 0) return "metrics.preemptionsMixed" as const;
  return "metrics.preemptions" as const;
}

export function ObservabilityPanel({
  data,
  stale,
  loading = false,
  window,
  onWindow,
  model,
  onModel,
  nodeId,
  nodeInstance,
  onSelectNode,
  standalone = false,
  refreshing = false,
  onRefresh,
}: {
  data: Observability | null;
  stale: boolean;
  loading?: boolean;
  window: number;
  onWindow: (value: number) => void;
  model: string;
  onModel: (value: string) => void;
  nodeId?: string;
  nodeInstance?: number;
  onSelectNode?: (nodeId: string) => void;
  standalone?: boolean;
  refreshing?: boolean;
  onRefresh?: () => void;
}) {
  const { t, locale } = useTranslation();
  const [breakdownQuantile, setBreakdownQuantile] = useState<"p95" | "p50">("p95");
  const [tokenSource, setTokenSource] = useState<"gateway" | "engine">("gateway");
  const [compareTab, setCompareTab] = useState<"models" | "nodes">("models");

  const matches =
    data?.selected &&
    (nodeId
      ? data.selected.kind === "node" &&
        data.selected.id === nodeId &&
        (nodeInstance === undefined || data.selected.instance === nodeInstance)
      : model
        ? data.selected.kind === "model" && data.selected.id === model
        : data.selected.kind === "fleet");
  const scope = matches ? data.selected : null;
  const points = data && matches ? data.history : [];
  const windowSeconds = data?.window_seconds ?? window;
  const stepSeconds = data?.step_seconds ?? 5;
  const endUnixMs = data?.generated_at_unix_ms ?? Date.now();
  const scopeKey = JSON.stringify([
    data?.instance_id,
    scope?.kind,
    scope?.id,
    scope?.instance,
    windowSeconds,
  ]);

  const num = (value: number | null | undefined) => metricNumber(value, locale);
  const pct = (value: number | null | undefined) => metricPercent(value, locale);
  const dur = (value: number | null | undefined) => metricDuration(value, locale);

  const hasEngine = (scope?.engine.expected_nodes ?? 0) > 0;
  const effectiveTokenSource = hasEngine ? tokenSource : "gateway";

  const outputRate = scope?.window_rates.output ?? scope?.rates.output.smoothed ?? null;
  const inputRate = scope?.window_rates.input ?? scope?.rates.input.smoothed ?? null;
  const completedRate = scope?.window_rates.completed ?? scope?.rates.completed.smoothed ?? null;
  const incomingRate = scope?.window_rates.incoming ?? scope?.rates.incoming.smoothed ?? null;

  const failureRatio = scope?.failure_ratio ?? 0;
  const failureTone =
    failureRatio >= 0.05 ? "negative" : failureRatio >= 0.01 ? "warning" : undefined;

  const totalCompleted =
    (scope?.window.success ?? 0) +
    (scope?.window.failed ?? 0) +
    (scope?.window.cancelled ?? 0) +
    (scope?.window.unknown ?? 0);
  const retriedRatio =
    totalCompleted > 0 && scope ? scope.window.retried_requests / totalCompleted : null;

  const stageValue = (key: "ingress" | "queue" | "tokenization" | "upstream_ttft") => {
    const dist = scope?.latency[key];
    return breakdownQuantile === "p95" ? (dist?.p95 ?? null) : (dist?.p50 ?? null);
  };

  const ingressStage = stageValue("ingress");
  const queueStage = stageValue("queue");
  const tokenizeStage = stageValue("tokenization");
  const upstreamStage = stageValue("upstream_ttft");

  const breakdownSegments = [
    {
      key: "ingress",
      label: t("metrics.latency.ingress"),
      value: finiteMetric(ingressStage) ? ingressStage * 1000 : 0,
      display: dur(ingressStage),
      color: "slate" as const,
    },
    {
      key: "queue",
      label: t("metrics.latency.queue"),
      value: finiteMetric(queueStage) ? queueStage * 1000 : 0,
      display: dur(queueStage),
      color: "amber" as const,
    },
    {
      key: "tokenization",
      label: t("metrics.latency.tokenization"),
      value: finiteMetric(tokenizeStage) ? tokenizeStage * 1000 : 0,
      display: dur(tokenizeStage),
      color: "green" as const,
    },
    {
      key: "upstream_ttft",
      label: t("metrics.latency.upstream_ttft"),
      value: finiteMetric(upstreamStage) ? upstreamStage * 1000 : 0,
      display: dur(upstreamStage),
      color: "blue" as const,
    },
  ];

  const outcomeSegments = [
    {
      key: "success",
      label: t("metrics.success"),
      value: scope?.window.success ?? 0,
      display: num(scope?.window.success ?? 0),
      color: "green" as const,
    },
    {
      key: "failed",
      label: t("metrics.failed"),
      value: scope?.window.failed ?? 0,
      display: num(scope?.window.failed ?? 0),
      color: "red" as const,
    },
    {
      key: "cancelled",
      label: t("metrics.cancelled"),
      value: scope?.window.cancelled ?? 0,
      display: num(scope?.window.cancelled ?? 0),
      color: "slate" as const,
    },
    {
      key: "unknown",
      label: t("metrics.unknown"),
      value: scope?.window.unknown ?? 0,
      display: num(scope?.window.unknown ?? 0),
      color: "amber" as const,
    },
  ];

  const failureSegments = [
    {
      key: "client",
      label: t("metrics.failedClient"),
      value: scope?.window.failed_client ?? 0,
      display: num(scope?.window.failed_client ?? 0),
      color: "slate" as const,
    },
    {
      key: "overloaded",
      label: t("metrics.failedOverloaded"),
      value: scope?.window.failed_overloaded ?? 0,
      display: num(scope?.window.failed_overloaded ?? 0),
      color: "amber" as const,
    },
    {
      key: "upstream",
      label: t("metrics.failedUpstream"),
      value: scope?.window.failed_upstream ?? 0,
      display: num(scope?.window.failed_upstream ?? 0),
      color: "red" as const,
    },
  ];

  const routingSegments = [
    {
      key: "exact",
      label: t("metrics.routeExact"),
      value: scope?.window.route_exact ?? 0,
      display: num(scope?.window.route_exact ?? 0),
      color: "green" as const,
    },
    {
      key: "approx",
      label: t("metrics.routeApprox"),
      value: scope?.window.route_approximate ?? 0,
      display: num(scope?.window.route_approximate ?? 0),
      color: "amber" as const,
    },
    {
      key: "none",
      label: t("metrics.routeNone"),
      value: scope?.window.route_none ?? 0,
      display: num(scope?.window.route_none ?? 0),
      color: "slate" as const,
    },
  ];

  const controls = (
    <div className="observability-controls">
      {!nodeId && (
        <Select
          size="xs"
          aria-label={t("metrics.model")}
          data={[
            { value: "", label: t("metrics.allModels") },
            ...(data?.models ?? []).map((item) => ({ value: item.id, label: item.id })),
          ]}
          value={model}
          onChange={(value) => onModel(value ?? "")}
          allowDeselect={false}
          searchable={(data?.models.length ?? 0) > 6}
        />
      )}
      <SegmentedControl
        size="xs"
        radius="sm"
        aria-label={t("metrics.window")}
        value={String(window)}
        onChange={(value) => onWindow(Number(value))}
        data={[
          { value: "60", label: t("metrics.window1Short") },
          { value: "300", label: t("metrics.window5Short") },
          { value: "900", label: t("metrics.window15Short") },
          { value: "3600", label: t("metrics.window60Short") },
        ]}
      />
      <HelpTip subject={t("metrics.definitions")}>
        <p>{t("metrics.scopeHint")}</p>
        <p>{t("metrics.semantics")}</p>
      </HelpTip>
      {standalone && onRefresh && (
        <Button
          variant="default"
          size="compact-xs"
          leftSection={<RefreshCw className={refreshing ? "spin" : ""} size={12} />}
          disabled={refreshing}
          onClick={onRefresh}
        >
          {t("common.refresh")}
        </Button>
      )}
    </div>
  );

  const headingText = `${t("metrics.title")}${nodeId ? ` · ${nodeId}` : model ? ` · ${model}` : ""}`;

  const body = (
    <div
      className={`observability-body${standalone ? " standalone" : ""}${loading ? " refreshing" : ""}`}
    >
      {(stale || (data?.limited_events ?? 0) > 0 || scope?.retired) && (
        <div className="observability-alerts">
          {stale && (
            <Alert color="yellow" role="status">
              {t("metrics.stale")}
            </Alert>
          )}
          {(data?.limited_events ?? 0) > 0 && (
            <Alert color="yellow">
              {t("metrics.limited", { count: data?.scope_limit_per_kind })}
            </Alert>
          )}
          {scope?.retired && <Alert color="yellow">{t("metrics.retired")}</Alert>}
        </div>
      )}

      <div className="observability-summary">
        <SummaryCard
          label={t("metrics.output")}
          value={`${num(outputRate)} tok/s`}
          sub={`${t("metrics.input")} ${num(inputRate)} tok/s`}
          help={t("metrics.usageHint")}
        />
        <SummaryCard
          label={t("metrics.completed")}
          value={`${num(completedRate)} req/s`}
          sub={`${t("metrics.incoming")} ${num(incomingRate)} req/s · ${num(totalCompleted)}`}
        />
        <SummaryCard
          label={t("metrics.ttft95")}
          value={dur(scope?.latency.ttft.p95)}
          sub={`P50 ${dur(scope?.latency.ttft.p50)} · P99 ${dur(scope?.latency.ttft.p99)}`}
          help={t("metrics.ttftHint")}
        />
        <SummaryCard
          label={t("metrics.singleSpeed")}
          value={`${num(scope?.latency.generation_rate.p50)} tok/s`}
          sub={`TPOT P50 ${dur(scope?.latency.tpot.p50)} · P95 ${dur(scope?.latency.tpot.p95)}`}
          help={t("metrics.speedHint")}
        />
        <SummaryCard
          label={t("metrics.failure")}
          value={pct(scope?.failure_ratio)}
          sub={`${t("metrics.failedCount", { count: scope?.window.failed ?? 0 })} · ${t("metrics.retries")} ${num(scope?.window.retries ?? 0)}`}
          tone={failureTone}
        />
        <SummaryCard
          label={t("metrics.active")}
          value={
            scope?.pressure.capacity
              ? `${num(scope.pressure.active)} / ${num(scope.pressure.capacity)}`
              : num(scope?.pressure.active)
          }
          sub={
            hasEngine
              ? `KV ${pct(scope?.pressure.kv_usage)} · ${t("metrics.queued")} ${num(scope?.pressure.queued)}`
              : `${t("metrics.queued")} ${num(scope?.pressure.queued)}`
          }
        />
      </div>

      <div className="metrics-meta-bar">
        <div className="metrics-meta-chips">
          <span>{t("metrics.covered", { seconds: num(scope?.observed_seconds) })}</span>
          <span>
            {t("metrics.usageCoverage")} {pct(scope?.usage_coverage)}
          </span>
          {hasEngine && (
            <span>
              {t("metrics.telemetryCoverage")} {scope?.pressure.fresh_nodes ?? 0}/
              {scope?.pressure.provider_nodes ?? 0}
            </span>
          )}
          {scope && scope.latency.ttft.samples < 20 && (
            <Badge color="yellow" variant="light" size="xs" title={t("metrics.lowSamples")}>
              {t("metrics.sampleWarning")} ({scope.latency.ttft.samples})
            </Badge>
          )}
        </div>
        <span className="metrics-section-hint">{t("metrics.hoverHint")}</span>
      </div>

      <SyncedChartGroup scopeKey={scopeKey}>
        {/* Group 1: Latency & Generation Speed */}
        <div className="metrics-section-group">
          <div className="metrics-section-header">
            <span className="metrics-section-label">{t("metrics.group.latency")}</span>
          </div>
          <div className="metric-trends">
            <TimeSeriesChart
              chartId="ttft"
              title={t("metrics.ttftTrend")}
              unit="ms"
              points={points}
              windowSeconds={windowSeconds}
              stepSeconds={stepSeconds}
              endUnixMs={endUnixMs}
              band={{
                low: (pt) => (pt.latency.ttft_p50 === null ? null : pt.latency.ttft_p50 * 1000),
                high: (pt) => (pt.latency.ttft_p95 === null ? null : pt.latency.ttft_p95 * 1000),
                color: "blue",
              }}
              lines={[
                {
                  key: "p50",
                  label: "P50",
                  color: "green",
                  read: (pt) => (pt.latency.ttft_p50 === null ? null : pt.latency.ttft_p50 * 1000),
                },
                {
                  key: "p95",
                  label: "P95",
                  color: "blue",
                  emphasis: true,
                  read: (pt) => (pt.latency.ttft_p95 === null ? null : pt.latency.ttft_p95 * 1000),
                },
                {
                  key: "p99",
                  label: "P99",
                  color: "amber",
                  dashed: true,
                  read: (pt) => (pt.latency.ttft_p99 === null ? null : pt.latency.ttft_p99 * 1000),
                },
              ]}
            />
            <TimeSeriesChart
              chartId="tpot"
              title={t("metrics.tpotTrend")}
              subtitle={t("metrics.speedSources", {
                reported: scope?.window.tpot_reported ?? 0,
                estimated: scope?.window.tpot_estimated ?? 0,
              })}
              unit="ms"
              points={points}
              windowSeconds={windowSeconds}
              stepSeconds={stepSeconds}
              endUnixMs={endUnixMs}
              lines={[
                {
                  key: "tpot-p50",
                  label: "P50",
                  color: "green",
                  read: (pt) => (pt.latency.tpot_p50 === null ? null : pt.latency.tpot_p50 * 1000),
                },
                {
                  key: "tpot-p95",
                  label: "P95",
                  color: "blue",
                  emphasis: true,
                  read: (pt) => (pt.latency.tpot_p95 === null ? null : pt.latency.tpot_p95 * 1000),
                },
              ]}
            />
          </div>

          <div className="metrics-breakdown-card">
            <StackedBreakdownBar
              title={t("metrics.breakdownTitle")}
              totalLabel={dur(
                breakdownQuantile === "p95" ? scope?.latency.ttft.p95 : scope?.latency.ttft.p50,
              )}
              segments={breakdownSegments}
              emptyLabel={t("metrics.noDataInWindow")}
              headerRight={
                <SegmentedControl
                  size="xs"
                  radius="sm"
                  value={breakdownQuantile}
                  onChange={(value) => setBreakdownQuantile(value === "p50" ? "p50" : "p95")}
                  data={[
                    { value: "p95", label: "P95" },
                    { value: "p50", label: "P50" },
                  ]}
                />
              }
            />
            <div className="percentile-table-wrap">
              <strong>{t("metrics.breakdownDuration")}</strong>
              <table className="percentile-table">
                <thead>
                  <tr>
                    <th />
                    <th>P50</th>
                    <th>P95</th>
                    <th>P99</th>
                  </tr>
                </thead>
                <tbody>
                  {(["ttft", "upstream_ttft", "queue", "duration"] as const).map((key) => (
                    <tr key={key}>
                      <td>{t(`metrics.latency.${key}`)}</td>
                      <td>{dur(scope?.latency[key].p50)}</td>
                      <td>{dur(scope?.latency[key].p95)}</td>
                      <td>{dur(scope?.latency[key].p99)}</td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </div>
          </div>
        </div>

        {/* Group 2: Traffic, Tokens & Reliability */}
        <div className="metrics-section-group">
          <div className="metrics-section-header">
            <span className="metrics-section-label">{t("metrics.group.traffic")}</span>
          </div>
          <div className="metric-trends">
            <ComboBarLineChart
              chartId="requests"
              title={t("metrics.requests")}
              lineUnit="req/s"
              barUnit={t("metrics.eventsUnit")}
              points={points}
              windowSeconds={windowSeconds}
              stepSeconds={stepSeconds}
              endUnixMs={endUnixMs}
              lines={[
                {
                  key: "incoming",
                  label: t("metrics.incoming"),
                  color: "blue",
                  read: (pt) => pt.rates.incoming.smoothed,
                },
                {
                  key: "completed",
                  label: t("metrics.completed"),
                  color: "green",
                  emphasis: true,
                  read: (pt) => pt.rates.completed.smoothed,
                },
              ]}
              bars={[
                {
                  key: "failed",
                  label: t("metrics.failed"),
                  color: "red",
                  read: (pt) => pt.events.failed,
                },
                {
                  key: "cancelled",
                  label: t("metrics.cancelled"),
                  color: "slate",
                  read: (pt) => pt.events.cancelled,
                },
                {
                  key: "retries",
                  label: t("metrics.retries"),
                  color: "amber",
                  read: (pt) => pt.events.retries,
                },
              ]}
            />
            <TimeSeriesChart
              chartId="tokens"
              title={t("metrics.tokenThroughput")}
              unit="tok/s"
              points={points}
              windowSeconds={windowSeconds}
              stepSeconds={stepSeconds}
              endUnixMs={endUnixMs}
              headerRight={
                hasEngine ? (
                  <SegmentedControl
                    size="xs"
                    radius="sm"
                    value={effectiveTokenSource}
                    onChange={(value) => setTokenSource(value === "engine" ? "engine" : "gateway")}
                    data={[
                      { value: "gateway", label: t("metrics.sourceGateway") },
                      { value: "engine", label: t("metrics.sourceEngine") },
                    ]}
                  />
                ) : undefined
              }
              lines={[
                {
                  key: "output",
                  label: t("metrics.output"),
                  color: "blue",
                  emphasis: true,
                  read: (pt) =>
                    effectiveTokenSource === "engine"
                      ? pt.engine.output.smoothed
                      : pt.rates.output.smoothed,
                },
                {
                  key: "input",
                  label: t("metrics.input"),
                  color: "green",
                  read: (pt) =>
                    effectiveTokenSource === "engine"
                      ? pt.engine.input.smoothed
                      : pt.rates.input.smoothed,
                },
              ]}
            />
          </div>

          <div className="metrics-breakdown-card equal">
            <StackedBreakdownBar
              title={t("metrics.outcomesTitle")}
              totalLabel={`${num(totalCompleted)} ${t("metrics.requestsUnit")}`}
              segments={outcomeSegments}
              emptyLabel={t("metrics.noDataInWindow")}
              headerRight={
                retriedRatio !== null && (scope?.window.retries ?? 0) > 0 ? (
                  <span className="breakdown-total">
                    {t("metrics.retriedRatio", { ratio: pct(retriedRatio) })}
                  </span>
                ) : undefined
              }
            />
            <StackedBreakdownBar
              title={t("metrics.failureCausesTitle")}
              totalLabel={t("metrics.failedCount", { count: scope?.window.failed ?? 0 })}
              segments={failureSegments}
              emptyLabel={t("metrics.noFailuresInWindow")}
            />
          </div>
        </div>

        {/* Group 3: Prefix Cache & Routing */}
        <div className="metrics-section-group">
          <div className="metrics-section-header">
            <span className="metrics-section-label">{t("metrics.group.cache")}</span>
          </div>
          <div className="metric-trends">
            <TimeSeriesChart
              chartId="cache"
              title={t("metrics.cacheTrend")}
              unit="%"
              isPercent
              points={points}
              windowSeconds={windowSeconds}
              stepSeconds={stepSeconds}
              endUnixMs={endUnixMs}
              lines={[
                ...(hasEngine
                  ? [
                      {
                        key: "engine-cache",
                        label: t("metrics.cacheEngine"),
                        color: "blue" as const,
                        emphasis: true,
                        read: (pt: (typeof points)[number]) =>
                          pt.engine.cache_hit_ratio === null
                            ? null
                            : pt.engine.cache_hit_ratio * 100,
                      },
                    ]
                  : []),
                {
                  key: "gateway-cache",
                  label: t("metrics.cacheGateway"),
                  color: "green",
                  dashed: hasEngine,
                  read: (pt) => (pt.cache_hit_ratio === null ? null : pt.cache_hit_ratio * 100),
                },
              ]}
            />
            <TimeSeriesChart
              chartId="routing"
              title={t("metrics.routingTrend")}
              unit="%"
              isPercent
              points={points}
              windowSeconds={windowSeconds}
              stepSeconds={stepSeconds}
              endUnixMs={endUnixMs}
              lines={[
                {
                  key: "exact-ratio",
                  label: t("metrics.routeExact"),
                  color: "green",
                  read: (pt) => {
                    const total =
                      pt.events.route_exact + pt.events.route_approximate + pt.events.route_none;
                    return total > 0 ? (pt.events.route_exact / total) * 100 : null;
                  },
                },
                {
                  key: "approx-ratio",
                  label: t("metrics.routeApprox"),
                  color: "amber",
                  read: (pt) => {
                    const total =
                      pt.events.route_exact + pt.events.route_approximate + pt.events.route_none;
                    return total > 0 ? (pt.events.route_approximate / total) * 100 : null;
                  },
                },
              ]}
            />
          </div>

          <div className="metrics-breakdown-card single">
            <StackedBreakdownBar
              title={t("metrics.routingTitle")}
              totalLabel={t("metrics.samples", {
                count:
                  (scope?.window.route_exact ?? 0) +
                  (scope?.window.route_approximate ?? 0) +
                  (scope?.window.route_none ?? 0),
              })}
              segments={routingSegments}
              emptyLabel={t("metrics.noDataInWindow")}
              headerRight={
                <HelpTip subject={t("metrics.routingTitle")}>
                  <p>{t("metrics.routingHint")}</p>
                </HelpTip>
              }
            />
          </div>
        </div>

        {/* Group 4: Saturation & Engine Pressure */}
        <div className="metrics-section-group">
          <div className="metrics-section-header">
            <span className="metrics-section-label">{t("metrics.group.saturation")}</span>
            {hasEngine && scope && (
              <span className="metrics-engine-meta">
                {t(engineHeadingKey(scope))} ·{" "}
                {t("metrics.telemetryMeta", {
                  reporting: t("metrics.reporting", {
                    reporting: scope.engine.reporting_nodes,
                    expected: scope.engine.expected_nodes,
                  }),
                  age:
                    scope.pressure.telemetry_age_ms == null
                      ? "—"
                      : `${num(scope.pressure.telemetry_age_ms / 1000)} s`,
                  resets: num(scope.engine.resets),
                })}
              </span>
            )}
          </div>
          <div className="metric-trends">
            <ComboBarLineChart
              chartId="concurrency"
              title={t("metrics.concurrencyTrend")}
              lineUnit={t("metrics.requestsUnit")}
              barUnit={t("metrics.requestsUnit")}
              points={points}
              windowSeconds={windowSeconds}
              stepSeconds={stepSeconds}
              endUnixMs={endUnixMs}
              references={
                scope?.pressure.capacity
                  ? [
                      {
                        value: scope.pressure.capacity,
                        label: `${t("metrics.capacity")} ${num(scope.pressure.capacity)}`,
                        color: "slate",
                      },
                    ]
                  : undefined
              }
              lines={[
                {
                  key: "active",
                  label: t("metrics.active"),
                  color: "blue",
                  emphasis: true,
                  read: (pt) => pt.peaks.active,
                },
              ]}
              bars={
                scope?.kind === "model"
                  ? []
                  : [
                      {
                        key: "queued",
                        label:
                          scope?.kind === "node" ? t("metrics.engineWaiting") : t("metrics.queued"),
                        color: "amber",
                        read: (pt) =>
                          scope?.kind === "node" ? (pt.peaks.waiting ?? 0) : pt.peaks.queued,
                      },
                      ...(scope?.kind === "fleet"
                        ? [
                            {
                              key: "admission",
                              label: t("metrics.admissionWaiters"),
                              color: "red" as const,
                              read: (pt: (typeof points)[number]) => pt.pressure.admission_waiters,
                            },
                          ]
                        : []),
                    ]
              }
            />

            {scope?.kind !== "model" && (
              <TimeSeriesChart
                chartId="pending-tokens"
                title={t("metrics.pendingTokensTrend")}
                unit="tokens"
                points={points}
                windowSeconds={windowSeconds}
                stepSeconds={stepSeconds}
                endUnixMs={endUnixMs}
                lines={[
                  {
                    key: "prefill",
                    label: t("metrics.pendingPrefill"),
                    color: "blue",
                    read: (pt) => pt.pressure.pending_prefill_tokens,
                  },
                  {
                    key: "decode",
                    label: t("metrics.pendingDecode"),
                    color: "green",
                    read: (pt) => pt.pressure.pending_decode_tokens,
                  },
                ]}
              />
            )}

            {hasEngine && (
              <>
                <TimeSeriesChart
                  chartId="engine-kv"
                  title={t("metrics.kvTrend")}
                  unit="%"
                  isPercent
                  points={points}
                  windowSeconds={windowSeconds}
                  stepSeconds={stepSeconds}
                  endUnixMs={endUnixMs}
                  references={[
                    { value: 75, label: "75%", color: "amber" },
                    { value: 90, label: "90%", color: "red" },
                  ]}
                  lines={
                    scope?.kind === "node"
                      ? [
                          {
                            key: "kv-node",
                            label: t("metrics.kvNode"),
                            color: "blue",
                            emphasis: true,
                            read: (pt) =>
                              pt.peaks.kv_usage === null ? null : pt.peaks.kv_usage * 100,
                          },
                        ]
                      : [
                          {
                            key: "kv-peak",
                            label: t("metrics.kvPeak"),
                            color: "blue",
                            emphasis: true,
                            read: (pt) =>
                              pt.peaks.kv_usage === null ? null : pt.peaks.kv_usage * 100,
                          },
                          {
                            key: "kv-avg",
                            label: t("metrics.kvAvg"),
                            color: "green",
                            dashed: true,
                            read: (pt) =>
                              pt.pressure.kv_usage_avg === null
                                ? null
                                : pt.pressure.kv_usage_avg * 100,
                          },
                        ]
                  }
                />
                <ComboBarLineChart
                  chartId="engine-queue"
                  title={t("metrics.engineQueueTrend")}
                  subtitle={t(engineHeadingKey(scope))}
                  lineUnit={t("metrics.requestsUnit")}
                  barUnit="/min"
                  points={points}
                  windowSeconds={windowSeconds}
                  stepSeconds={stepSeconds}
                  endUnixMs={endUnixMs}
                  lines={[
                    {
                      key: "running",
                      label: t("metrics.engineRunning"),
                      color: "blue",
                      emphasis: true,
                      read: (pt) => pt.pressure.running,
                    },
                    {
                      key: "waiting",
                      label: t("metrics.engineWaiting"),
                      color: "amber",
                      read: (pt) => pt.pressure.waiting,
                    },
                  ]}
                  bars={[
                    {
                      key: "preemptions",
                      label: t(preemptionLabelKey(scope)),
                      color: "red",
                      read: (pt) => pt.engine.preemptions_per_minute ?? 0,
                    },
                  ]}
                />
              </>
            )}
          </div>
        </div>
      </SyncedChartGroup>

      {/* Cross-model / cross-node comparison table */}
      {!nodeId && ((data?.models.length ?? 0) > 0 || (data?.nodes.length ?? 0) > 0) && (
        <section className="dashboard-panel metrics-compare-panel">
          <Tabs
            value={compareTab}
            onChange={(value) => setCompareTab(value === "nodes" ? "nodes" : "models")}
          >
            <div className="metrics-compare-header">
              <Tabs.List>
                <Tabs.Tab value="models">
                  {t("metrics.compareModels")} ({data?.models.length ?? 0})
                </Tabs.Tab>
                <Tabs.Tab value="nodes">
                  {t("metrics.compareNodes")} ({data?.nodes.length ?? 0})
                </Tabs.Tab>
              </Tabs.List>
            </div>

            <Tabs.Panel value="models" className="metrics-compare-body">
              <Table.ScrollContainer minWidth={680}>
                <Table highlightOnHover>
                  <Table.Thead>
                    <Table.Tr>
                      <Table.Th>{t("metrics.model")}</Table.Th>
                      <Table.Th>{t("metrics.colIncoming")}</Table.Th>
                      <Table.Th>{t("metrics.colOutput")}</Table.Th>
                      <Table.Th>{t("metrics.colTtft")}</Table.Th>
                      <Table.Th>{t("metrics.colTpot")}</Table.Th>
                      <Table.Th>{t("metrics.colCache")}</Table.Th>
                      <Table.Th>{t("metrics.colFailure")}</Table.Th>
                      <Table.Th>{t("metrics.colUsage")}</Table.Th>
                    </Table.Tr>
                  </Table.Thead>
                  <Table.Tbody>
                    {(data?.models ?? []).map((item) => {
                      const failClass =
                        (item.failure_ratio ?? 0) >= 0.05
                          ? "metrics-tone-negative"
                          : (item.failure_ratio ?? 0) >= 0.01
                            ? "metrics-tone-warning"
                            : undefined;
                      return (
                        <Table.Tr key={item.id}>
                          <Table.Td>
                            <button
                              type="button"
                              className="metrics-model-link"
                              onClick={() => onModel(item.id)}
                            >
                              {item.id}
                            </button>
                          </Table.Td>
                          <Table.Td className="tabular">
                            {num(item.window_rates.incoming ?? item.rates.incoming.smoothed)}
                          </Table.Td>
                          <Table.Td className="tabular">
                            {num(item.window_rates.output ?? item.rates.output.smoothed)}
                          </Table.Td>
                          <Table.Td className="tabular">{dur(item.latency.ttft.p95)}</Table.Td>
                          <Table.Td className="tabular">
                            {num(item.latency.generation_rate.p50)}
                          </Table.Td>
                          <Table.Td className="tabular">{pct(item.cache_hit_ratio)}</Table.Td>
                          <Table.Td className={`tabular ${failClass ?? ""}`}>
                            {pct(item.failure_ratio)}
                          </Table.Td>
                          <Table.Td className="tabular">{pct(item.usage_coverage)}</Table.Td>
                        </Table.Tr>
                      );
                    })}
                  </Table.Tbody>
                </Table>
              </Table.ScrollContainer>
            </Tabs.Panel>

            <Tabs.Panel value="nodes" className="metrics-compare-body">
              <Table.ScrollContainer minWidth={680}>
                <Table highlightOnHover>
                  <Table.Thead>
                    <Table.Tr>
                      <Table.Th>{t("metrics.node")}</Table.Th>
                      <Table.Th>{t("metrics.colOutput")}</Table.Th>
                      <Table.Th>{t("metrics.colTtft")}</Table.Th>
                      <Table.Th>{t("metrics.colTpot")}</Table.Th>
                      <Table.Th>{t("metrics.colActive")}</Table.Th>
                      <Table.Th>{t("metrics.colKv")}</Table.Th>
                      <Table.Th>{t("metrics.colFailure")}</Table.Th>
                    </Table.Tr>
                  </Table.Thead>
                  <Table.Tbody>
                    {(data?.nodes ?? []).map((item) => {
                      const kvPct =
                        item.pressure.kv_usage != null
                          ? Math.min(100, Math.round(item.pressure.kv_usage * 100))
                          : null;
                      const kvTone =
                        kvPct === null
                          ? "blue"
                          : kvPct >= 90
                            ? "red"
                            : kvPct >= 75
                              ? "amber"
                              : "blue";
                      const failClass =
                        (item.failure_ratio ?? 0) >= 0.05
                          ? "metrics-tone-negative"
                          : (item.failure_ratio ?? 0) >= 0.01
                            ? "metrics-tone-warning"
                            : undefined;
                      return (
                        <Table.Tr key={`${item.id}:${item.instance ?? ""}`}>
                          <Table.Td>
                            {onSelectNode ? (
                              <button
                                type="button"
                                className="metrics-model-link"
                                onClick={() => onSelectNode(item.id)}
                              >
                                {item.id}
                              </button>
                            ) : (
                              <span className="mono">{item.id}</span>
                            )}
                          </Table.Td>
                          <Table.Td className="tabular">
                            {num(item.window_rates.output ?? item.rates.output.smoothed)}
                          </Table.Td>
                          <Table.Td className="tabular">{dur(item.latency.ttft.p95)}</Table.Td>
                          <Table.Td className="tabular">
                            {num(item.latency.generation_rate.p50)}
                          </Table.Td>
                          <Table.Td className="tabular">
                            {num(item.pressure.active)} / {num(item.pressure.capacity)}
                          </Table.Td>
                          <Table.Td className="tabular">
                            {kvPct !== null ? (
                              <span className="metrics-inline-bar">
                                <span>{kvPct}%</span>
                                <span className="usage-track">
                                  <i className={kvTone} style={{ width: `${kvPct}%` }} />
                                </span>
                              </span>
                            ) : (
                              "—"
                            )}
                          </Table.Td>
                          <Table.Td className={`tabular ${failClass ?? ""}`}>
                            {pct(item.failure_ratio)}
                          </Table.Td>
                        </Table.Tr>
                      );
                    })}
                  </Table.Tbody>
                </Table>
              </Table.ScrollContainer>
            </Tabs.Panel>
          </Tabs>
        </section>
      )}
    </div>
  );

  if (standalone) {
    return (
      <section className="page-frame metrics-page" aria-label={t("metrics.title")}>
        <header className="page-title-row">
          <div>
            <h1>{headingText}</h1>
            <p className="page-title-subtitle">{t("metrics.subtitle")}</p>
          </div>
          {controls}
        </header>
        {body}
      </section>
    );
  }

  return (
    <section className="dashboard-panel observability-panel" aria-label={t("metrics.title")}>
      <div className="panel-header">
        <div className="panel-header-title">
          <h2>{headingText}</h2>
        </div>
        {controls}
      </div>
      {body}
    </section>
  );
}
