import { Alert, Badge, SegmentedControl, Select, Table } from "@mantine/core";
import { ChevronRight } from "lucide-react";
import { useEffect, useId, useRef, useState } from "react";
import { useTranslation } from "./i18n";
import {
  chartAreaPath,
  chartPath,
  finiteMetric,
  metricNumber,
  metricPercent,
  nearestSample,
  niceCeiling,
} from "./metric-series";
import type { HistoryPoint, Observability, ScopeMetrics } from "./types";
import { formatBytes, HelpTip } from "./ui";

type Line = { label: string; read: (point: HistoryPoint) => number | null; dashed?: boolean };

function Trend({
  title,
  unit,
  data,
  lines,
  selectedAt,
  activeChart,
  onInspect,
  onClearInspect,
}: {
  title: string;
  unit: string;
  data: Observability;
  lines: Line[];
  selectedAt: number | null;
  activeChart: boolean;
  onInspect: (value: number, fromChart: boolean) => void;
  onClearInspect: () => void;
}) {
  const { t, locale } = useTranslation();
  const box = useRef<HTMLDivElement>(null);
  const id = useId();
  const [width, setWidth] = useState(480);

  useEffect(() => {
    if (!box.current) return;
    const observer = new ResizeObserver(([entry]) => {
      if (entry && entry.contentRect.width > 0) setWidth(entry.contentRect.width);
    });
    observer.observe(box.current);
    return () => observer.disconnect();
  }, []);

  const history = data.history;
  const left = 48;
  const right = Math.max(left + 1, width - 12);
  const top = 14;
  const bottom = 132;
  const start = data.generated_at_unix_ms - data.retention_seconds * 1000;
  const end = data.generated_at_unix_ms;
  const values = history.flatMap((point) =>
    lines.map((line) => line.read(point)).filter(finiteMetric),
  );
  const peak = Math.max(0, ...values);
  const maximum = niceCeiling(peak, unit === "%");
  const x = (time: number) => left + ((time - start) / Math.max(1, end - start)) * (right - left);
  const y = (value: number) =>
    bottom - (Math.min(maximum, Math.max(0, value)) / maximum) * (bottom - top);
  const selectedIndex = selectedAt === null ? -1 : nearestSample(history, selectedAt);
  const selectedPoint = selectedIndex >= 0 ? (history[selectedIndex] ?? null) : null;
  const selectedX = selectedPoint ? x(selectedPoint.at_unix_ms) : null;
  const time = (value: number) =>
    new Date(value).toLocaleTimeString(locale, {
      hour: "2-digit",
      minute: "2-digit",
    });

  const inspect = (clientX: number, rect: DOMRect) => {
    if (!history.length) return;
    const ratio = Math.max(
      0,
      Math.min(1, (clientX - rect.left - left) / Math.max(1, right - left)),
    );
    const target = start + ratio * (end - start);
    const nearest = history[nearestSample(history, target)];
    if (nearest) onInspect(nearest.at_unix_ms, true);
  };

  const stepSample = (delta: number) => {
    if (!history.length) return;
    const base = selectedIndex >= 0 ? selectedIndex : history.length - 1;
    const nextIdx = Math.max(0, Math.min(history.length - 1, base + delta));
    const point = history[nextIdx];
    if (point) onInspect(point.at_unix_ms, true);
  };

  const tooltipOnLeft = selectedX !== null && selectedX > width * 0.56;

  return (
    <figure className="metric-trend">
      <div className="metric-trend-heading">
        <strong>{title}</strong>
        <span>{unit}</span>
      </div>
      <div
        ref={box}
        className="metric-chart-stage"
        tabIndex={history.length > 1 ? 0 : -1}
        role="slider"
        aria-label={`${title} · ${t("metrics.inspect")}`}
        aria-valuemin={0}
        aria-valuemax={Math.max(0, history.length - 1)}
        aria-valuenow={selectedIndex >= 0 ? selectedIndex : Math.max(0, history.length - 1)}
        onPointerLeave={onClearInspect}
        onBlur={onClearInspect}
        onKeyDown={(event) => {
          if (event.key === "ArrowLeft") {
            event.preventDefault();
            stepSample(-1);
          } else if (event.key === "ArrowRight") {
            event.preventDefault();
            stepSample(1);
          } else if (event.key === "Home" && history[0]) {
            event.preventDefault();
            onInspect(history[0].at_unix_ms, true);
          } else if (event.key === "End" && history.length) {
            event.preventDefault();
            const last = history[history.length - 1];
            if (last) onInspect(last.at_unix_ms, true);
          } else if (event.key === "Escape") {
            onClearInspect();
          }
        }}
      >
        <svg
          width="100%"
          height="158"
          viewBox={`0 0 ${width} 158`}
          role="img"
          aria-labelledby={id}
          onPointerMove={(event) =>
            inspect(event.clientX, event.currentTarget.getBoundingClientRect())
          }
        >
          <title id={id}>
            {title} · {t("metrics.history")}
          </title>
          <defs>
            <linearGradient id={`${id}-grad-0`} x1="0" y1="0" x2="0" y2="1">
              <stop offset="0%" stopColor="var(--accent)" stopOpacity="0.22" />
              <stop offset="100%" stopColor="var(--accent)" stopOpacity="0.01" />
            </linearGradient>
            <linearGradient id={`${id}-grad-1`} x1="0" y1="0" x2="0" y2="1">
              <stop offset="0%" stopColor="var(--green)" stopOpacity="0.18" />
              <stop offset="100%" stopColor="var(--green)" stopOpacity="0.01" />
            </linearGradient>
          </defs>
          {[0, 0.5, 1].map((fraction) => (
            <g key={fraction}>
              <line
                className={`metric-grid-line${fraction === 0 ? " baseline" : ""}`}
                x1={left}
                x2={right}
                y1={y(maximum * fraction)}
                y2={y(maximum * fraction)}
              />
              <text
                className="metric-axis"
                x={left - 8}
                y={y(maximum * fraction) + 3.5}
                textAnchor="end"
              >
                {metricNumber(maximum * fraction, locale)}
              </text>
            </g>
          ))}
          {[0, 0.5, 1].map((fraction) => (
            <text
              key={fraction}
              className="metric-axis"
              x={left + (right - left) * fraction}
              y="151"
              textAnchor={fraction === 0 ? "start" : fraction === 1 ? "end" : "middle"}
            >
              {time(start + (end - start) * fraction)}
            </text>
          ))}
          {lines.map((line, index) => {
            if (line.dashed) return null;
            const areaD = chartAreaPath(history, line.read, x, y, bottom, data.step_seconds * 2000);
            if (!areaD) return null;
            return (
              <path
                key={`${line.label}-area`}
                className={`metric-area metric-series-${index}`}
                fill={`url(#${id}-grad-${index % 2})`}
                d={areaD}
              />
            );
          })}
          {lines.map((line, index) => (
            <path
              key={line.label}
              className={`metric-line metric-series-${index}`}
              strokeDasharray={line.dashed ? "4 4" : undefined}
              d={chartPath(history, line.read, x, y, data.step_seconds * 2000)}
            />
          ))}
          {selectedPoint && selectedX !== null && (
            <>
              <line className="metric-guide" x1={selectedX} x2={selectedX} y1={top} y2={bottom} />
              {lines.map((line, index) => {
                const value = line.read(selectedPoint);
                if (!finiteMetric(value)) return null;
                return (
                  <circle
                    key={`${line.label}-dot`}
                    className={`metric-dot metric-series-${index}`}
                    cx={selectedX}
                    cy={y(value)}
                    r={4}
                  />
                );
              })}
            </>
          )}
          {history.length < 2 && (
            <text className="metric-axis" x={(left + right) / 2} y="76" textAnchor="middle">
              {t("metrics.collecting")}
            </text>
          )}
        </svg>
        {activeChart && selectedPoint && selectedX !== null && (
          <div
            className="metric-tooltip"
            style={
              tooltipOnLeft
                ? { right: `${Math.max(8, width - selectedX + 12)}px` }
                : {
                    left: `${Math.min(Math.max(left, selectedX + 12), Math.max(left, width - 165))}px`,
                  }
            }
          >
            <time dateTime={new Date(selectedPoint.at_unix_ms).toISOString()}>
              {new Date(selectedPoint.at_unix_ms).toLocaleTimeString(locale)}
            </time>
            {lines.map((line, index) => (
              <div className="metric-tooltip-row" key={line.label}>
                <span>
                  <i
                    className={`metric-swatch metric-series-${index}${line.dashed ? " dashed" : ""}`}
                  />
                  {line.label}
                </span>
                <strong>
                  {metricNumber(line.read(selectedPoint), locale)} {unit}
                </strong>
              </div>
            ))}
          </div>
        )}
      </div>
      <figcaption>
        {lines.map((line, index) => (
          <span key={line.label}>
            <i className={`metric-swatch metric-series-${index}${line.dashed ? " dashed" : ""}`} />
            {line.label}
            {selectedPoint ? ` ${metricNumber(line.read(selectedPoint), locale)} ${unit}` : ""}
          </span>
        ))}
        {selectedPoint && (
          <time dateTime={new Date(selectedPoint.at_unix_ms).toISOString()}>
            {new Date(selectedPoint.at_unix_ms).toLocaleTimeString(locale)}
          </time>
        )}
      </figcaption>
    </figure>
  );
}

function Value({
  label,
  value,
  sub,
  detail,
  title,
  tone,
}: {
  label: string;
  value: string;
  sub?: string;
  detail?: string;
  title?: string;
  tone?: "warning" | "negative";
}) {
  const unit = value.match(/^(.*) (tok\/s|req\/s|ms|s)$/);
  return (
    <div className="metric-summary">
      <div className="metric-label">
        <span title={label}>{label}</span>
        {(title || detail) && (
          <HelpTip subject={label}>
            {title && <p>{title}</p>}
            {detail && <p>{detail}</p>}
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
}) {
  const { t, locale } = useTranslation();
  const inspectionKey = JSON.stringify([
    data?.instance_id,
    data?.selected?.kind,
    data?.selected?.id,
    data?.selected?.instance,
  ]);
  const [inspected, setInspected] = useState<{
    key: string;
    time: number;
    chartId: string;
  } | null>(null);
  const inspection = inspected?.key === inspectionKey ? inspected.time : null;
  const activeChartId = inspected?.key === inspectionKey ? inspected.chartId : null;
  const setInspection = (chartId: string) => (time: number) =>
    setInspected({ key: inspectionKey, time, chartId });
  const clearInspection = () => setInspected(null);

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
  const number = (value: number | null | undefined) => metricNumber(value, locale);
  const ms = (value: number | null | undefined) =>
    value == null ? "—" : `${number(value * 1000)} ms`;
  const percent = (value: number | null | undefined) => metricPercent(value, locale);
  const samples = (key: keyof ScopeMetrics["latency"]) =>
    t("metrics.samples", { count: scope?.latency[key].samples ?? 0 });
  const rate = (key: "input" | "output" | "incoming" | "completed", unit: string) =>
    `${number(scope?.rates[key].smoothed)} ${unit}`;
  const mean = (key: "input" | "output" | "incoming" | "completed") =>
    `${t("metrics.minuteMean")} ${number(scope?.rates[key].mean_60s)}`;

  const failureRatio = scope?.failure_ratio ?? 0;
  const failureTone =
    failureRatio >= 0.05 ? "negative" : failureRatio >= 0.01 ? "warning" : undefined;

  return (
    <section className="dashboard-panel observability-panel" aria-label={t("metrics.title")}>
      <div className="panel-header">
        <div className="panel-header-title">
          <h2>
            {t("metrics.title")}
            {nodeId ? ` · ${nodeId}` : model ? ` · ${model}` : ""}
          </h2>
        </div>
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
            ]}
          />
        </div>
      </div>

      <div className={`observability-body${loading ? " refreshing" : ""}`}>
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
          <Value
            label={t("metrics.output")}
            value={rate("output", "tok/s")}
            sub={mean("output")}
            detail={mean("output")}
            title={t("metrics.usageHint")}
          />
          <Value
            label={t("metrics.completed")}
            value={rate("completed", "req/s")}
            sub={mean("completed")}
            detail={mean("completed")}
          />
          <Value
            label={t("metrics.ttft95")}
            value={ms(scope?.latency.ttft.p95)}
            sub={`P50 ${ms(scope?.latency.ttft.p50)} · ${samples("ttft")}`}
            detail={samples("ttft")}
            title={t("metrics.ttftHint")}
          />
          <Value
            label={t("metrics.failure")}
            value={percent(scope?.failure_ratio)}
            sub={t("metrics.failedCount", { count: scope?.window.failed ?? 0 })}
            detail={t("metrics.failedCount", { count: scope?.window.failed ?? 0 })}
            tone={failureTone}
          />
          <Value
            label={t("metrics.active")}
            value={number(scope?.pressure.active)}
            sub={
              scope?.pressure.capacity
                ? `${t("metrics.capacity")} ${number(scope.pressure.capacity)}`
                : undefined
            }
            detail={
              scope?.pressure.capacity
                ? `${t("metrics.capacity")} ${number(scope.pressure.capacity)}`
                : undefined
            }
          />
          <Value
            label={t("metrics.queue95")}
            value={ms(scope?.latency.queue.p95)}
            sub={`P50 ${ms(scope?.latency.queue.p50)} · ${samples("queue")}`}
            detail={samples("queue")}
          />
        </div>

        {scope && scope.latency.ttft.samples < 20 && (
          <div className="metrics-sample-warning" role="status" title={t("metrics.lowSamples")}>
            <Badge color="yellow" variant="light" size="sm">
              {t("metrics.sampleWarning")}
            </Badge>
            <HelpTip subject={t("metrics.sampleWarning")}>{t("metrics.lowSamples")}</HelpTip>
          </div>
        )}

        {data && matches && (
          <>
            <div className="metrics-section-header">
              <span className="metrics-section-label">{t("metrics.trendTitle")}</span>
              <span className="metrics-section-hint">{t("metrics.hoverHint")}</span>
            </div>
            <div className="metric-trends">
              <Trend
                title={t("metrics.output")}
                unit="tok/s"
                data={data}
                selectedAt={inspection}
                activeChart={activeChartId === "output"}
                onInspect={setInspection("output")}
                onClearInspect={clearInspection}
                lines={[
                  {
                    label: t("metrics.peakLabel"),
                    read: (point) => point.peaks.output,
                    dashed: true,
                  },
                  { label: t("metrics.smoothLabel"), read: (point) => point.rates.output.smoothed },
                ]}
              />
              <Trend
                title={t("metrics.requests")}
                unit="req/s"
                data={data}
                selectedAt={inspection}
                activeChart={activeChartId === "requests"}
                onInspect={setInspection("requests")}
                onClearInspect={clearInspection}
                lines={[
                  { label: t("metrics.incoming"), read: (point) => point.rates.incoming.smoothed },
                  {
                    label: t("metrics.completed"),
                    read: (point) => point.rates.completed.smoothed,
                  },
                ]}
              />
              <Trend
                title={t("metrics.latencyTrend")}
                unit="ms"
                data={data}
                selectedAt={inspection}
                activeChart={activeChartId === "latency"}
                onInspect={setInspection("latency")}
                onClearInspect={clearInspection}
                lines={[
                  {
                    label: t("metrics.ttft95"),
                    read: (point) => (point.ttft_p95 === null ? null : point.ttft_p95 * 1000),
                  },
                  {
                    label: t("metrics.queue95"),
                    read: (point) => (point.queue_p95 === null ? null : point.queue_p95 * 1000),
                  },
                ]}
              />
              <Trend
                title={t("metrics.pressure")}
                unit={t("metrics.requestsUnit")}
                data={data}
                selectedAt={inspection}
                activeChart={activeChartId === "pressure"}
                onInspect={setInspection("pressure")}
                onClearInspect={clearInspection}
                lines={[
                  { label: t("metrics.active"), read: (point) => point.peaks.active },
                  {
                    label: t("metrics.queued"),
                    read: (point) =>
                      scope?.kind === "model"
                        ? null
                        : scope?.kind === "node"
                          ? point.peaks.waiting
                          : point.peaks.queued,
                  },
                ]}
              />
            </div>
          </>
        )}

        <details className="metrics-details">
          <summary>
            <span className="summary-lead">
              <ChevronRight size={15} className="summary-chevron" />
              {t("metrics.experience")}
            </span>
            {scope && (
              <span className="summary-chips">
                <span className="summary-chip">TPOT {ms(scope.latency.tpot.p95)}</span>
                <span className="summary-chip">
                  {t("metrics.success")} {percent(scope.success_ratio)}
                </span>
                {scope.cache_hit_ratio != null && (
                  <span className="summary-chip">Cache {percent(scope.cache_hit_ratio)}</span>
                )}
              </span>
            )}
          </summary>
          <div className="observability-extra">
            {(["ttft", "upstream_ttft", "duration", "ingress", "queue", "tpot"] as const).map(
              (key) => (
                <Value
                  key={key}
                  label={t(`metrics.latency.${key}`)}
                  value={ms(scope?.latency[key].p95)}
                  sub={`P50 ${ms(scope?.latency[key].p50)} · ${samples(key)}`}
                  detail={`P50 ${ms(scope?.latency[key].p50)} · ${samples(key)}`}
                />
              ),
            )}
            <Value
              label={t("metrics.singleSpeed")}
              value={`${number(scope?.latency.generation_rate.p50)} tok/s`}
              sub={t("metrics.speedSources", {
                reported: scope?.window.tpot_reported ?? 0,
                estimated: scope?.window.tpot_estimated ?? 0,
              })}
              detail={t("metrics.speedSources", {
                reported: scope?.window.tpot_reported ?? 0,
                estimated: scope?.window.tpot_estimated ?? 0,
              })}
              title={t("metrics.speedHint")}
            />
            <Value
              label={t("metrics.input")}
              value={rate("input", "tok/s")}
              sub={mean("input")}
              detail={mean("input")}
            />
            <Value
              label={t("metrics.incoming")}
              value={rate("incoming", "req/s")}
              sub={mean("incoming")}
              detail={mean("incoming")}
            />
            <Value
              label={t("metrics.cancelled")}
              value={percent(scope?.cancellation_ratio)}
              sub={number(scope?.window.cancelled)}
              detail={number(scope?.window.cancelled)}
            />
            <Value
              label={t("metrics.unknown")}
              value={percent(scope?.unknown_ratio)}
              sub={number(scope?.window.unknown)}
              detail={number(scope?.window.unknown)}
            />
            <Value
              label={t("metrics.success")}
              value={percent(scope?.success_ratio)}
              sub={number(scope?.window.success)}
              detail={number(scope?.window.success)}
            />
            <Value
              label={t("metrics.retries")}
              value={number(scope?.window.retries)}
              sub={percent(
                scope &&
                  scope.window.success +
                    scope.window.failed +
                    scope.window.cancelled +
                    scope.window.unknown >
                    0
                  ? scope.window.retried_requests /
                      (scope.window.success +
                        scope.window.failed +
                        scope.window.cancelled +
                        scope.window.unknown)
                  : null,
              )}
            />
            <Value
              label={scope?.kind === "model" ? t("metrics.activePeak") : t("metrics.windowPeaks")}
              value={
                scope?.kind === "model"
                  ? number(scope.peaks.active)
                  : `${number(scope?.peaks.active)} / ${number(scope?.kind === "node" ? scope.peaks.waiting : scope?.peaks.queued)}`
              }
              detail={t("metrics.peakHint")}
            />
            <Value
              label={t("metrics.cache")}
              value={percent(scope?.cache_hit_ratio)}
              sub={t("metrics.samples", { count: scope?.window.cache_samples ?? 0 })}
              detail={t("metrics.samples", { count: scope?.window.cache_samples ?? 0 })}
            />
            <Value
              label={t("metrics.routing")}
              value={`${number(scope?.window.route_exact)} / ${number(scope?.window.route_approximate)}`}
              detail={t("metrics.routingHint")}
            />
            {scope?.kind !== "model" && (
              <Value
                label={t("metrics.upstreamActive")}
                value={`${number(scope?.pressure.upstream_active)} / ${number(scope?.pressure.capacity)}`}
              />
            )}
            {scope?.kind === "fleet" && (
              <>
                <Value
                  label={t("metrics.queued")}
                  value={number(scope?.pressure.queued)}
                  sub={`${t("metrics.admissionWaiters")} ${number(scope?.pressure.admission_waiters)}`}
                />
                <Value
                  label={t("metrics.buffer")}
                  value={scope ? formatBytes(scope.pressure.buffer_bytes) : "—"}
                  sub={`${t("metrics.bufferWaiters")} ${number(scope?.pressure.buffer_waiters)}`}
                />
              </>
            )}
            <Value
              label={t("metrics.telemetryAge")}
              value={
                scope?.pressure.telemetry_age_ms == null
                  ? "—"
                  : `${number(scope.pressure.telemetry_age_ms / 1000)} s`
              }
            />
          </div>
        </details>

        {scope && scope.engine.expected_nodes > 0 && (
          <details className="metrics-details">
            <summary>
              <span className="summary-lead">
                <ChevronRight size={15} className="summary-chevron" />
                {t("metrics.engineDetails")}
              </span>
              <span className="summary-chips">
                <span className="summary-chip">KV {percent(scope.pressure.kv_usage)}</span>
                <span className="summary-chip">
                  {number(scope.pressure.running)} / {number(scope.pressure.waiting)}
                </span>
              </span>
            </summary>
            <div className="engine-summary">
              <div className="section-title">
                <h3>{t("metrics.engine")}</h3>
                <HelpTip subject={t("metrics.engine")}>{t("metrics.engineHint")}</HelpTip>
              </div>
              <div className="observability-extra">
                <Value
                  label={t("metrics.input")}
                  value={`${number(scope.engine.input.smoothed)} tok/s`}
                  sub={`${t("metrics.reporting")} ${scope.engine.input_nodes}/${scope.engine.expected_nodes}`}
                />
                <Value
                  label={t("metrics.output")}
                  value={`${number(scope.engine.output.smoothed)} tok/s`}
                  sub={`${t("metrics.reporting")} ${scope.engine.output_nodes}/${scope.engine.expected_nodes}`}
                />
                <Value
                  label={t("metrics.completed")}
                  value={`${number(scope.engine.requests.smoothed)} req/s`}
                  sub={`${t("metrics.reporting")} ${scope.engine.request_nodes}/${scope.engine.expected_nodes}`}
                />
              </div>
            </div>
            {data && matches && (
              <div className="metric-trends">
                <Trend
                  title={t("metrics.engineThroughput")}
                  unit="tok/s"
                  data={data}
                  selectedAt={inspection}
                  activeChart={activeChartId === "engine-throughput"}
                  onInspect={setInspection("engine-throughput")}
                  onClearInspect={clearInspection}
                  lines={[
                    { label: t("metrics.input"), read: (point) => point.engine.input.smoothed },
                    { label: t("metrics.output"), read: (point) => point.engine.output.smoothed },
                  ]}
                />
                <Trend
                  title={t("metrics.kv")}
                  unit="%"
                  data={data}
                  selectedAt={inspection}
                  activeChart={activeChartId === "engine-kv"}
                  onInspect={setInspection("engine-kv")}
                  onClearInspect={clearInspection}
                  lines={[
                    {
                      label: t("metrics.kv"),
                      read: (point) =>
                        point.peaks.kv_usage === null ? null : point.peaks.kv_usage * 100,
                    },
                  ]}
                />
              </div>
            )}
            <div className="observability-extra">
              <Value
                label={t("metrics.cacheMinute")}
                value={percent(scope.engine.cache_hit_ratio)}
              />
              <Value
                label={t("metrics.preemptions")}
                value={number(scope.engine.preemptions_per_minute)}
              />
              <Value label={t("metrics.kv")} value={percent(scope.pressure.kv_usage)} />
              <Value
                label={t("metrics.engineDemand")}
                value={`${number(scope.pressure.running)} / ${number(scope.pressure.waiting)}`}
              />
              <Value label={t("metrics.resets")} value={number(scope.engine.resets)} />
            </div>
          </details>
        )}

        {!nodeId && (data?.models.length ?? 0) > 0 && (
          <details className="metrics-details" open>
            <summary>
              <span className="summary-lead">
                <ChevronRight size={15} className="summary-chevron" />
                {t("metrics.models")}
              </span>
              <span className="summary-chips">
                <span className="summary-chip">{data?.models.length ?? 0}</span>
              </span>
            </summary>
            <Table.ScrollContainer minWidth={560} mt="xs">
              <Table highlightOnHover>
                <Table.Thead>
                  <Table.Tr>
                    <Table.Th>{t("metrics.model")}</Table.Th>
                    <Table.Th>{t("metrics.incoming")}</Table.Th>
                    <Table.Th>{t("metrics.output")}</Table.Th>
                    <Table.Th>{t("metrics.ttft95")}</Table.Th>
                    <Table.Th>{t("metrics.failure")}</Table.Th>
                    <Table.Th>{t("metrics.usageCoverage")}</Table.Th>
                  </Table.Tr>
                </Table.Thead>
                <Table.Tbody>
                  {data?.models.map((item) => (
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
                        {number(item.rates.incoming.smoothed)}
                      </Table.Td>
                      <Table.Td className="tabular">{number(item.rates.output.smoothed)}</Table.Td>
                      <Table.Td className="tabular">{ms(item.latency.ttft.p95)}</Table.Td>
                      <Table.Td className="tabular">{percent(item.failure_ratio)}</Table.Td>
                      <Table.Td className="tabular">{percent(item.usage_coverage)}</Table.Td>
                    </Table.Tr>
                  ))}
                </Table.Tbody>
              </Table>
            </Table.ScrollContainer>
          </details>
        )}

        <details className="metrics-details metrics-definitions">
          <summary>
            <span className="summary-lead">
              <ChevronRight size={15} className="summary-chevron" />
              {t("metrics.definitions")}
            </span>
          </summary>
          <p className="metrics-note">{t("metrics.scopeHint")}</p>
          <div className="metrics-quality" role="status">
            <Badge variant="light">{t("metrics.smoothed")}</Badge>
            <span>{t("metrics.covered", { seconds: number(scope?.observed_seconds) })}</span>
            <span>
              {t("metrics.usageCoverage")} {percent(scope?.usage_coverage)}
            </span>
            <span>
              {t("metrics.telemetryCoverage")} {scope?.pressure.fresh_nodes ?? 0}/
              {scope?.pressure.provider_nodes ?? 0}
            </span>
            {(scope?.latency.ttft.samples ?? 0) < 20 && <span>{t("metrics.lowSamples")}</span>}
          </div>
          <p className="metrics-note">{t("metrics.history")}</p>
          <p className="metrics-note">{t("metrics.rawPeak")}</p>
          <p className="metrics-note">{t("metrics.semantics")}</p>
        </details>
      </div>
    </section>
  );
}
