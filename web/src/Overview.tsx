import { Alert, Button, TextInput, Tooltip } from "@mantine/core";
import { AlertTriangle, ArrowRight, Plus, RefreshCw, ShieldCheck, Trash2 } from "lucide-react";
import { useState } from "react";
import {
  isDraining,
  isNotReady,
  MetricBox,
  needsAttention,
  relativeSync,
  summarizeVllm,
  UsageRow,
} from "./admin-metrics";
import { ComboBarLineChart, Sparkline, TimeSeriesChart } from "./charts/ChartPrimitives";
import { SyncedChartGroup } from "./charts/SyncedChartContext";
import { useTranslation } from "./i18n";
import { metricDuration, metricNumber, metricPercent } from "./metric-series";
import type { GatewayStatus, NodeRecord, Observability } from "./types";
import type { NodeFilter } from "./Upstreams";
import { formatBytes, OverviewSkeleton, StatusBadge } from "./ui";

export function Overview({
  observability,
  metricsStale,
  status,
  nodes,
  lastSync,
  refreshing,
  paused,
  onTogglePaused,
  onRefresh,
  onAdd,
  onOpenMetrics,
  onShowNodes,
  onFilterNodes,
  onSelectNode,
  onSetIpLimit,
  onDeleteIpLimit,
  loading,
  nodesLoaded,
}: {
  observability: Observability | null;
  metricsStale: boolean;
  loading: boolean;
  nodesLoaded: boolean;
  status: GatewayStatus | null;
  nodes: NodeRecord[];
  lastSync: number | null;
  refreshing: boolean;
  paused: boolean;
  onTogglePaused: () => void;
  onRefresh: () => void;
  onAdd: () => void;
  onOpenMetrics: () => void;
  onShowNodes: () => void;
  onFilterNodes: (filter: NodeFilter) => void;
  onSelectNode: (node: NodeRecord) => void;
  onSetIpLimit: (ip: string, limit: number) => Promise<boolean>;
  onDeleteIpLimit: (ip: string) => Promise<void>;
}) {
  const { t, locale } = useTranslation();
  const draining = nodes.filter(isDraining).length;
  const notReady = nodes.filter(isNotReady).length;
  const connectionLost = nodes.filter(
    (node) => node.runtime.health === "unhealthy" && Boolean(node.runtime.provider_last_error),
  ).length;
  const attention = nodes.filter(needsAttention);
  const totalConcurrency = status?.fleet.total_concurrency ?? null;
  const active = status?.fleet.active_requests ?? null;
  const vllm = summarizeVllm(nodes);
  const [ip, setIp] = useState("");
  const [limit, setLimit] = useState("1");
  const [ipBusy, setIpBusy] = useState(false);

  const fleet = observability?.fleet ?? null;
  const points = observability?.history ?? [];
  const windowSeconds = observability?.window_seconds ?? 300;
  const stepSeconds = observability?.step_seconds ?? 5;
  const endUnixMs = observability?.generated_at_unix_ms ?? Date.now();

  const num = (value: number | null | undefined) => metricNumber(value, locale);
  const pct = (value: number | null | undefined) => metricPercent(value, locale);
  const dur = (value: number | null | undefined) => metricDuration(value, locale);

  const outputRate = fleet?.window_rates.output ?? fleet?.rates.output.smoothed ?? null;
  const inputRate = fleet?.window_rates.input ?? fleet?.rates.input.smoothed ?? null;
  const completedRate = fleet?.window_rates.completed ?? fleet?.rates.completed.smoothed ?? null;

  if (loading) {
    return (
      <div className="page-frame overview-page">
        <header className="page-title-row">
          <h1>{t("nav.overview")}</h1>
          <Button variant="default" size="compact-sm" disabled={refreshing} onClick={onRefresh}>
            {t("common.refresh")}
          </Button>
        </header>
        <OverviewSkeleton />
      </div>
    );
  }

  return (
    <div className="page-frame overview-page">
      <header className="page-title-row">
        <div>
          <h1>{t("nav.overview")}</h1>
        </div>
        <section className="status-strip">
          <span>{t("overview.gateway")}</span>
          {status ? (
            <StatusBadge value={status.ready ? "ready" : "not_ready"} />
          ) : (
            <span>{t("common.unavailable")}</span>
          )}
          <span className="status-strip-sep" aria-hidden="true" />
          <Tooltip label={paused ? t("common.resumeSync") : t("common.pauseSync")} withArrow>
            <button type="button" className="live-toggle" onClick={onTogglePaused}>
              <i className={`status-dot ${paused ? "paused" : "live"}`} />
              {paused ? t("common.paused") : t("common.live")}
            </button>
          </Tooltip>
          <span className="status-strip-sep status-strip-version" aria-hidden="true" />
          <span className="status-strip-version mono">Estuary v{status?.version ?? "--"}</span>
          <span className="status-strip-sep" aria-hidden="true" />
          <span>{relativeSync(lastSync, t)}</span>
          <Button
            variant="default"
            size="compact-sm"
            leftSection={<RefreshCw className={refreshing ? "spin" : ""} size={13} />}
            disabled={refreshing}
            onClick={onRefresh}
          >
            {t("common.refresh")}
          </Button>
        </section>
      </header>

      {attention.length > 0 && (
        <div className="data-status" role="status">
          <span>{t("metrics.attentionCount", { count: attention.length })}</span>
          <Button
            size="compact-xs"
            variant="default"
            onClick={() => {
              const node = attention[0];
              if (node) onSelectNode(node);
            }}
          >
            {t("common.view")}
          </Button>
        </div>
      )}

      <section className="dashboard-panel">
        <div className="panel-header">
          <h2>{t("overview.fleetSummary")}</h2>
        </div>
        <div className="fleet-summary-grid">
          <MetricBox
            label={t("overview.totalNodes")}
            value={status?.fleet.total_nodes ?? null}
            onClick={() => onFilterNodes("all")}
            title={t("overview.clickToFilter", { label: t("filter.all") })}
          />
          <MetricBox
            label={t("overview.readyAccepting")}
            value={status?.fleet.accepting_nodes ?? null}
            accent="green"
            onClick={() => onFilterNodes("accepting")}
            title={t("overview.clickToFilter", { label: t("filter.accepting") })}
          />
          <MetricBox
            label={t("overview.draining")}
            value={nodesLoaded ? draining : null}
            accent="amber"
            onClick={() => onFilterNodes("draining")}
            title={t("overview.clickToFilter", { label: t("filter.draining") })}
          />
          <MetricBox
            label={t("overview.notReady")}
            value={nodesLoaded ? notReady : null}
            accent="red"
            onClick={() => onFilterNodes("not_ready")}
            title={t("overview.clickToFilter", { label: t("filter.not_ready") })}
          />
          <MetricBox
            label={t("overview.connectionLost")}
            value={nodesLoaded ? connectionLost : null}
            accent="red"
            onClick={() => onFilterNodes("attention")}
            title={t("overview.clickToFilter", { label: t("filter.attention") })}
          />
        </div>
      </section>

      {metricsStale && (
        <Alert color="yellow" role="status">
          {t("metrics.stale")}
        </Alert>
      )}

      <section className="overview-kpi-grid" aria-label={t("metrics.title")}>
        <div className="overview-kpi-card">
          <span>{t("metrics.output")}</span>
          <div className="overview-kpi-main">
            <strong>
              {num(outputRate)} <span className="metric-unit">tok/s</span>
            </strong>
            <Sparkline
              points={points}
              read={(pt) => pt.rates.output.smoothed}
              windowSeconds={windowSeconds}
              stepSeconds={stepSeconds}
              endUnixMs={endUnixMs}
              color="blue"
              label={t("metrics.output")}
            />
          </div>
          <small>
            {t("metrics.input")} {num(inputRate)} tok/s
          </small>
        </div>

        <div className="overview-kpi-card">
          <span>{t("metrics.completed")}</span>
          <div className="overview-kpi-main">
            <strong>
              {num(completedRate)} <span className="metric-unit">req/s</span>
            </strong>
            <Sparkline
              points={points}
              read={(pt) => pt.rates.completed.smoothed}
              windowSeconds={windowSeconds}
              stepSeconds={stepSeconds}
              endUnixMs={endUnixMs}
              color="green"
              label={t("metrics.completed")}
            />
          </div>
          <small>
            {t("metrics.failure")} {pct(fleet?.failure_ratio)} · {t("metrics.retries")}{" "}
            {num(fleet?.window.retries ?? 0)}
          </small>
        </div>

        <div className="overview-kpi-card">
          <span>{t("metrics.ttft95")}</span>
          <div className="overview-kpi-main">
            <strong>{dur(fleet?.latency.ttft.p95)}</strong>
            <Sparkline
              points={points}
              read={(pt) => (pt.latency.ttft_p95 === null ? null : pt.latency.ttft_p95 * 1000)}
              windowSeconds={windowSeconds}
              stepSeconds={stepSeconds}
              endUnixMs={endUnixMs}
              color="amber"
              label={t("metrics.ttft95")}
            />
          </div>
          <small>
            {t("metrics.singleSpeed")} {num(fleet?.latency.generation_rate.p50)} tok/s
          </small>
        </div>

        <div className="overview-kpi-card">
          <span>{t("metrics.active")}</span>
          <div className="overview-kpi-main">
            <strong>
              {num(fleet?.pressure.active)}
              {fleet?.pressure.capacity ? ` / ${num(fleet.pressure.capacity)}` : ""}
            </strong>
            <Sparkline
              points={points}
              read={(pt) => pt.peaks.active}
              windowSeconds={windowSeconds}
              stepSeconds={stepSeconds}
              endUnixMs={endUnixMs}
              color="blue"
              label={t("metrics.active")}
            />
          </div>
          <small>
            {fleet?.pressure.kv_usage != null
              ? `KV ${pct(fleet.pressure.kv_usage)} · ${t("metrics.cacheGateway")} ${pct(fleet.cache_hit_ratio)}`
              : `${t("metrics.cacheGateway")} ${pct(fleet?.cache_hit_ratio)}`}
          </small>
        </div>
      </section>

      <section className="overview-charts-section">
        <div className="overview-charts-header">
          <h2>{t("metrics.title")}</h2>
          <Button
            variant="subtle"
            size="compact-xs"
            rightSection={<ArrowRight size={13} />}
            onClick={onOpenMetrics}
          >
            {t("metrics.openFull")}
          </Button>
        </div>
        <SyncedChartGroup
          scopeKey={`overview:${observability?.instance_id ?? ""}:${windowSeconds}`}
        >
          <div className="metric-trends">
            <ComboBarLineChart
              chartId="overview-requests"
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
              ]}
            />
            <TimeSeriesChart
              chartId="overview-ttft"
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
          </div>
        </SyncedChartGroup>
      </section>

      <div className="overview-columns">
        <div className="overview-stack">
          {attention.length > 0 && (
            <section className="dashboard-panel">
              <div className="panel-header">
                <h2>{t("overview.attention")}</h2>
                <StatusBadge value="degraded" label={String(attention.length)} />
              </div>
              <div className="attention-rows">
                {attention.slice(0, 5).map((node) => (
                  <button type="button" key={node.config.id} onClick={() => onSelectNode(node)}>
                    <AlertTriangle size={15} />
                    <strong>{node.config.id}</strong>
                    <StatusBadge value={node.admission.state} />
                    <span>
                      {t(`admission.${node.admission.state}`, {
                        defaultValue: node.admission.reason,
                      })}
                    </span>
                    <small>{t("overview.active", { count: node.runtime.active })}</small>
                    <em>{t("common.view")}</em>
                  </button>
                ))}
              </div>
            </section>
          )}

          <section className="dashboard-panel">
            <div className="panel-header">
              <div className="panel-header-title">
                <h2>{t("overview.routingSignals")}</h2>
                <span className="panel-header-subtitle">· {t("scheduler.overview")}</span>
              </div>
              <div className="heading-actions">
                <Button variant="default" size="compact-sm" onClick={onShowNodes}>
                  {t("overview.viewAll")}
                </Button>
                <Button size="compact-sm" leftSection={<Plus size={14} />} onClick={onAdd}>
                  {t("overview.addUpstream")}
                </Button>
              </div>
            </div>
            <div className="panel-body">
              <div className="routing-signals">
                <div className="routing-signal">
                  <span>{t("overview.exactDirectories")}</span>
                  <strong>
                    {vllm.exactReady} / {vllm.nodes}
                  </strong>
                </div>
                <div className="routing-signal">
                  <span>{t("overview.waitingWatermark")}</span>
                  <strong className={vllm.waitingBlocked ? "metric-amber" : ""}>
                    {vllm.waitingBlocked}
                  </strong>
                </div>
                <div className="routing-signal">
                  <span>{t("overview.kvPressure")}</span>
                  <strong className={vllm.kvPressure ? "metric-amber" : ""}>
                    {vllm.kvPressure}
                  </strong>
                </div>
                <div className="routing-signal">
                  <span>{t("overview.routableNodes")}</span>
                  <strong>
                    {status?.fleet.routable_nodes ?? "--"} / {status?.fleet.total_nodes ?? "--"}
                  </strong>
                </div>
              </div>
              <div className="scheduler-inline-grid">
                <div className="routing-signal">
                  <span>{t("scheduler.prefill")}</span>
                  <strong>
                    {nodesLoaded &&
                    nodes.every((node) => node.runtime.pending_prefill_tokens != null)
                      ? nodes
                          .reduce((sum, node) => sum + node.runtime.pending_prefill_tokens, 0)
                          .toLocaleString(locale)
                      : "--"}
                  </strong>
                </div>
                <div className="routing-signal">
                  <span>{t("scheduler.decode")}</span>
                  <strong>
                    {nodesLoaded &&
                    nodes.every((node) => node.runtime.pending_decode_tokens != null)
                      ? nodes
                          .reduce((sum, node) => sum + node.runtime.pending_decode_tokens, 0)
                          .toLocaleString(locale)
                      : "--"}
                  </strong>
                </div>
                <div className="routing-signal">
                  <span>{t("metrics.cacheEngine")}</span>
                  <strong>{pct(fleet?.engine.cache_hit_ratio)}</strong>
                </div>
              </div>
            </div>
          </section>
        </div>

        <div className="overview-stack">
          <section className="dashboard-panel">
            <div className="panel-header">
              <h2>{t("overview.queueMemory")}</h2>
            </div>
            <div className="usage-list">
              <UsageRow
                label={t("overview.localConcurrency")}
                value={active}
                total={totalConcurrency}
                tone="green"
              />
              <UsageRow
                label={t("overview.publicConnections")}
                value={status?.connections?.public ?? null}
                total={status?.connections?.max_public ?? null}
              />
              <UsageRow
                label={t("overview.queuedRequests")}
                value={status?.queue.requests ?? null}
                total={status?.queue.max_requests ?? null}
                tone="amber"
              />
              <div className="panel-stat-row">
                <span>{t("overview.waitingAdmission")}</span>
                <strong
                  className={(status?.queue.admission_waiters ?? 0) > 0 ? "metric-amber" : ""}
                >
                  {status?.queue.admission_waiters ?? "--"}
                </strong>
              </div>
              <UsageRow
                label={t("overview.queuedBodies")}
                value={status?.queue.bytes ?? null}
                total={status?.queue.max_bytes ?? null}
                display={status ? formatBytes(status?.queue.bytes ?? 0) : "--"}
                totalDisplay={status ? formatBytes(status?.queue.max_bytes ?? 0) : "--"}
                tone="amber"
              />
              <UsageRow
                label={t("overview.bufferedResponses")}
                value={status?.response_buffer?.used_bytes ?? null}
                total={status?.response_buffer?.max_bytes ?? null}
                display={status ? formatBytes(status?.response_buffer?.used_bytes ?? 0) : "--"}
                totalDisplay={status ? formatBytes(status?.response_buffer?.max_bytes ?? 0) : "--"}
              />
              <div className="panel-stat-row">
                <span>{t("overview.waitingMemory")}</span>
                <strong
                  className={
                    (status?.response_buffer?.waiting_responses ?? 0) > 0 ? "metric-amber" : ""
                  }
                >
                  {status?.response_buffer?.waiting_responses ?? "--"}
                </strong>
              </div>
            </div>
          </section>
        </div>
      </div>

      <section className="dashboard-panel">
        <div className="panel-header">
          <h2>{t("overview.ipConnections")}</h2>
        </div>
        <div className="ip-connections-grid">
          <div className="ip-ranking">
            {(status?.connections.top_ips ?? []).length === 0 ? (
              <p>{t("overview.noConnections")}</p>
            ) : (
              status?.connections.top_ips.map((item, index) => (
                <button
                  type="button"
                  className="ip-ranking-item"
                  key={item.ip}
                  title={t("overview.clickIpFill")}
                  onClick={() => setIp(item.ip)}
                >
                  <span>#{index + 1}</span>
                  <code>{item.ip}</code>
                  <strong>{item.active}</strong>
                </button>
              ))
            )}
          </div>
          <form
            className="ip-limit-form"
            onSubmit={(event) => {
              event.preventDefault();
              if (ipBusy) return;
              setIpBusy(true);
              void onSetIpLimit(ip.trim(), Number(limit))
                .then((saved) => {
                  if (saved) setIp("");
                })
                .finally(() => setIpBusy(false));
            }}
          >
            <TextInput
              disabled={ipBusy}
              aria-label={t("overview.ipAddress")}
              placeholder={t("overview.ipAddress")}
              value={ip}
              onChange={(event) => setIp(event.currentTarget.value)}
              required
            />
            <TextInput
              disabled={ipBusy}
              aria-label={t("overview.connectionLimit")}
              type="number"
              min={1}
              value={limit}
              onChange={(event) => setLimit(event.currentTarget.value)}
              required
            />
            <Button
              type="submit"
              loading={ipBusy}
              size="compact-sm"
              leftSection={<ShieldCheck size={14} />}
            >
              {t("overview.applyLimit")}
            </Button>
          </form>
          {(status?.connections.ip_limits ?? []).length > 0 && (
            <div className="ip-limits">
              {status?.connections.ip_limits.map((item) => (
                <div key={item.ip}>
                  <code>{item.ip}</code>
                  <span>{t("overview.limitValue", { count: item.limit })}</span>
                  <button
                    type="button"
                    className="bare-icon"
                    title={t("overview.removeLimit")}
                    aria-label={t("overview.removeLimitFor", { ip: item.ip })}
                    onClick={() => void onDeleteIpLimit(item.ip)}
                  >
                    <Trash2 size={14} />
                  </button>
                </div>
              ))}
            </div>
          )}
        </div>
      </section>
    </div>
  );
}
