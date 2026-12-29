import { Button, Tabs } from "@mantine/core";
import {
  Activity,
  AlertTriangle,
  ArrowLeft,
  Check,
  Edit3,
  Gauge,
  Layers3,
  PauseCircle,
  Play,
  Trash2,
} from "lucide-react";
import type { ReactNode } from "react";
import { useTranslation } from "./i18n";
import { metricNumber } from "./metric-series";
import { effectiveCapability, effectiveModelMappings, hasProviderTelemetry } from "./node-config";
import type { DetailTab } from "./router";
import type { NodeRecord } from "./types";
import {
  CopyButton,
  DataRow,
  formatMs,
  formatPercent,
  formatTimestamp,
  HelpTip,
  ProtocolReviewList,
  StatusBadge,
} from "./ui";

function metricRate(
  value: number | null | undefined,
  unit: string,
  locale: string,
  unavailable: string,
): string {
  if (value == null || !Number.isFinite(value)) return unavailable;
  return `${metricNumber(value, locale)} ${unit}`;
}

function MetricTile({ icon, label, value }: { icon: ReactNode; label: string; value: ReactNode }) {
  return (
    <div>
      {icon}
      <span>
        {label}
        <strong>{value}</strong>
      </span>
    </div>
  );
}

function RuntimeCard({ title, children }: { title: string; children: ReactNode }) {
  return (
    <section className="runtime-card">
      <h3>{title}</h3>
      <div className="runtime-card-body">{children}</div>
    </section>
  );
}

export function NodeDetails({
  observabilityPanel,
  node,
  tab,
  onTabChange,
  busy,
  onClose,
  onEdit,
  onToggleDrain,
  onDelete,
}: {
  observabilityPanel: ReactNode;
  node: NodeRecord;
  tab: DetailTab;
  onTabChange: (tab: DetailTab) => void;
  busy: boolean;
  onClose: () => void;
  onEdit: () => void;
  onToggleDrain: () => void;
  onDelete: () => void;
}) {
  const { t, locale } = useTranslation();
  const unavailable = t("common.unavailable");
  const runtime = node.runtime;
  const isVllm = node.config.provider.type === "vllm";
  const isOrinfer = node.config.provider.type === "orinfer";
  const hasTelemetry = hasProviderTelemetry(node.config.provider.type);
  const telemetry = node.admission.telemetry_fresh;
  const running = hasTelemetry
    ? telemetry
      ? (runtime.upstream_running ?? unavailable)
      : unavailable
    : runtime.active;
  const waiting =
    hasTelemetry && telemetry ? (runtime.upstream_waiting ?? unavailable) : unavailable;
  const modelMappings = effectiveModelMappings(node.config);
  const hasError = Boolean(
    runtime.provider_last_error || runtime.last_error || runtime.error_ewma > 0.05,
  );
  const providerShort = isVllm ? "vLLM" : isOrinfer ? "Orinfer" : "OpenAI";
  const providerLabel = isVllm
    ? runtime.provider_version
      ? `vLLM ${runtime.provider_version}`
      : "vLLM"
    : isOrinfer
      ? runtime.provider_version && runtime.provider_version !== "orinfer"
        ? `Orinfer ${runtime.provider_version}`
        : "Orinfer"
      : t("upstreams.openaiCompatible");
  const loadPct =
    runtime.max_concurrency > 0
      ? Math.min(100, Math.round((runtime.active / runtime.max_concurrency) * 100))
      : 0;
  const kvPct =
    hasTelemetry && telemetry && runtime.kv_cache_usage != null
      ? Math.min(100, Math.round(runtime.kv_cache_usage * 100))
      : null;

  return (
    <div className="detail-page page-frame">
      <button className="breadcrumb-button" type="button" onClick={onClose}>
        <ArrowLeft size={15} /> {t("nav.upstreams")} <span>/</span> {node.config.id}
      </button>

      <header className="detail-header">
        <div className="detail-title">
          <h1>{node.config.id}</h1>
          <CopyButton value={node.config.id} />
          <StatusBadge
            value={node.admission.state}
            label={
              node.admission.accepting_assignments ? t("details.acceptingRequests") : undefined
            }
          />
          <div className="detail-meta">
            <div className="detail-meta-item">
              <span>{t("details.baseUrl")}</span>
              <span className="detail-meta-value mono">
                {node.config.base_url}
                <CopyButton value={node.config.base_url} label={t("upstreams.copyUrl")} />
              </span>
            </div>
            <div className="detail-meta-item">
              <span>{t("details.provider")}</span>
              <span className="detail-meta-value">{providerLabel}</span>
            </div>
            <div className="detail-meta-item">
              <span>{t("details.revision")}</span>
              <span className="detail-meta-value mono">#{node.revision}</span>
            </div>
            <div className="detail-meta-item">
              <span>{t("details.updated")}</span>
              <span className="detail-meta-value">
                {formatTimestamp(node.updated_at_unix_ms, locale, t("common.never"))}
              </span>
            </div>
          </div>
        </div>
        <div className="detail-actions">
          <Button
            variant="default"
            size="compact-sm"
            leftSection={<Edit3 size={14} />}
            disabled={busy}
            onClick={onEdit}
          >
            {t("common.edit")}
          </Button>
          <Button
            variant="default"
            size="compact-sm"
            leftSection={
              runtime.lifecycle === "serving" ? <PauseCircle size={14} /> : <Play size={14} />
            }
            disabled={busy}
            onClick={onToggleDrain}
          >
            {runtime.lifecycle === "serving" ? t("upstreams.drain") : t("upstreams.resume")}
          </Button>
          <Button
            color="red"
            variant="light"
            size="compact-sm"
            leftSection={<Trash2 size={14} />}
            disabled={busy}
            onClick={onDelete}
          >
            {t("common.delete")}
          </Button>
        </div>
      </header>

      {hasError && (
        <div className="error-banner" role="alert">
          <AlertTriangle size={16} />
          <strong>{t("details.requiresAttention")}</strong>
          <span>
            {runtime.provider_last_error ??
              runtime.last_error ??
              t("details.errorRate", { rate: (runtime.error_ewma * 100).toFixed(2) })}
          </span>
        </div>
      )}

      <div className="detail-live-strip">
        <div className="detail-live-card">
          <span>{t("upstreams.localLoad")}</span>
          <strong>
            {runtime.active} / {runtime.max_concurrency}
          </strong>
          <div className="usage-track">
            <i
              className={loadPct >= 95 ? "red" : loadPct >= 80 ? "amber" : "green"}
              style={{ width: `${loadPct}%` }}
            />
          </div>
        </div>
        <div className="detail-live-card">
          <span>{t("details.upstreamDemand")}</span>
          <strong>
            {running} / {waiting}
          </strong>
        </div>
        <div className="detail-live-card">
          <span>{t("details.kvUsage")}</span>
          <strong>
            {hasTelemetry
              ? formatPercent(telemetry ? runtime.kv_cache_usage : null, unavailable)
              : unavailable}
          </strong>
          {kvPct !== null && (
            <div className="usage-track">
              <i
                className={kvPct >= 90 ? "red" : kvPct >= 75 ? "amber" : "blue"}
                style={{ width: `${kvPct}%` }}
              />
            </div>
          )}
        </div>
        <div className="detail-live-card">
          <span>{t("scheduler.ttft")}</span>
          <strong>{formatMs(runtime.ttft_ewma_ms, unavailable)}</strong>
        </div>
      </div>

      <Tabs
        value={tab}
        onChange={(value) => {
          if (value === "overview" || value === "metrics" || value === "models") {
            onTabChange(value);
          }
        }}
        className="node-tabs"
      >
        <Tabs.List>
          <Tabs.Tab value="overview">{t("nav.overview")}</Tabs.Tab>
          <Tabs.Tab value="metrics">{t("details.metrics")}</Tabs.Tab>
          <Tabs.Tab value="models">{t("details.models")}</Tabs.Tab>
        </Tabs.List>

        <Tabs.Panel value="overview" pt="md">
          <div className="detail-grid-layout">
            <RuntimeCard title={t("details.admission")}>
              <div
                className={`admission-callout${node.admission.accepting_assignments ? "" : " warn"}`}
              >
                {node.admission.accepting_assignments ? (
                  <Check size={16} />
                ) : (
                  <AlertTriangle size={16} />
                )}
                <strong>
                  {t(`admission.${node.admission.state}`, { defaultValue: node.admission.reason })}
                </strong>
              </div>
              <DataRow
                label={t("details.decision")}
                value={<StatusBadge value={node.admission.state} />}
              />
              <DataRow label={t("details.weight")} value={runtime.weight} />
              <DataRow
                label={t("scheduler.ttft")}
                value={formatMs(runtime.ttft_ewma_ms, unavailable)}
              />
              <DataRow
                label={t("scheduler.prefill")}
                value={runtime.pending_prefill_tokens?.toLocaleString(locale) ?? unavailable}
              />
              <DataRow
                label={t("scheduler.decode")}
                value={runtime.pending_decode_tokens?.toLocaleString(locale) ?? unavailable}
              />
              <DataRow label={t("details.maxConcurrency")} value={runtime.max_concurrency} />
              <DataRow
                label={t("details.availableConcurrency")}
                value={`${runtime.available} (${runtime.max_concurrency ? Math.round((runtime.available / runtime.max_concurrency) * 100) : 0}%)`}
              />
            </RuntimeCard>

            <RuntimeCard title={`${t("details.provider")} (${providerShort})`}>
              <DataRow
                label={t("details.version")}
                value={runtime.provider_version ?? unavailable}
              />
              <DataRow label={t("upstreams.runningWaiting")} value={`${running} / ${waiting}`} />
              {hasTelemetry && (
                <>
                  <DataRow
                    label={t("details.kvUsage")}
                    value={formatPercent(telemetry ? runtime.kv_cache_usage : null, unavailable)}
                  />
                  {isVllm && (
                    <>
                      <DataRow
                        label={t("details.kvBlocks")}
                        value={node.exact_kv_blocks.toLocaleString(locale)}
                      />
                      <DataRow
                        label={t("details.kvDirectory")}
                        value={
                          node.exact_kv_authoritative
                            ? t("details.authoritative")
                            : t("details.approximate")
                        }
                      />
                    </>
                  )}
                  <DataRow
                    label={t("details.telemetry")}
                    value={node.admission.telemetry_fresh ? t("details.fresh") : t("details.stale")}
                  />
                </>
              )}
            </RuntimeCard>

            <RuntimeCard title={t("details.health")}>
              <DataRow label={t("details.status")} value={<StatusBadge value={runtime.health} />} />
              <DataRow label={t("details.healthCheck")} value={node.config.health_path} />
              <DataRow
                label={t("details.lastTransition")}
                value={formatTimestamp(runtime.last_change_unix_ms, locale, t("common.never"))}
              />
              <DataRow
                label={t("details.lastError")}
                value={runtime.last_error ?? t("common.none")}
              />
            </RuntimeCard>

            <RuntimeCard title={t("details.circuitBreaker")}>
              <DataRow label={t("details.state")} value={<StatusBadge value={runtime.circuit} />} />
              <DataRow label={t("details.failureCount")} value={runtime.circuit_failures} />
              <DataRow label={t("details.halfOpen")} value={runtime.circuit_half_open_in_flight} />
              <DataRow
                label={t("details.errorRateEwma")}
                value={`${(runtime.error_ewma * 100).toFixed(2)}%`}
              />
            </RuntimeCard>

            <RuntimeCard title={t("details.providerCompatibility")}>
              <DataRow
                label={t("details.status")}
                value={<StatusBadge value={runtime.provider_state} />}
              />
              <DataRow label={t("details.provider")} value={providerLabel} />
              <DataRow
                label={t("details.bearerCredential")}
                value={
                  node.credentials.api_key_source === "database"
                    ? t("details.databaseCredential")
                    : node.credentials.api_key_source === "environment"
                      ? t("details.environmentCredential")
                      : t("common.notConfigured")
                }
              />
              <DataRow label={t("details.warnings")} value={runtime.provider_last_error ? 1 : 0} />
              <DataRow label={t("details.generation")} value={runtime.provider_generation} />
            </RuntimeCard>
          </div>
        </Tabs.Panel>

        <Tabs.Panel value="metrics" pt="md">
          {observabilityPanel}
          <div className="metric-tile-grid">
            <MetricTile
              icon={<Activity size={16} />}
              label={t("scheduler.prefill")}
              value={runtime.pending_prefill_tokens?.toLocaleString(locale) ?? unavailable}
            />
            <MetricTile
              icon={<Activity size={16} />}
              label={t("scheduler.decode")}
              value={runtime.pending_decode_tokens?.toLocaleString(locale) ?? unavailable}
            />
            <MetricTile
              icon={<Gauge size={16} />}
              label={t("vllm.promptThroughput")}
              value={metricRate(
                telemetry ? runtime.prompt_tokens_per_second : null,
                "tok/s",
                locale,
                unavailable,
              )}
            />
            <MetricTile
              icon={<Gauge size={16} />}
              label={t("vllm.generationThroughput")}
              value={metricRate(
                telemetry ? runtime.generation_tokens_per_second : null,
                "tok/s",
                locale,
                unavailable,
              )}
            />
            <MetricTile
              icon={<Activity size={16} />}
              label={t("vllm.completedRequests")}
              value={metricRate(
                telemetry ? runtime.requests_per_second : null,
                "req/s",
                locale,
                unavailable,
              )}
            />
            <MetricTile
              icon={<Layers3 size={16} />}
              label={t("details.gpuPrefix")}
              value={`${formatPercent(telemetry ? runtime.kv_cache_usage : null, unavailable)} / ${formatPercent(telemetry ? runtime.prefix_cache_hit_rate : null, unavailable)}`}
            />
            <MetricTile
              icon={<AlertTriangle size={16} />}
              label={t("details.preemptions")}
              value={
                !telemetry || runtime.preemptions_total == null
                  ? unavailable
                  : runtime.preemptions_total.toLocaleString(locale)
              }
            />
            <MetricTile
              icon={<Gauge size={16} />}
              label={t("details.latencyError")}
              value={`${Math.round(runtime.latency_ewma_ms)} ms / ${(runtime.error_ewma * 100).toFixed(2)}%`}
            />
          </div>
        </Tabs.Panel>

        <Tabs.Panel value="models" pt="md">
          <section className="models-panel">
            <div className="section-title">
              <h2>{t("details.modelCount", { count: modelMappings.length })}</h2>
              <span>{t("details.modelMappings")}</span>
            </div>
            <table className="models-table">
              <thead>
                <tr>
                  <th>{t("details.publicModel")}</th>
                  <th>{t("details.upstreamModel")}</th>
                  <th>{t("details.multimodal")}</th>
                </tr>
              </thead>
              <tbody>
                {modelMappings.map(([publicModel, upstreamModel]) => (
                  <tr key={publicModel}>
                    <td>{publicModel}</td>
                    <td>{upstreamModel}</td>
                    <td>
                      {effectiveCapability(node.config, publicModel).multimodal
                        ? t("common.enabled")
                        : t("common.disabled")}
                    </td>
                  </tr>
                ))}
              </tbody>
            </table>
          </section>
          <section className="protocol-panel">
            <div className="section-title">
              <h3>{t("protocol.effective")}</h3>
              <HelpTip subject={t("protocol.effective")}>{t("protocol.routing")}</HelpTip>
            </div>
            <ProtocolReviewList mappings={modelMappings} />
          </section>
        </Tabs.Panel>
      </Tabs>
    </div>
  );
}
