import { type TranslateFn, useTranslation } from "./i18n";
import { metricNumber } from "./metric-series";
import { hasProviderTelemetry } from "./node-config";
import type { NodeRecord } from "./types";

export const isDraining = (node: NodeRecord) => node.runtime.lifecycle === "draining";
export const isNotReady = (node: NodeRecord) => !node.admission.routable && !isDraining(node);
export const needsAttention = (node: NodeRecord) =>
  !node.admission.accepting_assignments && node.admission.state !== "at_capacity";

export function relativeSync(value: number | null, t: TranslateFn): string {
  if (!value) return t("sync.never");
  const seconds = Math.max(0, Math.floor((Date.now() - value) / 1000));
  if (seconds < 5) return t("sync.now");
  if (seconds < 60) return t("sync.seconds", { count: seconds });
  return t("sync.minutes", { count: Math.floor(seconds / 60) });
}

export function MetricBox({
  label,
  value,
  accent,
  onClick,
  title,
}: {
  label: string;
  value: string | number | null;
  accent?: "green" | "amber" | "red" | "muted";
  onClick?: () => void;
  title?: string;
}) {
  const numericValue = typeof value === "number" ? value : null;
  const resolvedAccent =
    (accent === "amber" || accent === "red") && numericValue === 0 ? "muted" : accent;
  const content = (
    <>
      <span>{label}</span>
      <strong className={resolvedAccent ? `metric-${resolvedAccent}` : ""}>{value ?? "--"}</strong>
    </>
  );

  if (onClick) {
    return (
      <button type="button" className="metric-box interactive" onClick={onClick} title={title}>
        {content}
      </button>
    );
  }
  return <div className="metric-box">{content}</div>;
}

export function formatRate(value: number | null | undefined, locale: string): string {
  return value == null || !Number.isFinite(value) ? "--" : metricNumber(Math.max(0, value), locale);
}

export function summarizeVllm(nodes: NodeRecord[]) {
  const telemetryNodes = nodes.filter((node) => hasProviderTelemetry(node.config.provider.type));
  const vllmOnly = nodes.filter((node) => node.config.provider.type === "vllm");
  const fresh = telemetryNodes.filter((node) => node.admission.telemetry_fresh);
  const sum = (read: (node: NodeRecord) => number | null) => {
    const values = fresh
      .map(read)
      .filter((value): value is number => value != null && Number.isFinite(value));
    return values.length ? values.reduce((total, value) => total + value, 0) : null;
  };
  return {
    nodes: vllmOnly.length,
    preemptions: sum((node) => node.runtime.preemptions_total),
    exactReady: vllmOnly.filter((node) => node.exact_kv_authoritative).length,
    waitingBlocked: telemetryNodes.filter((node) => node.admission.waiting_watermark_blocked)
      .length,
    kvPressure: fresh.filter((node) => (node.runtime.kv_cache_usage ?? 0) >= 0.9).length,
  };
}

function ratioPercent(value: number | null, total: number | null): number {
  return total !== null && value !== null && total > 0 ? Math.min(100, (value / total) * 100) : 0;
}

function pressureTone(percent: number, fallback: "blue" | "green" | "amber"): string {
  if (percent >= 92) return "red";
  if (percent >= 78 && fallback === "blue") return "amber";
  return fallback;
}

export function UsageRow({
  label,
  value,
  total,
  display,
  totalDisplay,
  tone = "blue",
  warnOnHigh = true,
}: {
  label: string;
  value: number | null;
  total: number | null;
  display?: string;
  totalDisplay?: string;
  tone?: "blue" | "green" | "amber";
  warnOnHigh?: boolean;
}) {
  const { locale } = useTranslation();
  const percent = ratioPercent(value, total);
  const barTone = warnOnHigh ? pressureTone(percent, tone) : tone;
  return (
    <div className="usage-row">
      <div>
        <span>{label}</span>
        <strong>
          {display ?? value?.toLocaleString(locale) ?? "--"}{" "}
          <small>/ {totalDisplay ?? total?.toLocaleString(locale) ?? "--"}</small>
        </strong>
      </div>
      <div className="usage-track">
        <i className={barTone} style={{ width: `${percent}%` }} />
      </div>
      <em>{value === null || total === null ? "--" : `${Math.round(percent)}%`}</em>
    </div>
  );
}

export function ProgressValue({
  value,
  total,
  tone = "green",
}: {
  value: number;
  total: number;
  tone?: "green" | "amber" | "blue";
}) {
  const { locale } = useTranslation();
  const percent = ratioPercent(value, total);
  const barTone = percent >= 95 ? "red" : percent >= 80 ? "amber" : tone;
  return (
    <div className="progress-value">
      <span>
        <strong>{value.toLocaleString(locale)}</strong> / {total.toLocaleString(locale)}
      </span>
      <div className="usage-track">
        <i className={barTone} style={{ width: `${percent}%` }} />
      </div>
      <small>{Math.round(percent)}%</small>
    </div>
  );
}
