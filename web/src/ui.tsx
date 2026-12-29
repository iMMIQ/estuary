import { Popover, Skeleton, Tooltip } from "@mantine/core";
import { Check, CircleHelp, Copy } from "lucide-react";
import { type ReactNode, useEffect, useRef, useState } from "react";
import { useTranslation } from "./i18n";
import { protocolPaths } from "./node-config";

function statusTone(value: string): "positive" | "warning" | "negative" | "neutral" {
  if (["healthy", "ready", "serving", "closed", "accepting", "success"].includes(value))
    return "positive";
  if (
    [
      "starting",
      "checking",
      "degraded",
      "half_open",
      "draining",
      "at_capacity",
      "waiting_watermark",
      "cancelled",
      "unknown",
    ].includes(value)
  )
    return "warning";
  if (["generic", "approximate"].includes(value)) return "neutral";
  return "negative";
}

export function StatusBadge({ value, label }: { value: string; label?: string }) {
  const { t } = useTranslation();
  return (
    <span className={`status-badge ${statusTone(value)}`}>
      {label ?? t(`status.${value}`, { defaultValue: value.replaceAll("_", " ") })}
    </span>
  );
}

export function CopyButton({ value, label }: { value: string; label?: string }) {
  const { t } = useTranslation();
  const [copied, setCopied] = useState(false);
  const timer = useRef<number | null>(null);

  useEffect(
    () => () => {
      if (timer.current !== null) window.clearTimeout(timer.current);
    },
    [],
  );

  const copy = (event: React.MouseEvent) => {
    event.stopPropagation();
    void navigator.clipboard?.writeText(value).then(() => {
      setCopied(true);
      if (timer.current !== null) window.clearTimeout(timer.current);
      timer.current = window.setTimeout(() => setCopied(false), 1500);
    });
  };

  const tip = copied ? t("common.copied") : (label ?? t("common.copy"));
  return (
    <Tooltip label={tip} withArrow position="top" openDelay={200}>
      <button
        type="button"
        className={`copy-button${copied ? " copied" : ""}`}
        aria-label={tip}
        onClick={copy}
      >
        {copied ? <Check size={13} /> : <Copy size={13} />}
      </button>
    </Tooltip>
  );
}

export function DataRow({
  label,
  value,
  className = "data-row",
}: {
  label: string;
  value: ReactNode;
  className?: string;
}) {
  return (
    <div className={className}>
      <span>{label}</span>
      <strong>{value}</strong>
    </div>
  );
}

export function ProtocolReviewList({ mappings }: { mappings: [string, string][] }) {
  return (
    <>
      {mappings.map(([model]) => (
        <div className="protocol-review" key={model}>
          <strong>{model}</strong>
          <span>Codex: {protocolPaths.responses}</span>
          <span>Claude: {protocolPaths.messages}</span>
        </div>
      ))}
    </>
  );
}

export function formatBytes(value: number): string {
  if (value < 1024) return `${value} B`;
  if (value < 1024 * 1024) return `${(value / 1024).toFixed(1)} KiB`;
  return `${(value / (1024 * 1024)).toFixed(1)} MiB`;
}

export function formatCompactNumber(value: number, locale = "en"): string {
  return new Intl.NumberFormat(locale, { notation: "compact", maximumFractionDigits: 1 }).format(
    value,
  );
}

export function formatMs(value: number | null | undefined, unavailable = "—"): string {
  return value == null || !Number.isFinite(value) ? unavailable : `${Math.round(value)} ms`;
}

export function formatPercent(
  value: number | null | undefined,
  unavailable = "Unavailable",
): string {
  return value == null || !Number.isFinite(value) ? unavailable : `${Math.round(value * 100)}%`;
}

export function formatTimestamp(value: number | null, locale = "en", never = "Never"): string {
  if (value === null) return never;
  return new Intl.DateTimeFormat(locale, {
    dateStyle: "medium",
    timeStyle: "medium",
  }).format(new Date(value));
}

export function HelpTip({ subject, children }: { subject: string; children: ReactNode }) {
  const { t } = useTranslation();
  const label = t("common.help", { subject });
  return (
    <Popover
      width={320}
      position="bottom-start"
      withArrow
      shadow="md"
      withinPortal
      trapFocus
      returnFocus
    >
      <Popover.Target>
        <button type="button" className="help-trigger" aria-label={label}>
          <CircleHelp size={14} />
        </button>
      </Popover.Target>
      <Popover.Dropdown className="help-content" role="dialog" aria-label={label} tabIndex={0}>
        {children}
      </Popover.Dropdown>
    </Popover>
  );
}

const SKELETON_FIVE = ["k1", "k2", "k3", "k4", "k5"];
const SKELETON_ROWS = ["r1", "r2", "r3", "r4", "r5", "r6", "r7", "r8"];

export function OverviewSkeleton() {
  return (
    <div className="skeleton-stack" aria-busy="true">
      <div className="skeleton-card">
        <Skeleton height={16} width={140} mb={16} />
        <div className="skeleton-grid-5">
          {SKELETON_FIVE.map((key) => (
            <div key={key}>
              <Skeleton height={12} width="60%" mb={10} />
              <Skeleton height={28} width="45%" />
            </div>
          ))}
        </div>
      </div>
      <div className="skeleton-card">
        <Skeleton height={16} width={180} mb={18} />
        <div className="skeleton-grid-2">
          <Skeleton height={170} radius="sm" />
          <Skeleton height={170} radius="sm" />
          <Skeleton height={170} radius="sm" />
          <Skeleton height={170} radius="sm" />
        </div>
      </div>
    </div>
  );
}

export function TableSkeleton({ rows = 5 }: { rows?: number }) {
  return (
    <div className="panel-body skeleton-stack" aria-busy="true">
      {SKELETON_ROWS.slice(0, rows).map((key) => (
        <Skeleton key={key} height={44} radius="sm" />
      ))}
    </div>
  );
}
