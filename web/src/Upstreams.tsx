import { Button, Menu, Pagination, Select, TextInput, Tooltip } from "@mantine/core";
import {
  ArrowDown,
  ArrowUp,
  ArrowUpDown,
  ChevronRight,
  Edit3,
  ExternalLink,
  MoreHorizontal,
  PauseCircle,
  Play,
  Plus,
  RefreshCw,
  Search,
  Server,
  Trash2,
} from "lucide-react";
import { type ReactNode, useMemo, useState } from "react";
import {
  formatRate,
  isDraining,
  isNotReady,
  needsAttention,
  ProgressValue,
  relativeSync,
} from "./admin-metrics";
import { useTranslation } from "./i18n";
import { hasProviderTelemetry } from "./node-config";
import type { NodeRecord, ScopeMetrics } from "./types";
import {
  CopyButton,
  formatCompactNumber,
  formatMs,
  formatPercent,
  StatusBadge,
  TableSkeleton,
} from "./ui";

export type NodeFilter = "all" | "accepting" | "attention" | "draining" | "not_ready";
type SortKey = "id" | "status" | "output" | "load" | "kv" | "ttft";
type SortDir = "asc" | "desc";

function loadRatio(node: NodeRecord): number {
  return node.runtime.max_concurrency > 0 ? node.runtime.active / node.runtime.max_concurrency : 0;
}

function kvRatio(node: NodeRecord): number {
  if (!hasProviderTelemetry(node.config.provider.type) || !node.admission.telemetry_fresh) {
    return -1;
  }
  return node.runtime.kv_cache_usage ?? -1;
}

export function Upstreams({
  observabilityPanel,
  metrics,
  nodes,
  loading,
  busy,
  query,
  filter,
  lastSync,
  refreshing,
  onQuery,
  onFilter,
  onRefresh,
  onSelect,
  onEdit,
  onToggleDrain,
  onDelete,
  onAdd,
}: {
  observabilityPanel: ReactNode;
  metrics: ScopeMetrics[];
  nodes: NodeRecord[];
  loading: boolean;
  busy: boolean;
  query: string;
  filter: NodeFilter;
  lastSync: number | null;
  refreshing: boolean;
  onQuery: (value: string) => void;
  onFilter: (filter: NodeFilter) => void;
  onRefresh: () => void;
  onSelect: (node: NodeRecord) => void;
  onEdit: (node: NodeRecord) => void;
  onToggleDrain: (node: NodeRecord) => void;
  onDelete: (node: NodeRecord) => void;
  onAdd: () => void;
}) {
  const { t, locale } = useTranslation();
  const [page, setPage] = useState(1);
  const [pageSizeValue, setPageSizeValue] = useState("10");
  const [sortKey, setSortKey] = useState<SortKey>("id");
  const [sortDir, setSortDir] = useState<SortDir>("asc");

  const metricsByNode = useMemo(() => {
    const map = new Map<string, ScopeMetrics>();
    for (const scope of metrics) {
      map.set(`${scope.id}:${scope.instance ?? ""}`, scope);
    }
    return map;
  }, [metrics]);

  const toggleSort = (nextKey: SortKey) => {
    if (sortKey === nextKey) {
      setSortDir((dir) => (dir === "asc" ? "desc" : "asc"));
    } else {
      setSortKey(nextKey);
      setSortDir(nextKey === "id" || nextKey === "status" ? "asc" : "desc");
    }
    setPage(1);
  };

  const filtered = useMemo(() => {
    const needle = query.trim().toLowerCase();
    const list = nodes.filter((node) => {
      const textMatch =
        !needle ||
        [
          node.config.id,
          node.config.base_url,
          ...Object.keys(node.config.models),
          ...Object.values(node.config.models),
        ].some((value) => value.toLowerCase().includes(needle));
      const filterMatch =
        filter === "all" ||
        (filter === "accepting" && node.admission.accepting_assignments) ||
        (filter === "attention" && needsAttention(node)) ||
        (filter === "draining" && isDraining(node)) ||
        (filter === "not_ready" && isNotReady(node));
      return textMatch && filterMatch;
    });

    const factor = sortDir === "asc" ? 1 : -1;
    const metricOf = (node: NodeRecord) =>
      metricsByNode.get(`${node.config.id}:${node.runtime.instance_id ?? ""}`);

    return list.sort((left, right) => {
      let diff = 0;
      if (sortKey === "id") {
        diff = left.config.id.localeCompare(right.config.id);
      } else if (sortKey === "status") {
        diff = left.admission.state.localeCompare(right.admission.state);
      } else if (sortKey === "output") {
        const lv = metricOf(left)?.rates.output.smoothed ?? -1;
        const rv = metricOf(right)?.rates.output.smoothed ?? -1;
        diff = lv - rv;
      } else if (sortKey === "load") {
        diff = loadRatio(left) - loadRatio(right);
      } else if (sortKey === "kv") {
        diff = kvRatio(left) - kvRatio(right);
      } else if (sortKey === "ttft") {
        const lv = metricOf(left)?.latency.ttft.p95 ?? -1;
        const rv = metricOf(right)?.latency.ttft.p95 ?? -1;
        diff = lv - rv;
      }
      if (diff !== 0) return diff * factor;
      return left.config.id.localeCompare(right.config.id);
    });
  }, [filter, metricsByNode, nodes, query, sortDir, sortKey]);

  const pageSize = pageSizeValue === "all" ? Math.max(1, filtered.length) : Number(pageSizeValue);
  const pages = Math.max(1, Math.ceil(filtered.length / pageSize));
  const safePage = Math.min(page, pages);
  const visible = filtered.slice((safePage - 1) * pageSize, safePage * pageSize);

  const counts = {
    all: nodes.length,
    accepting: nodes.filter((node) => node.admission.accepting_assignments).length,
    attention: nodes.filter(needsAttention).length,
    draining: nodes.filter(isDraining).length,
    not_ready: nodes.filter(isNotReady).length,
  };

  const changeFilter = (value: NodeFilter) => {
    setPage(1);
    onFilter(value);
  };

  const renderSortButton = (key: SortKey, label: string, title?: string) => {
    const active = sortKey === key;
    const Icon = !active ? ArrowUpDown : sortDir === "asc" ? ArrowUp : ArrowDown;
    return (
      <button
        type="button"
        className={`sort-header-btn${active ? " active" : ""}`}
        title={title ?? t("upstreams.sortBy", { column: label })}
        onClick={() => toggleSort(key)}
      >
        <span>{label}</span>
        <Icon size={12} />
      </button>
    );
  };

  return (
    <div className="page-frame upstreams-page">
      <header className="page-title-row">
        <div>
          <h1>{t("nav.upstreams")}</h1>
          <p className="page-title-subtitle">
            {t("upstreams.summary", { count: nodes.length, sync: relativeSync(lastSync, t) })}
          </p>
        </div>
        <div className="heading-actions">
          <Button
            variant="default"
            size="compact-sm"
            leftSection={<RefreshCw className={refreshing ? "spin" : ""} size={13} />}
            disabled={refreshing}
            onClick={onRefresh}
          >
            {t("common.refresh")}
          </Button>
          <Button size="compact-sm" leftSection={<Plus size={14} />} onClick={onAdd}>
            {t("upstreams.addNode")}
          </Button>
        </div>
      </header>

      <details className="page-metrics">
        <summary>
          <span className="summary-lead">
            <ChevronRight size={15} className="summary-chevron" />
            {t("metrics.title")}
          </span>
        </summary>
        {observabilityPanel}
      </details>

      <div className="upstreams-toolbar">
        <div className="upstreams-search-wrap">
          <TextInput
            leftSection={<Search size={14} />}
            placeholder={t("upstreams.searchPlaceholder")}
            aria-label={t("upstreams.searchLabel")}
            value={query}
            onChange={(event) => {
              setPage(1);
              onQuery(event.target.value);
            }}
          />
        </div>
        <div className="upstreams-toolbar-right">
          <Select
            size="xs"
            aria-label={t("upstreams.pageSize")}
            value={pageSizeValue}
            onChange={(value) => {
              setPageSizeValue(value ?? "10");
              setPage(1);
            }}
            allowDeselect={false}
            data={[
              { value: "10", label: "10 / page" },
              { value: "25", label: "25 / page" },
              { value: "all", label: t("upstreams.pageSizeAll") },
            ]}
          />
        </div>
      </div>

      <fieldset className="filter-row" aria-label={t("upstreams.filterLabel")}>
        {(["all", "accepting", "attention", "draining", "not_ready"] as NodeFilter[]).map(
          (value) => (
            <button
              type="button"
              key={value}
              className={filter === value ? `active ${value}` : ""}
              onClick={() => changeFilter(value)}
            >
              {t(`filter.${value}`)} ({counts[value]})
            </button>
          ),
        )}
      </fieldset>

      <section className="upstream-table-shell">
        {loading ? (
          <TableSkeleton rows={5} />
        ) : visible.length === 0 ? (
          <div className="empty-state">
            <span className="empty-state-icon">
              <Server size={20} />
            </span>
            <strong>
              {query || filter !== "all" ? t("upstreams.noMatch") : t("upstreams.empty")}
            </strong>
            {!query && filter === "all" && (
              <Button size="compact-sm" leftSection={<Plus size={14} />} onClick={onAdd}>
                {t("upstreams.addNode")}
              </Button>
            )}
          </div>
        ) : (
          <div className="table-scroll">
            <table className="upstream-table">
              <thead>
                <tr>
                  <th>{renderSortButton("id", t("upstreams.nodeUrl"))}</th>
                  <th>{renderSortButton("status", t("upstreams.statusAdmission"))}</th>
                  <th>{t("upstreams.providerTelemetry")}</th>
                  <th>{t("upstreams.engine")}</th>
                  <th>
                    {renderSortButton("output", t("upstreams.output"), t("metrics.nodeOutput"))}
                  </th>
                  <th>{renderSortButton("load", t("upstreams.activeLimit"))}</th>
                  <th>{renderSortButton("kv", t("upstreams.kvCache"))}</th>
                  <th>{renderSortButton("ttft", t("upstreams.ttft"), t("metrics.nodeTtft"))}</th>
                  <th />
                </tr>
              </thead>
              <tbody>
                {visible.map((node) => {
                  const measured = metricsByNode.get(
                    `${node.config.id}:${node.runtime.instance_id ?? ""}`,
                  );
                  const isVllm = node.config.provider.type === "vllm";
                  const isOrinfer = node.config.provider.type === "orinfer";
                  const hasTelemetry = hasProviderTelemetry(node.config.provider.type);
                  const telemetry = node.admission.telemetry_fresh;
                  const running = hasTelemetry
                    ? telemetry
                      ? (node.runtime.upstream_running ?? "--")
                      : "--"
                    : node.runtime.active;
                  const waiting = hasTelemetry
                    ? telemetry
                      ? (node.runtime.upstream_waiting ?? "--")
                      : "--"
                    : "--";
                  const kvPercent =
                    hasTelemetry && telemetry && node.runtime.kv_cache_usage != null
                      ? Math.min(100, Math.round(node.runtime.kv_cache_usage * 100))
                      : null;
                  const providerHeading = isVllm
                    ? `vLLM ${node.runtime.provider_version ?? t("upstreams.checking")}`
                    : isOrinfer
                      ? node.runtime.provider_version
                        ? node.runtime.provider_version === "orinfer"
                          ? "Orinfer"
                          : `Orinfer ${node.runtime.provider_version}`
                        : `Orinfer ${t("upstreams.checking")}`
                      : t("upstreams.openaiCompatible");
                  const kvTone =
                    kvPercent === null
                      ? "blue"
                      : kvPercent >= 90
                        ? "red"
                        : kvPercent >= 75
                          ? "amber"
                          : "blue";

                  return (
                    <tr
                      key={node.config.id}
                      tabIndex={0}
                      onClick={() => onSelect(node)}
                      onKeyDown={(event) => {
                        if (event.key === "Enter") onSelect(node);
                      }}
                    >
                      <td data-label={t("upstreams.node")}>
                        <div className="node-cell-id">
                          <strong>{node.config.id}</strong>
                        </div>
                        <div className="node-cell-url">
                          <span title={node.config.base_url}>{node.config.base_url}</span>
                          <CopyButton value={node.config.base_url} label={t("upstreams.copyUrl")} />
                        </div>
                      </td>
                      <td
                        data-label={t("upstreams.admission")}
                        title={t(`admission.${node.admission.state}`, {
                          defaultValue: node.admission.reason,
                        })}
                      >
                        <StatusBadge value={node.admission.state} />
                      </td>
                      <td data-label={t("upstreams.provider")}>
                        <strong>{providerHeading}</strong>
                        <span>
                          {hasTelemetry
                            ? telemetry
                              ? t("upstreams.telemetryFresh")
                              : t("upstreams.telemetryStale")
                            : t("upstreams.genericProvider")}
                        </span>
                      </td>
                      <td data-label={t("upstreams.engine")} title={t("upstreams.runningWaiting")}>
                        <strong>
                          {running} / {waiting}
                        </strong>
                      </td>
                      <td
                        data-label={t("upstreams.tokenRateShort")}
                        title={t("metrics.nodeOutput")}
                      >
                        <strong>
                          {formatRate(measured?.rates.output.smoothed, locale)}{" "}
                          <span className="table-unit">tok/s</span>
                        </strong>
                      </td>
                      <td data-label={t("upstreams.localLoad")}>
                        <ProgressValue
                          value={node.runtime.active}
                          total={node.runtime.max_concurrency}
                        />
                      </td>
                      <td data-label={t("upstreams.kvCacheShort")}>
                        {hasTelemetry ? (
                          <div className="kv-cell">
                            <div className="kv-cell-top">
                              <strong>
                                {formatPercent(
                                  telemetry ? node.runtime.kv_cache_usage : null,
                                  "--",
                                )}
                              </strong>
                              {kvPercent !== null && (
                                <div className="usage-track">
                                  <i className={kvTone} style={{ width: `${kvPercent}%` }} />
                                </div>
                              )}
                            </div>
                            {isVllm ? (
                              <span
                                className="kv-cell-sub"
                                title={t("upstreams.kvDetail", {
                                  hit: formatPercent(
                                    telemetry ? node.runtime.prefix_cache_hit_rate : null,
                                    "--",
                                  ),
                                  blocks: formatCompactNumber(node.exact_kv_blocks, locale),
                                  mode: node.exact_kv_authoritative
                                    ? t("upstreams.synced")
                                    : t("upstreams.fallback"),
                                })}
                              >
                                {formatPercent(
                                  telemetry ? node.runtime.prefix_cache_hit_rate : null,
                                  "--",
                                )}{" "}
                                ·{" "}
                                {node.exact_kv_authoritative
                                  ? t("upstreams.synced")
                                  : t("upstreams.fallback")}
                              </span>
                            ) : (
                              <span className="kv-cell-sub">
                                {formatPercent(
                                  telemetry ? node.runtime.prefix_cache_hit_rate : null,
                                  "--",
                                )}{" "}
                                {t("upstreams.prefixHit")}
                              </span>
                            )}
                          </div>
                        ) : (
                          <strong>--</strong>
                        )}
                      </td>
                      <td data-label={t("upstreams.ttft")} title={t("metrics.nodeTtft")}>
                        <strong>
                          {formatMs(
                            measured?.latency.ttft.p95 == null
                              ? null
                              : measured.latency.ttft.p95 * 1000,
                          )}
                        </strong>
                      </td>
                      <td
                        className="row-menu-cell"
                        onClick={(event) => event.stopPropagation()}
                        onKeyDown={(event) => event.stopPropagation()}
                      >
                        <div className="row-quick-actions">
                          <Tooltip
                            label={
                              node.runtime.lifecycle === "serving"
                                ? t("upstreams.drain")
                                : t("upstreams.resume")
                            }
                            withArrow
                          >
                            <button
                              type="button"
                              className="bare-icon row-quick-hover"
                              disabled={busy}
                              aria-label={`${
                                node.runtime.lifecycle === "serving"
                                  ? t("upstreams.drain")
                                  : t("upstreams.resume")
                              } ${node.config.id}`}
                              onClick={() => onToggleDrain(node)}
                            >
                              {node.runtime.lifecycle === "serving" ? (
                                <PauseCircle size={15} />
                              ) : (
                                <Play size={15} />
                              )}
                            </button>
                          </Tooltip>
                          <Menu position="bottom-end" shadow="md" width={170} withinPortal>
                            <Menu.Target>
                              <button
                                type="button"
                                className="bare-icon"
                                aria-label={t("upstreams.actionsFor", { id: node.config.id })}
                              >
                                <MoreHorizontal size={16} />
                              </button>
                            </Menu.Target>
                            <Menu.Dropdown>
                              <Menu.Item
                                leftSection={<ExternalLink size={13} />}
                                onClick={() => onSelect(node)}
                              >
                                {t("upstreams.viewDetails")}
                              </Menu.Item>
                              <Menu.Item
                                disabled={busy}
                                leftSection={<Edit3 size={13} />}
                                onClick={() => onEdit(node)}
                              >
                                {t("common.edit")}
                              </Menu.Item>
                              <Menu.Item
                                disabled={busy}
                                leftSection={
                                  node.runtime.lifecycle === "serving" ? (
                                    <PauseCircle size={13} />
                                  ) : (
                                    <Play size={13} />
                                  )
                                }
                                onClick={() => onToggleDrain(node)}
                              >
                                {node.runtime.lifecycle === "serving"
                                  ? t("upstreams.drain")
                                  : t("upstreams.resume")}
                              </Menu.Item>
                              <Menu.Divider />
                              <Menu.Item
                                disabled={busy}
                                color="red"
                                leftSection={<Trash2 size={13} />}
                                onClick={() => onDelete(node)}
                              >
                                {t("common.delete")}
                              </Menu.Item>
                            </Menu.Dropdown>
                          </Menu>
                        </div>
                      </td>
                    </tr>
                  );
                })}
              </tbody>
            </table>
          </div>
        )}
      </section>
      <footer className="table-footer">
        <span>
          {t("upstreams.showing", {
            from: visible.length ? (safePage - 1) * pageSize + 1 : 0,
            to: Math.min(safePage * pageSize, filtered.length),
            total: filtered.length,
          })}
        </span>
        {pages > 1 && <Pagination total={pages} value={safePage} onChange={setPage} size="xs" />}
      </footer>
    </div>
  );
}
