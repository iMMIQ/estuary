import { Alert, Badge, Button, Group, SegmentedControl, Select, Table } from "@mantine/core";
import { ArrowLeft, ChevronRight, ExternalLink, MessagesSquare, RefreshCw } from "lucide-react";
import { useEffect, useMemo, useState } from "react";
import * as api from "./api";
import type { LogStatus, RequestDetail, RequestPage, SessionSummary } from "./generated/config";
import { useTranslation } from "./i18n";
import { formatDurationUs, JsonHighlight, LatencyWaterfall, PayloadViewer } from "./log-viewer";
import { CopyButton, HelpTip, StatusBadge, TableSkeleton } from "./ui";

function tokens(usage: unknown, key: string): string | number {
  if (!usage || typeof usage !== "object") return "—";
  const value = (usage as Record<string, unknown>)[key];
  return typeof value === "number" ? value : "—";
}

export function SessionLogs({
  selectedId,
  onSelectId,
  onOpenNode,
}: {
  selectedId: string | null;
  onSelectId: (id: string | null) => void;
  onOpenNode: (nodeId: string) => void;
}) {
  const { t } = useTranslation();
  const [status, setStatus] = useState<LogStatus | null>(null);
  const [page, setPage] = useState<RequestPage>({ requests: [], next_cursor: null });
  const [sessions, setSessions] = useState<SessionSummary[]>([]);
  const [session, setSession] = useState<string | null>(null);
  const [cursor, setCursor] = useState<string | null>(null);
  const [days, setDays] = useState("7");
  const [outcomeFilter, setOutcomeFilter] = useState<"all" | "success" | "error">("all");
  // Cursor pages share a cutoff until the user starts a new query.
  const [since, setSince] = useState(() => Date.now() - Number(days) * 86400000);
  const [revision, setRevision] = useState(0);
  const [loading, setLoading] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const [detail, setDetail] = useState<RequestDetail | null>(null);
  const [expanded, setExpanded] = useState<string | null>(null);

  useEffect(() => {
    void revision;
    const controller = new AbortController();
    setLoading(true);
    setError(null);
    void (async () => {
      try {
        const health = await api.getLogStatus(controller.signal);
        if (controller.signal.aborted) return;
        setStatus(health);
        if (!health.enabled) {
          setPage({ requests: [], next_cursor: null });
          return;
        }
        const [requests, groups] = await Promise.all([
          api.listLogRequests(session, cursor, since, controller.signal),
          api.listLogSessions(since, controller.signal),
        ]);
        if (!controller.signal.aborted) {
          setPage(requests);
          setSessions(groups);
        }
      } catch (cause) {
        if (!controller.signal.aborted)
          setError(cause instanceof Error ? cause.message : String(cause));
      } finally {
        if (!controller.signal.aborted) setLoading(false);
      }
    })();
    return () => controller.abort();
  }, [session, cursor, since, revision]);

  useEffect(() => {
    setDetail(null);
    setExpanded(null);
    if (!selectedId) return;
    const controller = new AbortController();
    void api
      .getLogRequest(selectedId, controller.signal)
      .then((value) => {
        if (!controller.signal.aborted) setDetail(value);
      })
      .catch((cause: unknown) => {
        if (!controller.signal.aborted)
          setError(cause instanceof Error ? cause.message : String(cause));
      });
    return () => controller.abort();
  }, [selectedId]);

  const visibleRequests = useMemo(() => {
    if (outcomeFilter === "all") return page.requests;
    if (outcomeFilter === "success") {
      return page.requests.filter((item) => item.outcome === "success");
    }
    return page.requests.filter((item) => item.outcome !== "success");
  }, [outcomeFilter, page.requests]);

  if (selectedId) {
    return (
      <section className="session-logs">
        <button
          type="button"
          className="breadcrumb-button"
          onClick={() => {
            onSelectId(null);
            setError(null);
          }}
        >
          <ArrowLeft size={15} /> {t("common.back")}
        </button>

        {error && (
          <Alert color="red" mb="md">
            {error}
          </Alert>
        )}

        {!detail && !error && (
          <div className="dashboard-panel">
            <TableSkeleton rows={4} />
          </div>
        )}

        {detail && (
          <div className="log-section-stack">
            <header className="dashboard-panel log-detail-header">
              <Group justify="space-between" align="center" wrap="wrap" gap="sm">
                <Group gap="sm" wrap="wrap">
                  <h1>{t("logs.detail")}</h1>
                  <StatusBadge value={detail.request.outcome} />
                  {detail.request.model && (
                    <Badge variant="light" color="indigo">
                      {detail.request.model}
                    </Badge>
                  )}
                  <Badge variant="outline" color="gray">
                    {detail.request.protocol}
                  </Badge>
                </Group>
                <span className="mono tabular" style={{ color: "var(--muted)", fontSize: 12.5 }}>
                  {formatDurationUs(detail.request.timings_us.total)}
                </span>
              </Group>
              <div className="log-detail-id">
                <span>{detail.request.id}</span>
                <CopyButton value={detail.request.id} label={t("logs.copyId")} />
              </div>
              <div className="log-detail-meta">
                <span className="logs-stat-pill">
                  {t("logs.capture")}: <strong>{detail.request.capture_state}</strong>
                </span>
                <span className="logs-stat-pill">
                  {t("logs.delivery")}: <strong>{detail.request.delivery}</strong>
                </span>
                {detail.request.session_id && (
                  <span className="logs-stat-pill">
                    {t("logs.session")}: <strong>{detail.request.session_id}</strong>
                  </span>
                )}
              </div>
              {detail.request.error_class && (
                <Alert color="orange">
                  {detail.request.error_phase}: {detail.request.error_class}
                </Alert>
              )}
            </header>

            <section className="dashboard-panel">
              <div className="panel-header">
                <h2>{t("logs.timings")}</h2>
              </div>
              <div className="panel-body">
                <LatencyWaterfall timings={detail.request.timings_us} />
              </div>
            </section>

            <section className="dashboard-panel">
              <div className="panel-header">
                <h2>{t("logs.attempts")}</h2>
                <span className="summary-chip">{detail.request.attempts.length}</span>
              </div>
              <div className="panel-body">
                {detail.request.attempts.map((attempt) => (
                  <article className="log-attempt" key={attempt.number}>
                    <div className="log-attempt-header">
                      <div className="log-attempt-title">
                        <strong>
                          #{attempt.number} · {attempt.node} · {attempt.outcome}
                        </strong>
                        <StatusBadge value={attempt.outcome} />
                        <button
                          type="button"
                          className="log-node-link"
                          title={t("logs.openNode", { id: attempt.node })}
                          onClick={() => onOpenNode(attempt.node)}
                        >
                          <ExternalLink size={11} style={{ marginRight: 4, verticalAlign: -1 }} />
                          {attempt.node}
                        </button>
                      </div>
                      <span
                        className="mono tabular"
                        style={{ fontSize: 12, color: "var(--muted)" }}
                      >
                        HTTP {attempt.http_status ?? "—"} ·{" "}
                        {formatDurationUs(attempt.timings_us.total)}
                      </span>
                    </div>
                    <p className="log-attempt-meta">
                      {attempt.endpoint} · {attempt.model} · {attempt.adapter}
                      {attempt.error_class ? ` · ${attempt.error_class}` : ""}
                      {attempt.retry_reason ? ` · ${attempt.retry_reason}` : ""}
                    </p>
                    <LatencyWaterfall timings={attempt.timings_us} />
                    <details className="metrics-details" style={{ marginTop: 12, paddingTop: 8 }}>
                      <summary>
                        <span className="summary-lead">
                          <ChevronRight size={14} className="summary-chevron" />
                          {t("logs.routing")}
                        </span>
                      </summary>
                      <div style={{ marginTop: 8 }}>
                        <JsonHighlight value={attempt.route} />
                      </div>
                    </details>
                  </article>
                ))}
              </div>
            </section>

            <section className="dashboard-panel">
              <div className="panel-header">
                <div className="heading-with-help">
                  <h2>{t("logs.content")}</h2>
                  <HelpTip subject={t("logs.content")}>{t("logs.contentNote")}</HelpTip>
                </div>
                <span className="summary-chip">{detail.payloads.length}</span>
              </div>
              <div className="panel-body">
                {detail.payloads.length === 0 && (
                  <p style={{ color: "var(--muted)", fontSize: 13 }}>{t("logs.noContent")}</p>
                )}
                {detail.payloads.map((payload) => {
                  const key = `${payload.stage}:${payload.attempt}`;
                  const isOpen = expanded === key;
                  return (
                    <article className="log-payload" key={key}>
                      <div className="log-payload-head">
                        <span style={{ fontSize: 13, color: "var(--text-secondary)" }}>
                          <strong style={{ color: "var(--text)" }}>
                            {t(`logs.stage.${payload.stage}`, { defaultValue: payload.stage })}
                            {payload.attempt > 0 ? ` #${payload.attempt}` : ""}
                          </strong>{" "}
                          · {payload.state} ·{" "}
                          <span className="mono">{payload.bytes_seen.toLocaleString()} B</span>
                        </span>
                        <Button
                          variant="default"
                          size="compact-sm"
                          aria-expanded={isOpen}
                          onClick={() => setExpanded(isOpen ? null : key)}
                        >
                          {t(isOpen ? "logs.hide" : "logs.expand")}
                        </Button>
                      </div>
                      {isOpen && <PayloadViewer content={payload.content} />}
                    </article>
                  );
                })}
              </div>
            </section>

            {detail.request.events.length > 0 && (
              <section className="dashboard-panel">
                <div className="panel-header">
                  <h2>{t("logs.events")}</h2>
                  <span className="summary-chip">{detail.request.events.length}</span>
                </div>
                <div className="panel-body">
                  <ul className="log-events-timeline">
                    {detail.request.events.map((event) => (
                      <li key={`${event.kind}:${event.elapsed_us}`}>
                        <span>{event.kind}</span>
                        <strong>{formatDurationUs(event.elapsed_us)}</strong>
                      </li>
                    ))}
                  </ul>
                </div>
              </section>
            )}
          </div>
        )}
      </section>
    );
  }

  return (
    <section className="session-logs">
      <header className="page-title-row">
        <div>
          <h1>{t("logs.title")}</h1>
          <p className="page-title-subtitle">{t("logs.subtitle")}</p>
        </div>
        <Button
          variant="default"
          size="compact-sm"
          loading={loading}
          leftSection={<RefreshCw size={14} />}
          onClick={() => {
            setCursor(null);
            setSince(Date.now() - Number(days) * 86400000);
            setRevision((value) => value + 1);
          }}
        >
          {t("common.refresh")}
        </Button>
      </header>

      {error && (
        <Alert color="red" mb="md">
          {error}
        </Alert>
      )}
      {status && !status.enabled && <Alert>{t("logs.disabled")}</Alert>}

      {status?.enabled && (
        <>
          <div className="logs-status-strip" role="status">
            <StatusBadge
              value={status.available ? "ready" : "unhealthy"}
              label={t(status.available ? "logs.available" : "logs.unavailable")}
            />
            <span className="logs-stat-pill">
              {t("logs.committed")} <strong>{status.committed ?? 0}</strong>
            </span>
            <span className="logs-stat-pill">
              {t("logs.dropped")} <strong>{status.dropped ?? 0}</strong>
            </span>
            <span className="logs-stat-pill">
              {t("logs.truncated")} <strong>{status.truncated ?? 0}</strong>
            </span>
          </div>

          <div className="logs-filters">
            <div className="logs-filters-left">
              <Select
                size="xs"
                label={t("logs.session")}
                value={session ?? ""}
                data={[
                  { value: "", label: t("logs.allSessions") },
                  ...sessions.map((group) => ({
                    value: group.id,
                    label: `${group.id} (${group.requests})`,
                  })),
                ]}
                onChange={(value) => {
                  setSession(value || null);
                  setCursor(null);
                }}
                searchable
              />
              <Select
                size="xs"
                label={t("logs.range")}
                value={days}
                data={[
                  { value: "1", label: t("logs.days", { count: 1 }) },
                  { value: "7", label: t("logs.days", { count: 7 }) },
                  { value: "30", label: t("logs.days", { count: 30 }) },
                ]}
                onChange={(value) => {
                  const nextDays = value ?? "7";
                  setDays(nextDays);
                  setSince(Date.now() - Number(nextDays) * 86400000);
                  setCursor(null);
                }}
              />
            </div>
            <SegmentedControl
              size="xs"
              radius="sm"
              aria-label={t("logs.outcome")}
              value={outcomeFilter}
              onChange={(value) => setOutcomeFilter(value as "all" | "success" | "error")}
              data={[
                { value: "all", label: t("logs.outcomeAll") },
                { value: "success", label: t("logs.outcomeSuccess") },
                { value: "error", label: t("logs.outcomeError") },
              ]}
            />
          </div>

          <div className="log-table-wrap">
            {loading && page.requests.length === 0 ? (
              <TableSkeleton rows={5} />
            ) : visibleRequests.length === 0 ? (
              <div className="empty-state">
                <span className="empty-state-icon">
                  <MessagesSquare size={20} />
                </span>
                <span>{t("logs.empty")}</span>
              </div>
            ) : (
              <Table className="log-table" striped highlightOnHover>
                <Table.Thead>
                  <Table.Tr>
                    {(
                      [
                        "time",
                        "model",
                        "session",
                        "outcome",
                        "latency",
                        "tokens",
                        "detail",
                      ] as const
                    ).map((name) => (
                      <Table.Th key={name}>{t(`logs.${name}`)}</Table.Th>
                    ))}
                  </Table.Tr>
                </Table.Thead>
                <Table.Tbody>
                  {visibleRequests.map((item) => (
                    <Table.Tr
                      key={item.id}
                      onClick={() => {
                        onSelectId(item.id);
                        setError(null);
                      }}
                    >
                      <Table.Td className="mono">
                        {new Date(item.started_at_ms).toLocaleString()}
                      </Table.Td>
                      <Table.Td>
                        {item.model ?? "—"}
                        <small>{item.protocol}</small>
                      </Table.Td>
                      <Table.Td className="mono">{item.session_id ?? "—"}</Table.Td>
                      <Table.Td>
                        <StatusBadge value={item.outcome} label={item.outcome} />
                      </Table.Td>
                      <Table.Td className="mono">
                        {formatDurationUs(item.timings_us.total)}
                      </Table.Td>
                      <Table.Td className="mono">
                        {tokens(item.usage, "input_tokens")} / {tokens(item.usage, "output_tokens")}
                      </Table.Td>
                      <Table.Td onClick={(event) => event.stopPropagation()}>
                        <Button
                          variant="subtle"
                          size="compact-sm"
                          aria-label={`${t("logs.detail")} ${item.id}`}
                          onClick={() => {
                            onSelectId(item.id);
                            setError(null);
                          }}
                        >
                          {t("common.view")}
                        </Button>
                      </Table.Td>
                    </Table.Tr>
                  ))}
                </Table.Tbody>
              </Table>
            )}
          </div>

          <Group mt="md" justify="space-between">
            <Group gap="xs">
              <Button
                variant="default"
                size="compact-sm"
                disabled={!cursor}
                onClick={() => setCursor(null)}
              >
                {t("logs.firstPage")}
              </Button>
              <Button
                variant="default"
                size="compact-sm"
                disabled={!page.next_cursor || loading}
                onClick={() => setCursor(page.next_cursor)}
              >
                {t("common.next")}
              </Button>
            </Group>
          </Group>
        </>
      )}
    </section>
  );
}
