import {
  Button,
  Menu,
  Modal,
  Notification,
  useComputedColorScheme,
  useMantineColorScheme,
} from "@mantine/core";
import {
  AlertTriangle,
  Check,
  Languages,
  LayoutDashboard,
  LoaderCircle,
  MessagesSquare,
  Monitor,
  Moon,
  Plus,
  Search,
  Server,
  Sun,
  Trash2,
  Waves,
  X,
} from "lucide-react";
import { lazy, Suspense, useCallback, useEffect, useRef, useState } from "react";
import { needsAttention } from "./admin-metrics";
import * as api from "./api";
import { CommandPalette } from "./CommandPalette";
import { useTranslation } from "./i18n";
import type { EditorState } from "./NodeEditor";
import { createDraft, draftToConfig, recordToDraft, shouldClearApiKey } from "./node-config";
import { ObservabilityPanel } from "./Observability";
import { Overview } from "./Overview";
import {
  type DetailTab,
  type MainView,
  parseRoute,
  type RouteState,
  syncBrowserUrl,
} from "./router";
import type { NodeRecord } from "./types";
import { type NodeFilter, Upstreams } from "./Upstreams";
import { useControlPlane } from "./use-control-plane";

const NodeDetails = lazy(() =>
  import("./NodeDetails").then((module) => ({ default: module.NodeDetails })),
);

const NodeEditor = lazy(() =>
  import("./NodeEditor").then((module) => ({ default: module.NodeEditor })),
);

const SessionLogs = lazy(() =>
  import("./SessionLogs").then((module) => ({ default: module.SessionLogs })),
);

interface ToastState {
  tone: "success" | "error";
  message: string;
}

function LanguageSwitch({ compact = false }: { compact?: boolean }) {
  const { t, locale, setLocale } = useTranslation();
  return (
    <Menu position="bottom-end" shadow="md" width={160} withinPortal>
      <Menu.Target>
        <button
          type="button"
          className="sidebar-utility-btn"
          aria-label={t("language.label")}
          title={t("language.label")}
        >
          <Languages size={14} />
          {!compact && <span>{locale === "zh-CN" ? "中文" : "EN"}</span>}
        </button>
      </Menu.Target>
      <Menu.Dropdown>
        <Menu.Item
          rightSection={locale === "en" ? <Check size={13} /> : null}
          onClick={() => setLocale("en")}
        >
          {t("language.english")}
        </Menu.Item>
        <Menu.Item
          rightSection={locale === "zh-CN" ? <Check size={13} /> : null}
          onClick={() => setLocale("zh-CN")}
        >
          {t("language.chinese")}
        </Menu.Item>
      </Menu.Dropdown>
    </Menu>
  );
}

function ThemeSwitch() {
  const { t } = useTranslation();
  const { colorScheme, setColorScheme } = useMantineColorScheme();
  const computed = useComputedColorScheme("dark");
  const Icon = colorScheme === "auto" ? Monitor : computed === "dark" ? Moon : Sun;
  return (
    <Menu position="bottom-end" shadow="md" width={160} withinPortal>
      <Menu.Target>
        <button
          type="button"
          className="sidebar-utility-btn icon-only"
          aria-label={t("theme.label")}
          title={t("theme.label")}
        >
          <Icon size={14} />
        </button>
      </Menu.Target>
      <Menu.Dropdown>
        <Menu.Item
          leftSection={<Moon size={13} />}
          rightSection={colorScheme === "dark" ? <Check size={13} /> : null}
          onClick={() => setColorScheme("dark")}
        >
          {t("theme.dark")}
        </Menu.Item>
        <Menu.Item
          leftSection={<Sun size={13} />}
          rightSection={colorScheme === "light" ? <Check size={13} /> : null}
          onClick={() => setColorScheme("light")}
        >
          {t("theme.light")}
        </Menu.Item>
        <Menu.Item
          leftSection={<Monitor size={13} />}
          rightSection={colorScheme === "auto" ? <Check size={13} /> : null}
          onClick={() => setColorScheme("auto")}
        >
          {t("theme.auto")}
        </Menu.Item>
      </Menu.Dropdown>
    </Menu>
  );
}

function initialRoute(): RouteState {
  if (typeof window === "undefined") {
    return parseRoute("/admin/", "");
  }
  return parseRoute(window.location.pathname, window.location.search);
}

export default function App() {
  const { t, locale } = useTranslation();
  const { setColorScheme } = useMantineColorScheme();
  const computedColorScheme = useComputedColorScheme("dark");

  const [initial] = useState<RouteState>(initialRoute);
  const [view, setView] = useState<MainView>(initial.view);
  const [selectedNodeId, setSelectedNodeId] = useState<string | null>(
    initial.editorMode ? null : initial.selectedNodeId,
  );
  const [pendingEditNodeId, setPendingEditNodeId] = useState<string | null>(
    initial.editorMode === "edit" ? initial.selectedNodeId : null,
  );
  const [detailTab, setDetailTab] = useState<DetailTab>(initial.detailTab);
  const [logRequestId, setLogRequestId] = useState<string | null>(initial.logRequestId);
  const [metricsWindow, setMetricsWindow] = useState(initial.metricsWindow);
  const [metricsModel, setMetricsModel] = useState(initial.metricsModel);
  const [editor, setEditor] = useState<EditorState | null>(() =>
    initial.editorMode === "create"
      ? { mode: "create", draft: createDraft(), revision: null }
      : null,
  );
  const [editorDirty, setEditorDirty] = useState(false);
  const [pendingDiscardAction, setPendingDiscardAction] = useState<(() => void) | null>(null);
  const [conflict, setConflict] = useState<NodeRecord | null>(null);
  const [busy, setBusy] = useState(false);
  const [confirmDelete, setConfirmDelete] = useState<NodeRecord | null>(null);
  const [toast, setToast] = useState<ToastState | null>(null);
  const [query, setQuery] = useState("");
  const [filter, setFilter] = useState<NodeFilter>("all");
  const [paletteOpen, setPaletteOpen] = useState(false);

  const historyModeRef = useRef<"push" | "replace">("replace");

  const metricsQuery = new URLSearchParams({
    scope: selectedNodeId ? "node" : metricsModel ? "model" : "fleet",
    id: selectedNodeId ?? metricsModel,
    window: String(metricsWindow),
  }).toString();

  const {
    nodes,
    status,
    loading,
    refreshing,
    connectionError,
    lastSync,
    paused,
    setPaused,
    refresh,
    nodesStale,
    statusStale,
    nodesLoaded,
    observability,
    metricsStale,
    metricsLoading,
  } = useControlPlane(metricsQuery);

  const attentionCount = nodes.filter(needsAttention).length;

  useEffect(() => {
    document.documentElement.lang = locale;
    document.title = t("app.title");
  }, [locale, t]);

  useEffect(() => {
    document.documentElement.style.colorScheme = computedColorScheme;
    const meta = document.querySelector<HTMLMetaElement>('meta[name="theme-color"]');
    if (meta) meta.content = computedColorScheme === "dark" ? "#090c12" : "#f6f8fc";
  }, [computedColorScheme]);

  useEffect(() => {
    if (!toast) return;
    const timeout = window.setTimeout(() => setToast(null), 6000);
    return () => window.clearTimeout(timeout);
  }, [toast]);

  // Global Cmd/Ctrl+K command palette shortcut
  useEffect(() => {
    const onKeyDown = (event: KeyboardEvent) => {
      if ((event.metaKey || event.ctrlKey) && event.key.toLowerCase() === "k") {
        event.preventDefault();
        setPaletteOpen((open) => !open);
      }
    };
    window.addEventListener("keydown", onKeyDown);
    return () => window.removeEventListener("keydown", onKeyDown);
  }, []);

  // Sync URL with current application route state
  useEffect(() => {
    const currentRoute: RouteState = {
      view,
      selectedNodeId: editor?.mode === "edit" ? editor.draft.id : selectedNodeId,
      editorMode: editor ? editor.mode : null,
      detailTab,
      logRequestId,
      metricsWindow,
      metricsModel,
    };
    syncBrowserUrl(currentRoute, historyModeRef.current);
    historyModeRef.current = "push";
  }, [view, selectedNodeId, editor, detailTab, logRequestId, metricsWindow, metricsModel]);

  // Support browser back/forward navigation
  useEffect(() => {
    const onPopState = () => {
      const next = parseRoute(window.location.pathname, window.location.search);
      historyModeRef.current = "replace";
      setView(next.view);
      setDetailTab(next.detailTab);
      setLogRequestId(next.logRequestId);
      setMetricsWindow(next.metricsWindow);
      setMetricsModel(next.metricsModel);
      setConflict(null);
      setEditorDirty(false);
      if (next.editorMode === "create") {
        setSelectedNodeId(null);
        setPendingEditNodeId(null);
        setEditor({ mode: "create", draft: createDraft(), revision: null });
      } else if (next.editorMode === "edit" && next.selectedNodeId) {
        setSelectedNodeId(null);
        const match = nodes.find((node) => node.config.id === next.selectedNodeId);
        if (match) {
          setPendingEditNodeId(null);
          setEditor({ mode: "edit", draft: recordToDraft(match), revision: match.revision });
        } else {
          setEditor(null);
          setPendingEditNodeId(next.selectedNodeId);
        }
      } else {
        setEditor(null);
        setPendingEditNodeId(null);
        setSelectedNodeId(next.selectedNodeId);
      }
    };
    window.addEventListener("popstate", onPopState);
    return () => window.removeEventListener("popstate", onPopState);
  }, [nodes]);

  // Resolve deep-linked edit route once nodes load
  useEffect(() => {
    if (!pendingEditNodeId || !nodesLoaded) return;
    const match = nodes.find((node) => node.config.id === pendingEditNodeId);
    setPendingEditNodeId(null);
    if (match) {
      setEditor({ mode: "edit", draft: recordToDraft(match), revision: match.revision });
    } else {
      historyModeRef.current = "replace";
      setView("upstreams");
    }
  }, [nodes, nodesLoaded, pendingEditNodeId]);

  // biome-ignore lint/correctness/useExhaustiveDependencies: Reset scroll when the selected page changes.
  useEffect(() => {
    window.scrollTo(0, 0);
  }, [view, selectedNodeId, editor?.mode, logRequestId]);

  useEffect(() => {
    if (nodesLoaded && selectedNodeId && !nodes.some((node) => node.config.id === selectedNodeId)) {
      historyModeRef.current = "replace";
      setSelectedNodeId(null);
    }
  }, [nodes, nodesLoaded, selectedNodeId]);

  const selectedNode = nodes.find((node) => node.config.id === selectedNodeId) ?? null;

  const guardUnsaved = useCallback(
    (action: () => void) => {
      if (busy) return;
      if (editor && editorDirty) {
        setPendingDiscardAction(() => action);
        return;
      }
      action();
    },
    [busy, editor, editorDirty],
  );

  const clearEditorState = useCallback(() => {
    setEditor(null);
    setEditorDirty(false);
    setConflict(null);
    setPendingEditNodeId(null);
  }, []);

  const openAdd = useCallback(() => {
    guardUnsaved(() => {
      setConflict(null);
      setEditorDirty(false);
      setSelectedNodeId(null);
      setLogRequestId(null);
      setView("upstreams");
      setEditor({ mode: "create", draft: createDraft(), revision: null });
    });
  }, [guardUnsaved]);

  const openEdit = useCallback(
    (node: NodeRecord) => {
      guardUnsaved(() => {
        setConflict(null);
        setEditorDirty(false);
        setSelectedNodeId(null);
        setView("upstreams");
        setEditor({ mode: "edit", draft: recordToDraft(node), revision: node.revision });
      });
    },
    [guardUnsaved],
  );

  const changeView = useCallback(
    (next: MainView) => {
      guardUnsaved(() => {
        clearEditorState();
        setSelectedNodeId(null);
        if (next !== "logs") setLogRequestId(null);
        setView(next);
      });
    },
    [clearEditorState, guardUnsaved],
  );

  const openNodeById = useCallback(
    (nodeId: string, tab: DetailTab = "overview") => {
      guardUnsaved(() => {
        clearEditorState();
        setLogRequestId(null);
        setView("upstreams");
        setDetailTab(tab);
        setSelectedNodeId(nodeId);
      });
    },
    [clearEditorState, guardUnsaved],
  );

  const handleMetricsWindow = useCallback((nextWindow: number) => {
    historyModeRef.current = "replace";
    setMetricsWindow(nextWindow);
  }, []);

  const handleMetricsModel = useCallback((nextModel: string) => {
    historyModeRef.current = "replace";
    setMetricsModel(nextModel);
  }, []);

  const metricsPanel = (
    <ObservabilityPanel
      data={observability}
      stale={metricsStale}
      loading={metricsLoading}
      window={metricsWindow}
      onWindow={handleMetricsWindow}
      model={metricsModel}
      onModel={handleMetricsModel}
      nodeId={selectedNode?.config.id}
      nodeInstance={selectedNode?.runtime.instance_id}
    />
  );

  const save = async (state: EditorState) => {
    setBusy(true);
    try {
      const config = draftToConfig(state.draft);
      if (state.mode === "create") await api.createNode(config);
      else await api.updateNode(config, state.revision, shouldClearApiKey(state.draft));
      clearEditorState();
      setView("upstreams");
      setToast({
        tone: "success",
        message: state.mode === "create" ? t("toast.nodeAdded") : t("toast.nodeUpdated"),
      });
      await refresh(true);
    } catch (error) {
      setToast({
        tone: "error",
        message: error instanceof Error ? error.message : t("toast.operationFailed"),
      });
      if (error instanceof api.ApiError && error.code === "revision_conflict") {
        try {
          setConflict(await api.getNode(state.draft.id));
        } catch (readError) {
          setToast({
            tone: "error",
            message: readError instanceof Error ? readError.message : t("toast.operationFailed"),
          });
        }
        await refresh(true);
      }
    } finally {
      setBusy(false);
    }
  };

  const runAction = async (
    action: () => Promise<void>,
    options: { success?: string; fallbackError: string; lock?: boolean },
  ): Promise<boolean> => {
    if (options.lock) setBusy(true);
    try {
      await action();
      if (options.success) setToast({ tone: "success", message: options.success });
      await refresh(true);
      return true;
    } catch (error) {
      setToast({
        tone: "error",
        message: error instanceof Error ? error.message : options.fallbackError,
      });
      return false;
    } finally {
      if (options.lock) setBusy(false);
    }
  };

  const toggleDrain = (node: NodeRecord) => {
    const draining = node.runtime.lifecycle === "serving";
    return runAction(() => api.setDraining(node.config.id, draining).then(() => undefined), {
      success: draining ? t("toast.nodeDraining") : t("toast.nodeResumed"),
      fallbackError: t("toast.lifecycleFailed"),
      lock: true,
    });
  };

  const remove = async () => {
    if (!confirmDelete) return;
    await runAction(
      async () => {
        await api.deleteNode(confirmDelete.config.id, confirmDelete.revision);
        setConfirmDelete(null);
        setSelectedNodeId(null);
        setView("upstreams");
      },
      { success: t("toast.nodeDeleted"), fallbackError: t("toast.deleteFailed"), lock: true },
    );
  };

  const setIpLimit = (ip: string, limit: number) =>
    runAction(() => api.setIpLimit(ip, limit).then(() => undefined), {
      success: t("toast.ipLimitSaved"),
      fallbackError: t("toast.ipLimitFailed"),
    });

  const deleteIpLimit = async (ip: string) => {
    await runAction(() => api.deleteIpLimit(ip).then(() => undefined), {
      fallbackError: t("toast.ipLimitFailed"),
    });
  };

  const statusDotClass = connectionError ? "down" : paused ? "paused" : "live";

  return (
    <div className="app-shell">
      <aside className="desktop-sidebar">
        <div className="brand">
          <span className="brand-mark" aria-hidden="true">
            <Waves size={18} />
          </span>
          <strong>Estuary</strong>
          {status?.version && <span className="brand-tag">v{status.version}</span>}
        </div>
        <button
          type="button"
          className="command-trigger"
          aria-label={t("command.trigger")}
          onClick={() => setPaletteOpen(true)}
        >
          <Search size={13} />
          <span>{t("command.trigger")}</span>
          <kbd>⌘K</kbd>
        </button>
        <nav aria-label={t("nav.label")}>
          <button
            type="button"
            className={view === "overview" && !selectedNode && !editor ? "active" : ""}
            onClick={() => changeView("overview")}
          >
            <LayoutDashboard size={16} />
            <span>{t("nav.overview")}</span>
          </button>
          <button
            type="button"
            className={view === "upstreams" || selectedNode || editor ? "active" : ""}
            onClick={() => changeView("upstreams")}
          >
            <Server size={16} />
            <span>{t("nav.upstreams")}</span>
            {nodesLoaded && attentionCount > 0 && (
              <i className="nav-alert-dot" aria-hidden="true" />
            )}
          </button>
          <button
            type="button"
            className={view === "logs" && !selectedNode && !editor ? "active" : ""}
            onClick={() => changeView("logs")}
          >
            <MessagesSquare size={16} />
            <span>{t("nav.logs")}</span>
          </button>
        </nav>
        <div className="sidebar-footer">
          <div className="sidebar-controls">
            <LanguageSwitch />
            <ThemeSwitch />
          </div>
          <div className="system-status">
            <div className="system-status-indicator">
              <i className={`status-dot ${statusDotClass}`} />
              <strong>
                {loading
                  ? t("common.loading")
                  : connectionError
                    ? t("controlPlane.disconnected")
                    : paused
                      ? t("common.paused")
                      : t("controlPlane.connected")}
              </strong>
            </div>
          </div>
        </div>
      </aside>

      <div className="mobile-toolbar">
        <div className="brand">
          <span className="brand-mark" aria-hidden="true">
            <Waves size={16} />
          </span>
          <strong>Estuary</strong>
        </div>
        <div className="mobile-toolbar-actions">
          <button
            type="button"
            className="sidebar-utility-btn icon-only"
            aria-label={t("command.trigger")}
            onClick={() => setPaletteOpen(true)}
          >
            <Search size={14} />
          </button>
          <ThemeSwitch />
          <LanguageSwitch />
        </div>
      </div>

      <main className="main-content">
        {connectionError && (
          <div className="connection-banner" role="alert">
            <AlertTriangle size={16} />
            <span>
              <strong>{t("controlPlane.unavailable")}</strong>
              {t("controlPlane.stale", { error: connectionError })}
            </span>
            <Button variant="default" size="compact-sm" onClick={() => void refresh()}>
              {t("common.retry")}
            </Button>
          </div>
        )}
        {(nodesStale || statusStale) && (
          <div className="data-status data-status-global" role="status">
            <span>
              {t("data.stale")} · {t("data.partial")}
            </span>
          </div>
        )}
        <Suspense
          fallback={
            <div className="empty-state" role="status">
              <LoaderCircle className="spin" size={20} />
              {t("common.loading")}
            </div>
          }
        >
          {editor ? (
            <NodeEditor
              key={`${editor.mode}:${editor.draft.id}`}
              state={editor}
              busy={busy}
              conflict={conflict}
              onResolveConflict={() => setConflict(null)}
              onDirtyChange={setEditorDirty}
              onClose={() => guardUnsaved(clearEditorState)}
              onSave={save}
            />
          ) : selectedNode ? (
            <NodeDetails
              observabilityPanel={metricsPanel}
              node={selectedNode}
              tab={detailTab}
              onTabChange={(nextTab) => {
                historyModeRef.current = "replace";
                setDetailTab(nextTab);
              }}
              busy={busy}
              onClose={() => setSelectedNodeId(null)}
              onEdit={() => openEdit(selectedNode)}
              onToggleDrain={() => void toggleDrain(selectedNode)}
              onDelete={() => setConfirmDelete(selectedNode)}
            />
          ) : view === "logs" ? (
            <SessionLogs
              selectedId={logRequestId}
              onSelectId={setLogRequestId}
              onOpenNode={(nodeId) => openNodeById(nodeId)}
            />
          ) : view === "overview" ? (
            <Overview
              observabilityPanel={metricsPanel}
              loading={loading}
              nodesLoaded={nodesLoaded}
              status={status}
              nodes={nodes}
              lastSync={lastSync}
              refreshing={refreshing}
              paused={paused}
              onTogglePaused={() => setPaused((value) => !value)}
              onRefresh={() => void refresh()}
              onAdd={openAdd}
              onShowNodes={() => changeView("upstreams")}
              onFilterNodes={(nextFilter) => {
                setFilter(nextFilter);
                changeView("upstreams");
              }}
              onSelectNode={(node) => openNodeById(node.config.id)}
              onSetIpLimit={setIpLimit}
              onDeleteIpLimit={deleteIpLimit}
            />
          ) : (
            <Upstreams
              observabilityPanel={metricsPanel}
              metrics={observability?.nodes ?? []}
              nodes={nodes}
              busy={busy}
              loading={loading}
              query={query}
              filter={filter}
              lastSync={lastSync}
              refreshing={refreshing}
              onQuery={setQuery}
              onFilter={setFilter}
              onRefresh={() => void refresh()}
              onSelect={(node) => openNodeById(node.config.id)}
              onEdit={openEdit}
              onToggleDrain={(node) => void toggleDrain(node)}
              onDelete={setConfirmDelete}
              onAdd={openAdd}
            />
          )}
        </Suspense>
      </main>

      {!editor && !selectedNode && (
        <nav className="mobile-bottom-nav" aria-label={t("nav.label")}>
          <button
            type="button"
            className={view === "overview" ? "active" : ""}
            onClick={() => changeView("overview")}
          >
            <LayoutDashboard size={16} />
            {t("nav.overview")}
          </button>
          <button
            type="button"
            className={view === "upstreams" ? "active" : ""}
            onClick={() => changeView("upstreams")}
          >
            <Server size={16} />
            {t("nav.upstreams")}
          </button>
          <button
            type="button"
            className={view === "logs" ? "active" : ""}
            onClick={() => changeView("logs")}
          >
            <MessagesSquare size={16} />
            {t("nav.logs")}
          </button>
          <button type="button" onClick={openAdd}>
            <Plus size={16} />
            {t("nav.add")}
          </button>
        </nav>
      )}

      <CommandPalette
        opened={paletteOpen}
        onClose={() => setPaletteOpen(false)}
        nodes={nodes}
        paused={paused}
        onNavigate={changeView}
        onSelectNode={(nodeId) => openNodeById(nodeId)}
        onAddNode={openAdd}
        onRefresh={() => void refresh()}
        onTogglePaused={() => setPaused((value) => !value)}
        onSetColorScheme={setColorScheme}
      />

      <Modal
        opened={Boolean(pendingDiscardAction)}
        onClose={() => setPendingDiscardAction(null)}
        title={t("editor.discard")}
        centered
      >
        <div className="delete-dialog">
          <div className="delete-icon warn">
            <AlertTriangle size={18} />
          </div>
          <p>{t("editor.discardDescription")}</p>
          <div className="delete-dialog-actions">
            <Button variant="default" onClick={() => setPendingDiscardAction(null)}>
              {t("common.keepEditing")}
            </Button>
            <Button
              color="red"
              onClick={() => {
                const action = pendingDiscardAction;
                setPendingDiscardAction(null);
                action?.();
              }}
            >
              {t("common.discard")}
            </Button>
          </div>
        </div>
      </Modal>

      <Modal
        opened={Boolean(confirmDelete)}
        onClose={() => !busy && setConfirmDelete(null)}
        title={t("delete.title", { id: confirmDelete?.config.id ?? "node" })}
        centered
      >
        <div className="delete-dialog">
          <div className="delete-icon">
            <Trash2 size={18} />
          </div>
          <p>{t("delete.description")}</p>
          <div className="delete-dialog-actions">
            <Button variant="default" disabled={busy} onClick={() => setConfirmDelete(null)}>
              {t("common.cancel")}
            </Button>
            <Button
              color="red"
              disabled={busy}
              leftSection={
                busy ? <LoaderCircle className="spin" size={14} /> : <Trash2 size={14} />
              }
              onClick={() => void remove()}
            >
              {t("delete.node")}
            </Button>
          </div>
        </div>
      </Modal>

      {toast && (
        <Notification
          className="app-notification"
          color={toast.tone === "success" ? "green" : "red"}
          icon={toast.tone === "success" ? <Check size={15} /> : <X size={15} />}
          withCloseButton
          onClose={() => setToast(null)}
        >
          {toast.message}
        </Notification>
      )}
    </div>
  );
}
