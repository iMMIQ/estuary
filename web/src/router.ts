export type MainView = "overview" | "metrics" | "upstreams" | "logs";
export type DetailTab = "overview" | "metrics" | "models";

export interface RouteState {
  view: MainView;
  selectedNodeId: string | null;
  editorMode: "create" | "edit" | null;
  detailTab: DetailTab;
  logRequestId: string | null;
  metricsWindow: number;
  metricsModel: string;
}

const VALID_WINDOWS = new Set([60, 300, 900, 3600]);
const VALID_TABS = new Set<DetailTab>(["overview", "metrics", "models"]);
const ADMIN_BASE = "/admin";

function stripAdminBase(pathname: string): string {
  if (pathname === ADMIN_BASE || pathname === `${ADMIN_BASE}/`) return "/";
  if (pathname.startsWith(`${ADMIN_BASE}/`)) return pathname.slice(ADMIN_BASE.length);
  return pathname || "/";
}

function safeDecode(segment: string): string {
  try {
    return decodeURIComponent(segment);
  } catch {
    return segment;
  }
}

export function parseRoute(pathname: string, search: string): RouteState {
  const params = new URLSearchParams(search);
  const rawWindow = Number(params.get("window"));
  const metricsWindow = VALID_WINDOWS.has(rawWindow) ? rawWindow : 300;
  const metricsModel = params.get("model") ?? "";
  const rawTab = params.get("tab") as DetailTab | null;
  const detailTab: DetailTab = rawTab && VALID_TABS.has(rawTab) ? rawTab : "overview";

  const segments = stripAdminBase(pathname)
    .split("/")
    .filter((segment) => segment.length > 0);

  if (segments[0] === "metrics") {
    return {
      view: "metrics",
      selectedNodeId: null,
      editorMode: null,
      detailTab: "overview",
      logRequestId: null,
      metricsWindow,
      metricsModel,
    };
  }

  if (segments[0] === "upstreams") {
    if (segments[1] === "new") {
      return {
        view: "upstreams",
        selectedNodeId: null,
        editorMode: "create",
        detailTab: "overview",
        logRequestId: null,
        metricsWindow,
        metricsModel,
      };
    }
    if (segments[1]) {
      const nodeId = safeDecode(segments[1]);
      if (segments[2] === "edit") {
        return {
          view: "upstreams",
          selectedNodeId: nodeId,
          editorMode: "edit",
          detailTab: "overview",
          logRequestId: null,
          metricsWindow,
          metricsModel,
        };
      }
      return {
        view: "upstreams",
        selectedNodeId: nodeId,
        editorMode: null,
        detailTab,
        logRequestId: null,
        metricsWindow,
        metricsModel,
      };
    }
    return {
      view: "upstreams",
      selectedNodeId: null,
      editorMode: null,
      detailTab: "overview",
      logRequestId: null,
      metricsWindow,
      metricsModel,
    };
  }

  if (segments[0] === "logs") {
    return {
      view: "logs",
      selectedNodeId: null,
      editorMode: null,
      detailTab: "overview",
      logRequestId: segments[1] ? safeDecode(segments[1]) : null,
      metricsWindow,
      metricsModel,
    };
  }

  return {
    view: "overview",
    selectedNodeId: null,
    editorMode: null,
    detailTab: "overview",
    logRequestId: null,
    metricsWindow,
    metricsModel,
  };
}

export function formatRouteUrl(route: RouteState): string {
  const params = new URLSearchParams();
  let path = `${ADMIN_BASE}/`;

  if (route.editorMode === "create") {
    path = `${ADMIN_BASE}/upstreams/new`;
  } else if (route.editorMode === "edit" && route.selectedNodeId) {
    path = `${ADMIN_BASE}/upstreams/${encodeURIComponent(route.selectedNodeId)}/edit`;
  } else if (route.selectedNodeId) {
    path = `${ADMIN_BASE}/upstreams/${encodeURIComponent(route.selectedNodeId)}`;
    if (route.detailTab !== "overview") params.set("tab", route.detailTab);
    if (route.metricsWindow !== 300) params.set("window", String(route.metricsWindow));
  } else if (route.view === "metrics") {
    path = `${ADMIN_BASE}/metrics`;
    if (route.metricsWindow !== 300) params.set("window", String(route.metricsWindow));
    if (route.metricsModel) params.set("model", route.metricsModel);
  } else if (route.view === "upstreams") {
    path = `${ADMIN_BASE}/upstreams`;
  } else if (route.view === "logs") {
    path = route.logRequestId
      ? `${ADMIN_BASE}/logs/${encodeURIComponent(route.logRequestId)}`
      : `${ADMIN_BASE}/logs`;
  } else {
    if (route.metricsWindow !== 300) params.set("window", String(route.metricsWindow));
  }

  const query = params.toString();
  return query ? `${path}?${query}` : path;
}

export function syncBrowserUrl(route: RouteState, mode: "push" | "replace" = "push"): void {
  if (typeof window === "undefined") return;
  const target = formatRouteUrl(route);
  const current = `${window.location.pathname}${window.location.search}`;
  if (current === target) return;
  if (mode === "replace") window.history.replaceState(null, "", target);
  else window.history.pushState(null, "", target);
}
