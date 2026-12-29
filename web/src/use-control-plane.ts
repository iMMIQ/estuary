import { useCallback, useEffect, useRef, useState } from "react";
import * as api from "./api";
import { useTranslation } from "./i18n";
import type { GatewayStatus, NodeRecord, Observability } from "./types";

export function useControlPlane(metricsQuery = "scope=fleet&window=300") {
  const { t } = useTranslation();
  const [nodes, setNodes] = useState<NodeRecord[]>([]);
  const [status, setStatus] = useState<GatewayStatus | null>(null);
  const [loading, setLoading] = useState(true);
  const [refreshing, setRefreshing] = useState(false);
  const [connectionError, setConnectionError] = useState<string | null>(null);
  const [lastSync, setLastSync] = useState<number | null>(null);
  const [paused, setPaused] = useState(false);
  const [nodesStale, setNodesStale] = useState(false);
  const [statusStale, setStatusStale] = useState(false);
  const [nodesLoaded, setNodesLoaded] = useState(false);
  const [observability, setObservability] = useState<Observability | null>(null);
  const [metricsStale, setMetricsStale] = useState(false);
  const [metricsLoading, setMetricsLoading] = useState(false);

  const pending = useRef<AbortController | null>(null);
  const metricsPending = useRef<AbortController | null>(null);
  const metricsQueryRef = useRef(metricsQuery);
  const mountedMetricsRef = useRef(false);
  const pausedRef = useRef(paused);
  const failures = useRef(0);
  const nextPoll = useRef(0);

  metricsQueryRef.current = metricsQuery;
  pausedRef.current = paused;

  const refresh = useCallback(
    async (quiet = false) => {
      // Explicit refreshes must read changes made after an older request started.
      pending.current?.abort();
      metricsPending.current?.abort();
      metricsPending.current = null;
      const controller = new AbortController();
      pending.current = controller;
      if (!quiet) setRefreshing(true);
      const [nodeResult, statusResult, metricsResult] = await Promise.allSettled([
        api.listNodes(controller.signal),
        api.getStatus(controller.signal),
        api.getObservability(metricsQueryRef.current, controller.signal),
      ]);
      if (controller.signal.aborted) return;
      pending.current = null;
      if (nodeResult.status === "fulfilled") {
        setNodes(nodeResult.value);
        setNodesLoaded(true);
      }
      if (statusResult.status === "fulfilled") setStatus(statusResult.value);
      if (metricsResult.status === "fulfilled") setObservability(metricsResult.value);
      setMetricsStale(metricsResult.status === "rejected");
      setNodesStale(nodeResult.status === "rejected");
      setStatusStale(statusResult.status === "rejected");
      const failure =
        nodeResult.status === "rejected"
          ? nodeResult
          : statusResult.status === "rejected"
            ? statusResult
            : null;
      setConnectionError(
        failure
          ? failure.reason instanceof Error
            ? failure.reason.message
            : t("controlPlane.unavailable")
          : null,
      );
      if (!failure) setLastSync(Date.now());
      failures.current = failure ? failures.current + 1 : 0;
      nextPoll.current = failure
        ? Date.now() + Math.min(60000, 5000 * 2 ** Math.min(failures.current, 4))
        : 0;
      setLoading(false);
      setRefreshing(false);
      setMetricsLoading(false);
    },
    [t],
  );

  // Decoupled observability query: switching window/model/node refreshes only metrics
  // without tearing down SSE or refetching nodes/status.
  useEffect(() => {
    if (!mountedMetricsRef.current) {
      mountedMetricsRef.current = true;
      return;
    }
    metricsPending.current?.abort();
    const controller = new AbortController();
    metricsPending.current = controller;
    setMetricsLoading(true);
    void api
      .getObservability(metricsQuery, controller.signal)
      .then((value) => {
        if (controller.signal.aborted) return;
        metricsPending.current = null;
        setObservability(value);
        setMetricsStale(false);
        setMetricsLoading(false);
      })
      .catch(() => {
        if (controller.signal.aborted) return;
        metricsPending.current = null;
        setMetricsStale(true);
        setMetricsLoading(false);
      });
    return () => {
      controller.abort();
      if (metricsPending.current === controller) metricsPending.current = null;
    };
  }, [metricsQuery]);

  useEffect(() => {
    void refresh(true);
    const interval = window.setInterval(() => {
      // A slow response remains useful; polling must not supersede it.
      if (
        !pausedRef.current &&
        !pending.current &&
        document.visibilityState === "visible" &&
        Date.now() >= nextPoll.current
      )
        void refresh(true);
    }, 5000);
    const resume = () => {
      if (!pausedRef.current && document.visibilityState === "visible" && !pending.current)
        void refresh(true);
    };
    document.addEventListener("visibilitychange", resume);
    let events: EventSource | null = null;
    if (typeof EventSource !== "undefined") {
      try {
        events = new EventSource("/admin/api/events");
        let initialized = false;
        events.addEventListener("revision", () => {
          if (!initialized) {
            initialized = true;
            return;
          }
          if (!pausedRef.current && document.visibilityState === "visible") void refresh(true);
        });
      } catch {
        events = null;
      }
    }
    return () => {
      events?.close();
      document.removeEventListener("visibilitychange", resume);
      window.clearInterval(interval);
      pending.current?.abort();
      pending.current = null;
    };
  }, [refresh]);

  return {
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
  };
}
