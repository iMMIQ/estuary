import { createContext, type ReactNode, useCallback, useContext, useMemo, useState } from "react";

interface SyncedChartState {
  inspectedAt: number | null;
  activeChartId: string | null;
  inspect: (chartId: string, time: number) => void;
  clear: () => void;
}

const SyncedChartContext = createContext<SyncedChartState>({
  inspectedAt: null,
  activeChartId: null,
  inspect: () => {},
  clear: () => {},
});

export function SyncedChartGroup({
  scopeKey,
  children,
}: {
  scopeKey: string;
  children: ReactNode;
}) {
  const [state, setState] = useState<{ key: string; time: number; chartId: string } | null>(null);

  const inspect = useCallback(
    (chartId: string, time: number) => {
      setState({ key: scopeKey, time, chartId });
    },
    [scopeKey],
  );

  const clear = useCallback(() => setState(null), []);

  const value = useMemo<SyncedChartState>(
    () => ({
      inspectedAt: state?.key === scopeKey ? state.time : null,
      activeChartId: state?.key === scopeKey ? state.chartId : null,
      inspect,
      clear,
    }),
    [state, scopeKey, inspect, clear],
  );

  return <SyncedChartContext.Provider value={value}>{children}</SyncedChartContext.Provider>;
}

export function useSyncedChart() {
  return useContext(SyncedChartContext);
}
