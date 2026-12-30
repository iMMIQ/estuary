import { type ReactNode, useEffect, useId, useMemo, useRef, useState } from "react";
import { useTranslation } from "../i18n";
import {
  axisTicks,
  chartPath,
  finiteMetric,
  formatAxisTime,
  metricNumber,
  nearestSample,
  niceCeiling,
  rangeBandPath,
} from "../metric-series";
import type { HistoryPoint } from "../types";
import { useSyncedChart } from "./SyncedChartContext";

export type ChartColor = "blue" | "green" | "amber" | "red" | "slate";

export interface SeriesLine {
  key: string;
  label: string;
  color: ChartColor;
  read: (point: HistoryPoint) => number | null;
  dashed?: boolean;
  emphasis?: boolean;
}

export interface SeriesBar {
  key: string;
  label: string;
  color: ChartColor;
  read: (point: HistoryPoint) => number;
}

export interface ReferenceLine {
  value: number | null | undefined;
  label: string;
  color: ChartColor;
}

export interface RangeBand {
  low: (point: HistoryPoint) => number | null;
  high: (point: HistoryPoint) => number | null;
  color?: ChartColor;
}

function useContainerWidth(initial = 480) {
  const box = useRef<HTMLDivElement>(null);
  const [width, setWidth] = useState(initial);

  useEffect(() => {
    if (!box.current) return;
    const observer = new ResizeObserver(([entry]) => {
      if (entry && entry.contentRect.width > 0) setWidth(entry.contentRect.width);
    });
    observer.observe(box.current);
    return () => observer.disconnect();
  }, []);

  return { box, width };
}

function useVisibleKeys(keys: string[]) {
  const [hidden, setHidden] = useState<Set<string>>(() => new Set());
  const toggle = (key: string) => {
    setHidden((previous) => {
      const next = new Set(previous);
      if (next.has(key)) {
        next.delete(key);
      } else {
        const visibleCount = keys.filter((item) => !next.has(item)).length;
        if (visibleCount > 1) next.add(key);
      }
      return next;
    });
  };
  return { hidden, toggle };
}

function xTickFractions(width: number, windowSeconds: number): number[] {
  const minWidthForFive = windowSeconds <= 300 ? 540 : 420;
  return width >= minWidthForFive ? [0, 0.25, 0.5, 0.75, 1] : [0, 0.5, 1];
}

export function TimeSeriesChart({
  chartId,
  title,
  subtitle,
  unit,
  points,
  windowSeconds,
  stepSeconds,
  endUnixMs,
  lines,
  band,
  references,
  isPercent = false,
  headerRight,
  footerNote,
}: {
  chartId: string;
  title: string;
  subtitle?: string;
  unit: string;
  points: HistoryPoint[];
  windowSeconds: number;
  stepSeconds: number;
  endUnixMs: number;
  lines: SeriesLine[];
  band?: RangeBand;
  references?: ReferenceLine[];
  isPercent?: boolean;
  headerRight?: ReactNode;
  footerNote?: ReactNode;
}) {
  const { t, locale } = useTranslation();
  const { box, width } = useContainerWidth();
  const id = useId();
  const synced = useSyncedChart();
  const { hidden, toggle } = useVisibleKeys(lines.map((line) => line.key));

  const activeLines = useMemo(() => lines.filter((line) => !hidden.has(line.key)), [lines, hidden]);
  const validRefs = useMemo(
    () => (references ?? []).filter((ref) => finiteMetric(ref.value)),
    [references],
  );

  const left = 48;
  const right = Math.max(left + 1, width - 12);
  const top = 14;
  const bottom = 146;
  const svgHeight = 172;
  const start = endUnixMs - windowSeconds * 1000;
  const end = endUnixMs;
  const maxGap = Math.max(stepSeconds * 2500, 2500);

  const values = [
    ...points.flatMap((point) => activeLines.map((line) => line.read(point)).filter(finiteMetric)),
    ...validRefs.map((ref) => ref.value as number),
  ];
  const peak = Math.max(0, ...values);
  const maximum = niceCeiling(peak, isPercent);
  const ticks = axisTicks(maximum, isPercent);

  const x = (time: number) => left + ((time - start) / Math.max(1, end - start)) * (right - left);
  const y = (value: number) =>
    bottom - (Math.min(maximum, Math.max(0, value)) / maximum) * (bottom - top);

  const selectedIndex =
    synced.inspectedAt === null || points.length === 0
      ? -1
      : nearestSample(points, synced.inspectedAt);
  const selectedPoint = selectedIndex >= 0 ? (points[selectedIndex] ?? null) : null;
  const selectedX = selectedPoint ? x(selectedPoint.at_unix_ms) : null;
  const isActiveChart = synced.activeChartId === chartId;
  const tooltipOnLeft = selectedX !== null && selectedX > width * 0.56;

  const inspectClientX = (clientX: number, rect: DOMRect) => {
    if (!points.length) return;
    const ratio = Math.max(
      0,
      Math.min(1, (clientX - rect.left - left) / Math.max(1, right - left)),
    );
    const target = start + ratio * (end - start);
    const nearest = points[nearestSample(points, target)];
    if (nearest) synced.inspect(chartId, nearest.at_unix_ms);
  };

  const stepSample = (delta: number) => {
    if (!points.length) return;
    const base = selectedIndex >= 0 ? selectedIndex : points.length - 1;
    const nextIdx = Math.max(0, Math.min(points.length - 1, base + delta));
    const point = points[nextIdx];
    if (point) synced.inspect(chartId, point.at_unix_ms);
  };

  const bandVisible = Boolean(band) && activeLines.length >= 2;

  return (
    <figure className="metric-trend">
      <div className="metric-trend-heading">
        <div className="metric-trend-title-wrap">
          <strong>{title}</strong>
          {subtitle && <small>{subtitle}</small>}
        </div>
        <div className="metric-trend-head-right">
          {headerRight}
          <span className="metric-trend-unit">{unit}</span>
        </div>
      </div>
      <div
        ref={box}
        className="metric-chart-stage"
        tabIndex={points.length > 1 ? 0 : -1}
        role="slider"
        aria-label={`${title} · ${t("metrics.inspect")}`}
        aria-valuemin={0}
        aria-valuemax={Math.max(0, points.length - 1)}
        aria-valuenow={selectedIndex >= 0 ? selectedIndex : Math.max(0, points.length - 1)}
        onPointerLeave={synced.clear}
        onBlur={synced.clear}
        onKeyDown={(event) => {
          if (event.key === "ArrowLeft") {
            event.preventDefault();
            stepSample(-1);
          } else if (event.key === "ArrowRight") {
            event.preventDefault();
            stepSample(1);
          } else if (event.key === "Home" && points[0]) {
            event.preventDefault();
            synced.inspect(chartId, points[0].at_unix_ms);
          } else if (event.key === "End" && points.length) {
            event.preventDefault();
            const last = points[points.length - 1];
            if (last) synced.inspect(chartId, last.at_unix_ms);
          } else if (event.key === "Escape") {
            synced.clear();
          }
        }}
      >
        <svg
          width="100%"
          height={svgHeight}
          viewBox={`0 0 ${width} ${svgHeight}`}
          role="img"
          aria-labelledby={id}
          onPointerMove={(event) =>
            inspectClientX(event.clientX, event.currentTarget.getBoundingClientRect())
          }
        >
          <title id={id}>{title}</title>
          {ticks.map((tick, index) => (
            <g key={tick}>
              <line
                className={`metric-grid-line${index === 0 ? " baseline" : ""}`}
                x1={left}
                x2={right}
                y1={y(tick)}
                y2={y(tick)}
              />
              <text className="metric-axis" x={left - 8} y={y(tick) + 3.5} textAnchor="end">
                {metricNumber(tick, locale)}
              </text>
            </g>
          ))}
          {xTickFractions(width, windowSeconds).map((fraction) => (
            <text
              key={fraction}
              className="metric-axis"
              x={left + (right - left) * fraction}
              y={svgHeight - 6}
              textAnchor={fraction === 0 ? "start" : fraction === 1 ? "end" : "middle"}
            >
              {formatAxisTime(start + (end - start) * fraction, locale, windowSeconds)}
            </text>
          ))}
          {validRefs.map((ref) => {
            const refY = y(ref.value as number);
            return (
              <g key={ref.label}>
                <line
                  className={`metric-ref-line chart-${ref.color}`}
                  x1={left}
                  x2={right}
                  y1={refY}
                  y2={refY}
                />
                <text
                  className={`metric-ref-label chart-${ref.color}`}
                  x={right - 2}
                  y={Math.max(top + 9, refY - 4)}
                  textAnchor="end"
                >
                  {ref.label}
                </text>
              </g>
            );
          })}
          {bandVisible && band && (
            <path
              className={`metric-band chart-${band.color ?? "blue"}`}
              d={rangeBandPath(points, band.low, band.high, x, y, maxGap)}
            />
          )}
          {activeLines.map((line) => (
            <path
              key={line.key}
              className={`metric-line chart-${line.color}${line.emphasis ? " emphasis" : ""}`}
              strokeDasharray={line.dashed ? "4 3" : undefined}
              d={chartPath(points, line.read, x, y, maxGap)}
            />
          ))}
          {selectedPoint && selectedX !== null && (
            <>
              <line className="metric-guide" x1={selectedX} x2={selectedX} y1={top} y2={bottom} />
              {activeLines.map((line) => {
                const value = line.read(selectedPoint);
                if (!finiteMetric(value)) return null;
                return (
                  <circle
                    key={`${line.key}-dot`}
                    className={`metric-dot chart-${line.color}`}
                    cx={selectedX}
                    cy={y(value)}
                    r={line.emphasis ? 4 : 3.5}
                  />
                );
              })}
            </>
          )}
          {points.length < 2 && (
            <text className="metric-axis" x={(left + right) / 2} y="82" textAnchor="middle">
              {t("metrics.collecting")}
            </text>
          )}
        </svg>
        {isActiveChart && selectedPoint && selectedX !== null && (
          <div
            className="metric-tooltip"
            style={
              tooltipOnLeft
                ? { right: `${Math.max(8, width - selectedX + 12)}px` }
                : {
                    left: `${Math.min(Math.max(left, selectedX + 12), Math.max(left, width - 175))}px`,
                  }
            }
          >
            <time dateTime={new Date(selectedPoint.at_unix_ms).toISOString()}>
              {new Date(selectedPoint.at_unix_ms).toLocaleTimeString(locale)}
            </time>
            {activeLines.map((line) => (
              <div className="metric-tooltip-row" key={line.key}>
                <span>
                  <i
                    className={`metric-swatch chart-${line.color}${line.dashed ? " dashed" : ""}`}
                  />
                  {line.label}
                </span>
                <strong>
                  {metricNumber(line.read(selectedPoint), locale)} {unit}
                </strong>
              </div>
            ))}
          </div>
        )}
      </div>
      <figcaption>
        <div className="metric-legend-items">
          {lines.map((line) => {
            const isHidden = hidden.has(line.key);
            const value = selectedPoint ? line.read(selectedPoint) : null;
            return (
              <button
                type="button"
                key={line.key}
                className={`metric-legend-btn${isHidden ? " muted" : ""}`}
                aria-pressed={!isHidden}
                onClick={() => toggle(line.key)}
              >
                <i className={`metric-swatch chart-${line.color}${line.dashed ? " dashed" : ""}`} />
                <span>{line.label}</span>
                {selectedPoint && !isHidden && (
                  <strong>
                    {metricNumber(value, locale)} {unit}
                  </strong>
                )}
              </button>
            );
          })}
        </div>
        {selectedPoint ? (
          <time dateTime={new Date(selectedPoint.at_unix_ms).toISOString()}>
            {new Date(selectedPoint.at_unix_ms).toLocaleTimeString(locale)}
          </time>
        ) : (
          footerNote
        )}
      </figcaption>
    </figure>
  );
}

export function ComboBarLineChart({
  chartId,
  title,
  subtitle,
  lineUnit,
  barUnit,
  points,
  windowSeconds,
  stepSeconds,
  endUnixMs,
  lines,
  bars,
  references,
}: {
  chartId: string;
  title: string;
  subtitle?: string;
  lineUnit: string;
  barUnit: string;
  points: HistoryPoint[];
  windowSeconds: number;
  stepSeconds: number;
  endUnixMs: number;
  lines: SeriesLine[];
  bars: SeriesBar[];
  references?: ReferenceLine[];
}) {
  const { t, locale } = useTranslation();
  const { box, width } = useContainerWidth();
  const id = useId();
  const synced = useSyncedChart();
  const allKeys = useMemo(
    () => [...lines.map((l) => l.key), ...bars.map((b) => b.key)],
    [lines, bars],
  );
  const { hidden, toggle } = useVisibleKeys(allKeys);

  const activeLines = useMemo(() => lines.filter((line) => !hidden.has(line.key)), [lines, hidden]);
  const activeBars = useMemo(() => bars.filter((bar) => !hidden.has(bar.key)), [bars, hidden]);
  const validRefs = useMemo(
    () => (references ?? []).filter((ref) => finiteMetric(ref.value)),
    [references],
  );

  const left = 48;
  const right = Math.max(left + 1, width - 12);
  const top = 14;
  const bottom = 146;
  const svgHeight = 172;
  const start = endUnixMs - windowSeconds * 1000;
  const end = endUnixMs;
  const maxGap = Math.max(stepSeconds * 2500, 2500);

  const lineValues = [
    ...points.flatMap((point) => activeLines.map((line) => line.read(point)).filter(finiteMetric)),
    ...validRefs.map((ref) => ref.value as number),
  ];
  const lineMax = niceCeiling(Math.max(0, ...lineValues), false);
  const ticks = axisTicks(lineMax, false);

  const barTotals = points.map((point) =>
    activeBars.reduce((sum, bar) => sum + Math.max(0, bar.read(point)), 0),
  );
  const barPeak = Math.max(0, ...barTotals);
  const barMax = barPeak > 0 ? niceCeiling(barPeak, false) : 1;
  const maxBarPixelHeight = (bottom - top) * 0.42;

  const x = (time: number) => left + ((time - start) / Math.max(1, end - start)) * (right - left);
  const y = (value: number) =>
    bottom - (Math.min(lineMax, Math.max(0, value)) / lineMax) * (bottom - top);
  const slotWidth = Math.max(2, Math.min(10, ((right - left) / Math.max(1, points.length)) * 0.65));

  const selectedIndex =
    synced.inspectedAt === null || points.length === 0
      ? -1
      : nearestSample(points, synced.inspectedAt);
  const selectedPoint = selectedIndex >= 0 ? (points[selectedIndex] ?? null) : null;
  const selectedX = selectedPoint ? x(selectedPoint.at_unix_ms) : null;
  const isActiveChart = synced.activeChartId === chartId;
  const tooltipOnLeft = selectedX !== null && selectedX > width * 0.56;

  const inspectClientX = (clientX: number, rect: DOMRect) => {
    if (!points.length) return;
    const ratio = Math.max(
      0,
      Math.min(1, (clientX - rect.left - left) / Math.max(1, right - left)),
    );
    const target = start + ratio * (end - start);
    const nearest = points[nearestSample(points, target)];
    if (nearest) synced.inspect(chartId, nearest.at_unix_ms);
  };

  const stepSample = (delta: number) => {
    if (!points.length) return;
    const base = selectedIndex >= 0 ? selectedIndex : points.length - 1;
    const nextIdx = Math.max(0, Math.min(points.length - 1, base + delta));
    const point = points[nextIdx];
    if (point) synced.inspect(chartId, point.at_unix_ms);
  };

  return (
    <figure className="metric-trend">
      <div className="metric-trend-heading">
        <div className="metric-trend-title-wrap">
          <strong>{title}</strong>
          {subtitle && <small>{subtitle}</small>}
        </div>
        <div className="metric-trend-head-right">
          <span className="metric-trend-unit">{lineUnit}</span>
        </div>
      </div>
      <div
        ref={box}
        className="metric-chart-stage"
        tabIndex={points.length > 1 ? 0 : -1}
        role="slider"
        aria-label={`${title} · ${t("metrics.inspect")}`}
        aria-valuemin={0}
        aria-valuemax={Math.max(0, points.length - 1)}
        aria-valuenow={selectedIndex >= 0 ? selectedIndex : Math.max(0, points.length - 1)}
        onPointerLeave={synced.clear}
        onBlur={synced.clear}
        onKeyDown={(event) => {
          if (event.key === "ArrowLeft") {
            event.preventDefault();
            stepSample(-1);
          } else if (event.key === "ArrowRight") {
            event.preventDefault();
            stepSample(1);
          } else if (event.key === "Home" && points[0]) {
            event.preventDefault();
            synced.inspect(chartId, points[0].at_unix_ms);
          } else if (event.key === "End" && points.length) {
            event.preventDefault();
            const last = points[points.length - 1];
            if (last) synced.inspect(chartId, last.at_unix_ms);
          } else if (event.key === "Escape") {
            synced.clear();
          }
        }}
      >
        <svg
          width="100%"
          height={svgHeight}
          viewBox={`0 0 ${width} ${svgHeight}`}
          role="img"
          aria-labelledby={id}
          onPointerMove={(event) =>
            inspectClientX(event.clientX, event.currentTarget.getBoundingClientRect())
          }
        >
          <title id={id}>{title}</title>
          {ticks.map((tick, index) => (
            <g key={tick}>
              <line
                className={`metric-grid-line${index === 0 ? " baseline" : ""}`}
                x1={left}
                x2={right}
                y1={y(tick)}
                y2={y(tick)}
              />
              <text className="metric-axis" x={left - 8} y={y(tick) + 3.5} textAnchor="end">
                {metricNumber(tick, locale)}
              </text>
            </g>
          ))}
          {xTickFractions(width, windowSeconds).map((fraction) => (
            <text
              key={fraction}
              className="metric-axis"
              x={left + (right - left) * fraction}
              y={svgHeight - 6}
              textAnchor={fraction === 0 ? "start" : fraction === 1 ? "end" : "middle"}
            >
              {formatAxisTime(start + (end - start) * fraction, locale, windowSeconds)}
            </text>
          ))}
          {validRefs.map((ref) => {
            const refY = y(ref.value as number);
            return (
              <g key={ref.label}>
                <line
                  className={`metric-ref-line chart-${ref.color}`}
                  x1={left}
                  x2={right}
                  y1={refY}
                  y2={refY}
                />
                <text
                  className={`metric-ref-label chart-${ref.color}`}
                  x={right - 2}
                  y={Math.max(top + 9, refY - 4)}
                  textAnchor="end"
                >
                  {ref.label}
                </text>
              </g>
            );
          })}
          {barPeak > 0 &&
            points.map((point) => {
              const px = x(point.at_unix_ms);
              if (px < left - slotWidth || px > right + slotWidth) return null;
              let offsetY = bottom;
              return (
                <g key={point.at_unix_ms}>
                  {activeBars.map((bar) => {
                    const value = Math.max(0, bar.read(point));
                    if (value <= 0) return null;
                    const height = Math.max(1.5, (value / barMax) * maxBarPixelHeight);
                    const topY = offsetY - height;
                    offsetY = topY;
                    return (
                      <rect
                        key={bar.key}
                        className={`metric-bar chart-${bar.color}`}
                        x={px - slotWidth / 2}
                        y={topY}
                        width={slotWidth}
                        height={height}
                        rx={1}
                      />
                    );
                  })}
                </g>
              );
            })}
          {activeLines.map((line) => (
            <path
              key={line.key}
              className={`metric-line chart-${line.color}${line.emphasis ? " emphasis" : ""}`}
              strokeDasharray={line.dashed ? "4 3" : undefined}
              d={chartPath(points, line.read, x, y, maxGap)}
            />
          ))}
          {selectedPoint && selectedX !== null && (
            <>
              <line className="metric-guide" x1={selectedX} x2={selectedX} y1={top} y2={bottom} />
              {activeLines.map((line) => {
                const value = line.read(selectedPoint);
                if (!finiteMetric(value)) return null;
                return (
                  <circle
                    key={`${line.key}-dot`}
                    className={`metric-dot chart-${line.color}`}
                    cx={selectedX}
                    cy={y(value)}
                    r={3.5}
                  />
                );
              })}
            </>
          )}
          {points.length < 2 && (
            <text className="metric-axis" x={(left + right) / 2} y="82" textAnchor="middle">
              {t("metrics.collecting")}
            </text>
          )}
        </svg>
        {isActiveChart && selectedPoint && selectedX !== null && (
          <div
            className="metric-tooltip"
            style={
              tooltipOnLeft
                ? { right: `${Math.max(8, width - selectedX + 12)}px` }
                : {
                    left: `${Math.min(Math.max(left, selectedX + 12), Math.max(left, width - 175))}px`,
                  }
            }
          >
            <time dateTime={new Date(selectedPoint.at_unix_ms).toISOString()}>
              {new Date(selectedPoint.at_unix_ms).toLocaleTimeString(locale)}
            </time>
            {activeLines.map((line) => (
              <div className="metric-tooltip-row" key={line.key}>
                <span>
                  <i
                    className={`metric-swatch chart-${line.color}${line.dashed ? " dashed" : ""}`}
                  />
                  {line.label}
                </span>
                <strong>
                  {metricNumber(line.read(selectedPoint), locale)} {lineUnit}
                </strong>
              </div>
            ))}
            {activeBars.map((bar) => (
              <div className="metric-tooltip-row" key={bar.key}>
                <span>
                  <i className={`metric-swatch bar chart-${bar.color}`} />
                  {bar.label}
                </span>
                <strong>
                  {metricNumber(bar.read(selectedPoint), locale)} {barUnit}
                </strong>
              </div>
            ))}
          </div>
        )}
      </div>
      <figcaption>
        <div className="metric-legend-items">
          {lines.map((line) => {
            const isHidden = hidden.has(line.key);
            return (
              <button
                type="button"
                key={line.key}
                className={`metric-legend-btn${isHidden ? " muted" : ""}`}
                aria-pressed={!isHidden}
                onClick={() => toggle(line.key)}
              >
                <i className={`metric-swatch chart-${line.color}${line.dashed ? " dashed" : ""}`} />
                <span>{line.label}</span>
                {selectedPoint && !isHidden && (
                  <strong>
                    {metricNumber(line.read(selectedPoint), locale)} {lineUnit}
                  </strong>
                )}
              </button>
            );
          })}
          {bars.map((bar) => {
            const isHidden = hidden.has(bar.key);
            return (
              <button
                type="button"
                key={bar.key}
                className={`metric-legend-btn${isHidden ? " muted" : ""}`}
                aria-pressed={!isHidden}
                onClick={() => toggle(bar.key)}
              >
                <i className={`metric-swatch bar chart-${bar.color}`} />
                <span>{bar.label}</span>
                {selectedPoint && !isHidden && (
                  <strong>
                    {metricNumber(bar.read(selectedPoint), locale)} {barUnit}
                  </strong>
                )}
              </button>
            );
          })}
        </div>
        {selectedPoint && (
          <time dateTime={new Date(selectedPoint.at_unix_ms).toISOString()}>
            {new Date(selectedPoint.at_unix_ms).toLocaleTimeString(locale)}
          </time>
        )}
      </figcaption>
    </figure>
  );
}

export interface BreakdownSegment {
  key: string;
  label: string;
  value: number;
  display: string;
  color: ChartColor;
  sub?: string;
}

export function StackedBreakdownBar({
  title,
  totalLabel,
  segments,
  emptyLabel,
  headerRight,
}: {
  title: string;
  totalLabel?: string;
  segments: BreakdownSegment[];
  emptyLabel: string;
  headerRight?: ReactNode;
}) {
  const total = segments.reduce((sum, seg) => sum + Math.max(0, seg.value), 0);

  return (
    <div className="breakdown-block">
      <div className="breakdown-head">
        <div className="breakdown-title-wrap">
          <strong>{title}</strong>
          {totalLabel && <span className="breakdown-total">{totalLabel}</span>}
        </div>
        {headerRight}
      </div>
      <div className="breakdown-track" role="img" aria-label={title}>
        {total > 0 ? (
          segments.map((seg) => {
            const pct = (Math.max(0, seg.value) / total) * 100;
            if (pct <= 0) return null;
            return (
              <div
                key={seg.key}
                className={`breakdown-segment chart-${seg.color}`}
                style={{ width: `${pct}%` }}
                title={`${seg.label}: ${seg.display} (${pct.toFixed(1)}%)`}
              />
            );
          })
        ) : (
          <div className="breakdown-empty">{emptyLabel}</div>
        )}
      </div>
      <div className="breakdown-legend">
        {segments.map((seg) => {
          const pct = total > 0 ? (Math.max(0, seg.value) / total) * 100 : null;
          return (
            <div className="breakdown-item" key={seg.key}>
              <span className="breakdown-item-label">
                <i className={`breakdown-dot chart-${seg.color}`} />
                {seg.label}
              </span>
              <span className="breakdown-item-values">
                <strong>{seg.display}</strong>
                {pct !== null && <small>{pct.toFixed(1)}%</small>}
                {seg.sub && <small>{seg.sub}</small>}
              </span>
            </div>
          );
        })}
      </div>
    </div>
  );
}

export function Sparkline({
  points,
  read,
  windowSeconds,
  stepSeconds,
  endUnixMs,
  color = "blue",
  isPercent = false,
  label,
}: {
  points: HistoryPoint[];
  read: (point: HistoryPoint) => number | null;
  windowSeconds: number;
  stepSeconds: number;
  endUnixMs: number;
  color?: ChartColor;
  isPercent?: boolean;
  label: string;
}) {
  const width = 92;
  const height = 26;
  const padY = 3;
  const start = endUnixMs - windowSeconds * 1000;
  const end = endUnixMs;
  const maxGap = Math.max(stepSeconds * 2500, 2500);
  const values = points.map(read).filter(finiteMetric);
  const peak = Math.max(0, ...values);
  const ceiling = niceCeiling(peak, isPercent);
  const x = (time: number) => ((time - start) / Math.max(1, end - start)) * (width - 6) + 3;
  const y = (value: number) =>
    height - padY - (Math.min(ceiling, Math.max(0, value)) / ceiling) * (height - padY * 2);

  const path = chartPath(points, read, x, y, maxGap);
  let lastValid: { x: number; y: number } | null = null;
  for (let i = points.length - 1; i >= 0; i -= 1) {
    const pt = points[i];
    const value = pt ? read(pt) : null;
    if (pt && finiteMetric(value)) {
      lastValid = { x: x(pt.at_unix_ms), y: y(value) };
      break;
    }
  }

  return (
    <svg
      className="metric-sparkline"
      width={width}
      height={height}
      viewBox={`0 0 ${width} ${height}`}
      role="img"
      aria-label={label}
    >
      {path ? (
        <>
          <path className={`metric-sparkline-path chart-${color}`} d={path} />
          {lastValid && (
            <circle
              className={`metric-dot chart-${color}`}
              cx={lastValid.x}
              cy={lastValid.y}
              r={2.5}
            />
          )}
        </>
      ) : (
        <line className="metric-grid-line" x1={2} x2={width - 2} y1={height / 2} y2={height / 2} />
      )}
    </svg>
  );
}
