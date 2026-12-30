import type { HistoryPoint } from "./types";

export function nearestSample(points: HistoryPoint[], time: number): number {
  let nearest = 0;
  points.forEach((point, index) => {
    if (Math.abs(point.at_unix_ms - time) < Math.abs((points[nearest]?.at_unix_ms ?? 0) - time))
      nearest = index;
  });
  return nearest;
}

export function finiteMetric(value: number | null | undefined): value is number {
  return value != null && Number.isFinite(value);
}

export function metricNumber(value: number | null | undefined, locale?: string): string {
  if (!finiteMetric(value)) return "—";
  if (value > 0 && value < 0.001) return "<0.001";
  return new Intl.NumberFormat(locale, {
    notation: "compact",
    maximumFractionDigits: Math.abs(value) < 1 ? 3 : 1,
  }).format(value);
}

export function metricPercent(value: number | null | undefined, locale?: string): string {
  if (!finiteMetric(value)) return "—";
  if (value > 0 && value < 0.00001) return "<0.001%";
  if (value < 1 && value > 0.99999) return ">99.999%";
  return new Intl.NumberFormat(locale, { style: "percent", maximumFractionDigits: 2 }).format(
    value,
  );
}

export function metricDuration(seconds: number | null | undefined, locale?: string): string {
  if (!finiteMetric(seconds)) return "—";
  const ms = seconds * 1000;
  if (ms >= 1000) {
    return `${metricNumber(seconds, locale)} s`;
  }
  return `${metricNumber(ms, locale)} ms`;
}

const NICE_STEPS = [1, 1.2, 1.5, 2, 2.5, 3, 4, 5, 6, 8, 10];

export function niceCeiling(peak: number, isPercent = false): number {
  if (isPercent) return 100;
  if (!Number.isFinite(peak) || peak <= 0) return 1;
  const padded = peak * 1.08;
  const magnitude = 10 ** Math.floor(Math.log10(padded));
  const normalized = padded / magnitude;
  const step = NICE_STEPS.find((candidate) => candidate >= normalized) ?? 10;
  return step * magnitude;
}

export function axisTicks(ceiling: number, isPercent = false): number[] {
  if (isPercent) return [0, 25, 50, 75, 100];
  return [0, ceiling * 0.25, ceiling * 0.5, ceiling * 0.75, ceiling];
}

export function formatAxisTime(
  unixMs: number,
  locale: string | undefined,
  windowSeconds: number,
): string {
  return new Date(unixMs).toLocaleTimeString(locale, {
    hour: "2-digit",
    minute: "2-digit",
    hour12: false,
    ...(windowSeconds <= 300 ? { second: "2-digit" } : {}),
  });
}

export function chartPath(
  points: HistoryPoint[],
  read: (point: HistoryPoint) => number | null,
  x: (time: number) => number,
  y: (value: number) => number,
  maxGap: number,
): string {
  let previous: number | null = null;
  return points
    .map((point) => {
      const value = read(point);
      if (!finiteMetric(value)) {
        previous = null;
        return "";
      }
      const command = previous === null || point.at_unix_ms - previous > maxGap ? "M" : "L";
      previous = point.at_unix_ms;
      return `${command}${x(point.at_unix_ms).toFixed(2)},${y(value).toFixed(2)}`;
    })
    .join(" ");
}

export function rangeBandPath(
  points: HistoryPoint[],
  readLow: (point: HistoryPoint) => number | null,
  readHigh: (point: HistoryPoint) => number | null,
  x: (time: number) => number,
  y: (value: number) => number,
  maxGap: number,
): string {
  const segments: Array<Array<{ px: number; lowY: number; highY: number }>> = [];
  let current: Array<{ px: number; lowY: number; highY: number }> = [];
  let previousTime: number | null = null;

  for (const point of points) {
    const low = readLow(point);
    const high = readHigh(point);
    if (!finiteMetric(low) || !finiteMetric(high)) {
      if (current.length >= 2) segments.push(current);
      current = [];
      previousTime = null;
      continue;
    }
    if (previousTime !== null && point.at_unix_ms - previousTime > maxGap) {
      if (current.length >= 2) segments.push(current);
      current = [];
    }
    const lo = Math.min(low, high);
    const hi = Math.max(low, high);
    current.push({ px: x(point.at_unix_ms), lowY: y(lo), highY: y(hi) });
    previousTime = point.at_unix_ms;
  }
  if (current.length >= 2) segments.push(current);

  return segments
    .map((segment) => {
      const upper = segment
        .map((pt, index) => `${index === 0 ? "M" : "L"}${pt.px.toFixed(2)},${pt.highY.toFixed(2)}`)
        .join(" ");
      const lower = [...segment]
        .reverse()
        .map((pt) => `L${pt.px.toFixed(2)},${pt.lowY.toFixed(2)}`)
        .join(" ");
      return `${upper} ${lower} Z`;
    })
    .join(" ");
}
