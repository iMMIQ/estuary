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
  return new Intl.NumberFormat(locale, { style: "percent", maximumFractionDigits: 3 }).format(
    value,
  );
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

export function chartAreaPath(
  points: HistoryPoint[],
  read: (point: HistoryPoint) => number | null,
  x: (time: number) => number,
  y: (value: number) => number,
  baselineY: number,
  maxGap: number,
): string {
  const segments: { px: number; py: number }[][] = [];
  let current: { px: number; py: number }[] = [];
  let previousTime: number | null = null;

  for (const point of points) {
    const value = read(point);
    if (!finiteMetric(value)) {
      if (current.length >= 2) segments.push(current);
      current = [];
      previousTime = null;
      continue;
    }
    if (previousTime !== null && point.at_unix_ms - previousTime > maxGap) {
      if (current.length >= 2) segments.push(current);
      current = [];
    }
    current.push({ px: x(point.at_unix_ms), py: y(value) });
    previousTime = point.at_unix_ms;
  }
  if (current.length >= 2) segments.push(current);

  const base = baselineY.toFixed(2);
  return segments
    .map((segment) => {
      const first = segment[0];
      const last = segment[segment.length - 1];
      if (!first || !last) return "";
      const line = segment
        .map((pt, index) => `${index === 0 ? "M" : "L"}${pt.px.toFixed(2)},${pt.py.toFixed(2)}`)
        .join(" ");
      return `${line} L${last.px.toFixed(2)},${base} L${first.px.toFixed(2)},${base} Z`;
    })
    .join(" ");
}
