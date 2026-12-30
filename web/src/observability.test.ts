import { expect, test } from "bun:test";
import {
  axisTicks,
  chartPath,
  finiteMetric,
  metricDuration,
  metricNumber,
  metricPercent,
  niceCeiling,
  rangeBandPath,
} from "./metric-series";
import type { HistoryPoint } from "./types";

test("metric formatting preserves missing values, units, and genuine zero", () => {
  expect(metricNumber(null, "en")).toBe("—");
  expect(metricNumber(Number.NaN, "en")).toBe("—");
  expect(metricNumber(0, "en")).toBe("0");
  expect(metricNumber(0.017, "en")).toBe("0.017");
  expect(metricNumber(0.0001, "en")).toBe("<0.001");
  expect(metricPercent(0.0001, "en")).toBe("0.01%");
  expect(metricDuration(0.32, "en")).toBe("320 ms");
  expect(metricDuration(1.4, "en")).toBe("1.4 s");
  expect(metricDuration(12.5, "en")).toBe("12.5 s");
  expect(metricDuration(null, "en")).toBe("—");
  expect(finiteMetric(Number.POSITIVE_INFINITY)).toBe(false);
});

test("charts keep telemetry gaps instead of connecting or zero-filling them", () => {
  const points = [
    { at_unix_ms: 0, ttft_p95: 1 },
    { at_unix_ms: 5000, ttft_p95: 2 },
    { at_unix_ms: 10000, ttft_p95: null },
    { at_unix_ms: 15000, ttft_p95: 3 },
    { at_unix_ms: 50000, ttft_p95: 4 },
  ] as HistoryPoint[];
  expect(
    chartPath(
      points,
      (point) => point.ttft_p95,
      (x) => x,
      (y) => y,
      10000,
    ),
  ).toBe("M0.00,1.00 L5000.00,2.00  M15000.00,3.00 M50000.00,4.00");
});

test("rangeBandPath splits cleanly across missing points and time gaps", () => {
  const points = [
    { at_unix_ms: 0, latency: { ttft_p50: 1, ttft_p95: 3 } },
    { at_unix_ms: 5000, latency: { ttft_p50: 2, ttft_p95: 4 } },
    { at_unix_ms: 10000, latency: { ttft_p50: null, ttft_p95: 4 } },
    { at_unix_ms: 15000, latency: { ttft_p50: 1, ttft_p95: 2 } },
    { at_unix_ms: 20000, latency: { ttft_p50: 2, ttft_p95: 5 } },
  ] as unknown as HistoryPoint[];
  const path = rangeBandPath(
    points,
    (pt) => pt.latency.ttft_p50,
    (pt) => pt.latency.ttft_p95,
    (x) => x,
    (y) => y,
    10000,
  );
  expect(path).toBe(
    "M0.00,3.00 L5000.00,4.00 L5000.00,2.00 L0.00,1.00 Z M15000.00,2.00 L20000.00,5.00 L20000.00,2.00 L15000.00,1.00 Z",
  );
});

test("niceCeiling and axisTicks produce clean human-readable scales", () => {
  expect(niceCeiling(0)).toBe(1);
  expect(niceCeiling(42, true)).toBe(100);
  expect(niceCeiling(380)).toBe(500);
  expect(niceCeiling(330)).toBe(400);
  expect(niceCeiling(9)).toBe(10);
  expect(axisTicks(100, true)).toEqual([0, 25, 50, 75, 100]);
  expect(axisTicks(400, false)).toEqual([0, 100, 200, 300, 400]);
});
