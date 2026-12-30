import { describe, expect, test } from "bun:test";
import { formatRouteUrl, parseRoute } from "./router";

describe("router", () => {
  test("parses overview, metrics, and query filters with safe defaults", () => {
    expect(parseRoute("/admin/", "")).toEqual({
      view: "overview",
      selectedNodeId: null,
      editorMode: null,
      detailTab: "overview",
      logRequestId: null,
      metricsWindow: 300,
      metricsModel: "",
    });
    expect(parseRoute("/admin/metrics", "?window=3600&model=gpt-4o")).toMatchObject({
      view: "metrics",
      metricsWindow: 3600,
      metricsModel: "gpt-4o",
    });
    expect(
      formatRouteUrl({
        view: "metrics",
        selectedNodeId: null,
        editorMode: null,
        detailTab: "overview",
        logRequestId: null,
        metricsWindow: 3600,
        metricsModel: "gpt-4o",
      }),
    ).toBe("/admin/metrics?window=3600&model=gpt-4o");
    expect(parseRoute("/admin/", "?window=999")).toMatchObject({
      metricsWindow: 300,
    });
  });

  test("round-trips node detail, edit, create, and log detail routes", () => {
    const detail = parseRoute("/admin/upstreams/vllm%20a", "?tab=metrics&window=900");
    expect(detail).toMatchObject({
      view: "upstreams",
      selectedNodeId: "vllm a",
      editorMode: null,
      detailTab: "metrics",
      metricsWindow: 900,
    });
    expect(formatRouteUrl(detail)).toBe("/admin/upstreams/vllm%20a?tab=metrics&window=900");

    const edit = parseRoute("/admin/upstreams/node-1/edit", "");
    expect(edit).toMatchObject({
      view: "upstreams",
      selectedNodeId: "node-1",
      editorMode: "edit",
    });
    expect(formatRouteUrl(edit)).toBe("/admin/upstreams/node-1/edit");

    const create = parseRoute("/admin/upstreams/new", "");
    expect(create.editorMode).toBe("create");
    expect(formatRouteUrl(create)).toBe("/admin/upstreams/new");

    const log = parseRoute("/admin/logs/req-123", "");
    expect(log).toMatchObject({
      view: "logs",
      logRequestId: "req-123",
    });
    expect(formatRouteUrl(log)).toBe("/admin/logs/req-123");
  });
});
