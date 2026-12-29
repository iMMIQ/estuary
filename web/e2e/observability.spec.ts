import { expect, test } from "@playwright/test";
import { mockControlPlane, nodeConfig, record } from "./fixtures";
import { observabilityFixture } from "./observability-fixture";

test("shows smoothed rates, histories and model/window filters without layout overflow", async ({
  page,
}) => {
  await mockControlPlane(page, [record(nodeConfig("vllm-a"))]);
  await page.goto("/admin/");
  const panel = page.getByRole("region", { name: "Gateway observability" });
  await expect(panel).toBeVisible();
  await expect(panel.getByText("EWMA · 10 s half-life").first()).toBeHidden();
  await expect(panel.locator(".metric-trend")).toHaveCount(6);
  await page.screenshot({
    path: `test-results/observability-${test.info().project.name}.png`,
    fullPage: true,
  });
  await expect(panel.locator(".metric-line").first()).toHaveAttribute("d", /^M/);
  await panel.getByText("1m", { exact: true }).click();
  await panel.locator("summary").filter({ hasText: "Data quality & definitions" }).click();
  await expect(panel.getByText("Observed 60 s in this window")).toBeVisible();
  await panel.locator("summary").filter({ hasText: "Data quality & definitions" }).click();
  await panel.getByRole("button", { name: "About Output throughput", exact: true }).first().click();
  await expect(page.getByRole("dialog", { name: "About Output throughput" })).toContainText(
    "Counts reported usage",
  );
  await page.keyboard.press("Escape");
  await expect(page.getByRole("dialog")).toHaveCount(0);
  await panel.getByRole("button", { name: "gateway-chat", exact: true }).click();
  await expect(
    panel.getByRole("heading", { name: "Gateway observability · gateway-chat" }),
  ).toBeVisible();
  const chartSlider = panel.getByRole("slider").first();
  await chartSlider.focus();
  await chartSlider.press("ArrowLeft");
  await expect(panel.locator(".metric-guide").first()).toHaveAttribute("y2", "132");
  await expect(panel.locator(".metric-tooltip").first()).toBeVisible();
  await expect
    .poll(() => page.evaluate(() => document.documentElement.scrollWidth <= window.innerWidth))
    .toBe(true);
});

test("refresh failure retains statistics and a process restart replaces history", async ({
  page,
}) => {
  await mockControlPlane(page, [record(nodeConfig("vllm-a"))]);
  await page.goto("/admin/");
  const panel = page.getByRole("region", { name: "Gateway observability" });
  await expect(panel.locator(".metric-line").first()).toHaveAttribute("d", /^M/);
  await page.route("**/admin/api/observability**", (route) => route.abort());
  await page.getByRole("button", { name: "Refresh", exact: true }).click();
  await expect(panel.getByText(/These statistics are stale/)).toBeVisible();
  await expect(panel.locator(".metric-line").first()).toHaveAttribute("d", /^M/);
  await page.route("**/admin/api/observability**", (route) => {
    const data = observabilityFixture(["vllm-a"], ["gateway-chat"]);
    data.instance_id = "new-process";
    data.history = [];
    return route.fulfill({ json: data });
  });
  await page.getByRole("button", { name: "Refresh", exact: true }).click();
  await expect(panel.getByText(/These statistics are stale/)).toHaveCount(0);
  await expect(panel.locator(".metric-line").first()).toHaveAttribute("d", "");
});

test("node details request node statistics and render both languages", async ({ page }) => {
  await mockControlPlane(page, [record(nodeConfig("vllm-a"))]);
  await page.goto("/admin/");
  await page
    .locator("button:visible")
    .filter({ hasText: /^Upstreams$/ })
    .click();
  await page.getByText("vllm-a", { exact: true }).click();
  await page.getByRole("tab", { name: "Metrics", exact: true }).click();
  await expect(page.getByRole("heading", { name: "Gateway observability · vllm-a" })).toBeVisible();
  const panel = page.getByRole("region", { name: "Gateway observability" });
  await panel.locator("summary").filter({ hasText: "Engine history, cache and capacity" }).click();
  await panel.getByRole("button", { name: "About vLLM engine telemetry", exact: true }).click();
  await expect(page.getByRole("dialog", { name: "About vLLM engine telemetry" })).toContainText(
    "Includes traffic outside",
  );
  await page.keyboard.press("Escape");
  await page.getByRole("button", { name: "Language" }).first().click();
  await page.getByRole("menuitem", { name: "简体中文" }).click();
  await expect(page.getByRole("heading", { name: "网关运行指标 · vllm-a" })).toBeVisible();
});

test("node page refreshes live runtime stats and recovers when selected node is removed", async ({
  page,
}) => {
  const nodes = await mockControlPlane(page, [record(nodeConfig("vllm-a"))]);
  await page.goto("/admin/");
  await page
    .locator("button:visible")
    .filter({ hasText: /^Upstreams$/ })
    .click();
  const row = page.locator(".upstream-table tbody tr").first();
  await expect(row).toContainText("0 / 16");
  await expect(row).toContainText("62%");

  nodes[0].runtime.active = 6;
  nodes[0].runtime.available = 10;
  nodes[0].runtime.upstream_running = 5;
  nodes[0].runtime.upstream_waiting = 2;
  nodes[0].runtime.kv_cache_usage = 0.84;

  const refreshButton = page.getByRole("button", { name: "Refresh", exact: true });
  if (await refreshButton.isVisible()) {
    await refreshButton.click();
  } else {
    await page.evaluate(() => {
      document.dispatchEvent(new Event("visibilitychange"));
    });
  }
  await expect(row).toContainText("6 / 16");
  await expect(row).toContainText("5 / 2");
  await expect(row).toContainText("84%");

  await row.click();
  await page.getByRole("tab", { name: "Metrics", exact: true }).click();
  await expect(page.getByRole("heading", { name: "Gateway observability · vllm-a" })).toBeVisible();

  let lastObservabilityUrl = "";
  page.on("request", (request) => {
    if (request.url().includes("/admin/api/observability")) {
      lastObservabilityUrl = request.url();
    }
  });

  nodes.splice(0, 1);
  await page.evaluate(() => {
    document.dispatchEvent(new Event("visibilitychange"));
  });
  await expect(page.getByRole("heading", { name: "Upstreams", exact: true })).toBeVisible();
  await expect(page.getByText("No upstream nodes")).toBeVisible();
  await expect.poll(() => new URL(lastObservabilityUrl).searchParams.get("scope")).toBe("fleet");
});
