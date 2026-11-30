import { mkdir, readFile } from "node:fs/promises";
import path from "node:path";
import { expect, test } from "@playwright/test";

const PACKAGE_ID = "b4c8e5e2f7ed6ca8b07b";
const PACKAGE_ROOT = path.resolve(process.cwd(), "../data/runtime/dashboard-export", PACKAGE_ID);

async function mockOfficialAnalyticsPackage(
  page: import("@playwright/test").Page,
  partitionDelayMs = 0,
) {
  const manifest = JSON.parse(await readFile(path.join(PACKAGE_ROOT, "manifest.json"), "utf8")) as {
    package_id: string;
    artifacts: Record<string, unknown>;
  };
  const [summary, hourly, locations, integrity, errorDistributions] = await Promise.all(
    [
      "summary.json",
      "hourly.json",
      "locations.json",
      "integrity.json",
      "error-distributions.json",
    ].map(async (name) => JSON.parse(await readFile(path.join(PACKAGE_ROOT, name), "utf8"))),
  );
  const bootstrap = { manifest, summary, hourly, locations, integrity, errorDistributions };

  await page.route("**/api/analytics/bootstrap", (route) =>
    route.fulfill({
      status: 200,
      contentType: "application/json",
      body: JSON.stringify(bootstrap),
    }),
  );
  await page.route(`**/api/analytics/${PACKAGE_ID}/partitions/*.json`, async (route) => {
    if (partitionDelayMs > 0) {
      await new Promise((resolve) => setTimeout(resolve, partitionDelayMs));
    }
    const date = new URL(route.request().url()).pathname.split("/").at(-1) ?? "";
    const bytes = await readFile(path.join(PACKAGE_ROOT, "partitions", date));
    await route.fulfill({ status: 200, contentType: "application/json", body: bytes });
  });
}

async function captureVisual(page: import("@playwright/test").Page, name: string) {
  const directory = process.env.WEATHERSTREAM_SCREENSHOT_DIR;
  if (!directory) return;
  await mkdir(directory, { recursive: true });
  await page.screenshot({
    path: path.join(directory, `${name}.png`),
    animations: "disabled",
    fullPage: false,
  });
}

test("offers three map-first experiences backed by verified research data", async ({ page }) => {
  await page.setViewportSize({ width: 1440, height: 900 });
  await mockOfficialAnalyticsPackage(page);
  await page.goto("/", { waitUntil: "domcontentloaded" });

  const tabs = page.getByRole("tab");
  await expect(tabs).toHaveCount(3);
  await expect(tabs).toHaveText(["168 giờ", "Realtime", "Giám sát hệ thống"]);
  await expect(page.getByRole("heading", { name: "Khám phá 168 giờ đã đánh giá" })).toBeVisible();
  await expect(page.getByText("10,584 / 10,584")).toBeVisible();
  await expect(
    page.getByText("63 địa điểm dự báo theo địa giới hành chính trước năm 2025.", { exact: true }),
  ).toBeVisible();
  await expect(page.locator('[data-map-feature="true"]')).toHaveCount(63);
  await expect(page.locator(".ws-selected-temperature strong")).not.toHaveText("Đang nạp…", {
    timeout: 15_000,
  });
  await page.evaluate(() => window.scrollTo(0, 0));
  await captureVisual(page, "desktop-history-default");

  const hanoi = page.locator('[data-map-feature="true"][data-location-id="VN_HANOI"]');
  await hanoi.focus();
  await hanoi.press("Enter");
  await expect(hanoi).toHaveAttribute("aria-pressed", "true");
  await expect(page.locator("#ws-selected-title")).toHaveText("Hà Nội");
  await expect(page.locator(".ws-vietnam-map")).toHaveAttribute("data-map-zoom", "1.45");
  await expect(page.locator(".ws-selected-card .ws-selected-temperature strong")).not.toHaveText(
    "—",
    { timeout: 15_000 },
  );

  const search = page.getByRole("combobox", { name: "Tìm tỉnh, thành phố" });
  await search.fill("Đà Nẵng");
  await page.getByRole("option", { name: /Đà Nẵng/u }).click();
  await expect(page.locator("#ws-selected-title")).toHaveText("Đà Nẵng");
  await expect(page.locator(".ws-vietnam-map")).toHaveAttribute("data-map-zoom", "1.45");
  await page.evaluate(() => window.scrollTo(0, 0));
  await captureVisual(page, "desktop-history-selected");

  const targetTime = page.locator(".ws-timeline-time strong");
  const initialTarget = (await targetTime.textContent()) ?? "";
  await page.getByLabel("Giờ lịch sử").focus();
  await page.getByLabel("Giờ lịch sử").press("ArrowRight");
  await expect(targetTime).not.toHaveText(initialTarget);
  await expect(page.getByLabel("Giờ lịch sử")).toHaveAttribute("aria-valuetext", /mốc 2 trên 168/u);
  await page.getByLabel("Chọn ngày lịch sử").selectOption("2026-10-11");
  await expect(page.locator(".ws-timeline-time strong")).toContainText("ICT");
  await page.locator(".ws-timeline").scrollIntoViewIfNeeded();
  await captureVisual(page, "desktop-history-timeline");

  await page.getByText("So sánh độ chính xác theo giờ và địa điểm").click();
  await expect(page.getByRole("heading", { name: "So sánh theo địa điểm" })).toBeVisible();
  await page.getByRole("button", { name: /Xem thông tin kỹ thuật/u }).click();
  await expect(page.getByText("Provenance & kiểm tra dữ liệu")).toBeVisible();
  await expect(page.getByRole("dialog")).toBeVisible();
  await expect(page.getByText(PACKAGE_ID).first()).toBeVisible();
  await expect(page.getByRole("link", { name: "Manifest gói" })).toHaveAttribute(
    "href",
    `/api/analytics/${PACKAGE_ID}/manifest.json`,
  );
  await captureVisual(page, "desktop-technical-details");
  await page.getByRole("button", { name: "Ẩn thông tin" }).click();

  await page.getByRole("tab", { name: "Realtime" }).click();
  await expect(
    page.getByRole("heading", { name: "Thời tiết mới nhất trên toàn Việt Nam" }),
  ).toBeVisible();
  await expect(page.locator(".ws-inline-state")).toHaveCount(0, { timeout: 15_000 });
  await expect(page.getByText(/dự báo nhiệt độ T\+2h.*không phải phép đo/u)).toBeVisible();
  await expect(page.locator('[data-map-feature="true"]')).toHaveCount(63);
  await expect(page.locator("#ws-live-selected-title")).toHaveText("Đà Nẵng");
  await expect(page.getByText(/Độ ẩm|Lượng mưa|Tốc độ gió/u)).toHaveCount(0);
  await expect(page.locator(".ws-live-evidence")).toBeVisible();
  await page.evaluate(() => window.scrollTo(0, 0));
  await captureVisual(page, "desktop-realtime");

  const monitoringResponsePromise = page.waitForResponse((response) =>
    response.url().endsWith("/api/monitoring"),
  );
  await page.getByRole("tab", { name: "Giám sát hệ thống" }).click();
  const monitoringResponse = await monitoringResponsePromise;
  expect(monitoringResponse.ok()).toBe(true);
  const monitoringBody = (await monitoringResponse.json()) as {
    pipeline: { state: "HEALTHY" | "DEGRADED" | "UNKNOWN" };
  };
  const pipelineLabel = {
    HEALTHY: "Hoạt động theo telemetry",
    DEGRADED: "Có dấu hiệu suy giảm",
    UNKNOWN: "Chưa đủ bằng chứng",
  }[monitoringBody.pipeline.state];
  await expect(page.getByRole("heading", { name: "Giám sát hệ thống" })).toBeVisible();
  await expect(page.locator(".ws-inline-state")).toHaveCount(0, { timeout: 15_000 });
  await expect(page.getByText("SỨC KHỎE HỆ THỐNG", { exact: true })).toBeVisible();
  await expect(page.locator(".ws-status-hero").first()).toContainText(pipelineLabel);
  await expect(page.getByText("Độ mới dữ liệu", { exact: true })).toBeVisible();
  await expect(page.locator(".ws-pipeline-flow > li")).toHaveCount(5);
  await expect(
    page.getByText(/MONITOR_READ_API_TOKEN|Access protection|Xác thực để tiếp tục/u),
  ).toHaveCount(0);
  const visibleText = (await page.locator("body").textContent()) ?? "";
  expect(visibleText).not.toMatch(/Authorization:\s*Bearer|127\.0\.0\.1|R2_SECRET_ACCESS_KEY/u);
  await page.evaluate(() => window.scrollTo(0, 0));
  await captureVisual(page, "desktop-monitoring");
  await page.locator(".ws-pipeline").scrollIntoViewIfNeeded();
  await captureVisual(page, "desktop-monitoring-flow");
});

test("keeps all three experiences usable without horizontal overflow on mobile", async ({
  page,
}) => {
  await page.setViewportSize({ width: 390, height: 844 });
  await mockOfficialAnalyticsPackage(page);
  await page.goto("/", { waitUntil: "domcontentloaded" });
  await expect(page.getByRole("tab")).toHaveCount(3);
  await expect(page.getByRole("heading", { name: "Khám phá 168 giờ đã đánh giá" })).toBeVisible();

  for (const tabName of ["168 giờ", "Realtime", "Giám sát hệ thống"]) {
    await page.getByRole("tab", { name: tabName }).click();
    await expect(page.getByRole("tabpanel")).toBeVisible();
    await expect(page.locator(".ws-inline-state")).toHaveCount(0, { timeout: 15_000 });
    const overflow = await page.evaluate(
      () => document.documentElement.scrollWidth > document.documentElement.clientWidth,
    );
    expect(overflow, `horizontal overflow in ${tabName}`).toBe(false);
    if (tabName !== "Giám sát hệ thống") {
      await expect(page.locator('[data-map-feature="true"]')).toHaveCount(63);
      const mapBox = await page.locator(".ws-map-layout").boundingBox();
      const metricsBox = await page
        .locator(tabName === "168 giờ" ? ".ws-history-proof" : ".ws-live-evidence")
        .boundingBox();
      expect(mapBox).not.toBeNull();
      expect(metricsBox).not.toBeNull();
      expect(mapBox?.y).toBeLessThan(metricsBox?.y ?? Number.POSITIVE_INFINITY);
    }
    await page.evaluate(() => window.scrollTo(0, 0));
    await captureVisual(
      page,
      `mobile-${tabName === "168 giờ" ? "history" : tabName === "Realtime" ? "realtime" : "monitoring"}`,
    );
  }

  await page.getByRole("tab", { name: "168 giờ" }).click();
  await page.locator(".ws-timeline").scrollIntoViewIfNeeded();
  await captureVisual(page, "mobile-history-timeline");
  await page.getByRole("tab", { name: "Realtime" }).click();
  await page.locator(".ws-live-selected").scrollIntoViewIfNeeded();
  await captureVisual(page, "mobile-realtime-selected");
  await page.getByRole("tab", { name: "Giám sát hệ thống" }).click();
  await page.locator(".ws-pipeline").scrollIntoViewIfNeeded();
  await captureVisual(page, "mobile-monitoring-flow");

  await page.getByRole("button", { name: /Xem thông tin kỹ thuật/u }).click();
  await expect(page.getByText("Provenance & kiểm tra dữ liệu")).toBeVisible();
  await captureVisual(page, "mobile-technical-details");
});

test("keeps historical results explicitly loading until verified rows arrive", async ({ page }) => {
  await page.setViewportSize({ width: 1440, height: 900 });
  await mockOfficialAnalyticsPackage(page, 1200);
  await page.goto("/", { waitUntil: "domcontentloaded" });
  await expect(page.locator(".ws-selected-temperature strong")).toHaveText("Đang nạp…");
  await expect(page.getByText("Đang đọc các giờ đã xác minh…")).toBeVisible();
  await expect(page.locator(".ws-selected-temperature strong")).not.toHaveText("—", {
    timeout: 5_000,
  });
  await expect(page.locator(".ws-selected-temperature strong")).not.toHaveText("Đang nạp…", {
    timeout: 15_000,
  });
  await expect(page.locator(".ws-selected-temperature strong")).toHaveText(/^\d+\.\d °C$/u);
});

test("shows unavailable live source as unavailable without inventing forecasts", async ({
  page,
}) => {
  await mockOfficialAnalyticsPackage(page);
  await page.route("**/api/live-weather", (route) =>
    route.fulfill({
      status: 503,
      contentType: "application/json",
      body: JSON.stringify({
        state: "UNAVAILABLE",
        source_mode: "R2",
        received_at_utc: "2026-11-29T00:00:00.000Z",
        reason: "SNAPSHOT_NOT_PUBLISHED",
      }),
    }),
  );
  await page.goto("/", { waitUntil: "domcontentloaded" });
  await page.getByRole("tab", { name: "Realtime" }).click();
  await expect(
    page.getByRole("heading", { name: "Thời tiết mới nhất trên toàn Việt Nam" }),
  ).toBeVisible();
  await expect(page.getByText("Chưa có snapshot live khả dụng")).toBeVisible();
  await expect(page.locator(".ws-live-selected .ws-selected-temperature")).toHaveCount(0);
  await expect(
    page.getByText("Không có forecast đã xác minh cho địa điểm này trong snapshot hiện tại."),
  ).toBeVisible();
});

test("shows stale source freshness without claiming the pipeline stopped", async ({ page }) => {
  await mockOfficialAnalyticsPackage(page);
  await page.route("**/api/live-weather", async (route) => {
    const response = await route.fetch();
    const envelope = (await response.json()) as {
      state: string;
      freshness: { max_age_seconds: number; source_age_seconds: number | null };
    };
    expect(response.ok()).toBe(true);
    envelope.state = "STALE";
    envelope.freshness.source_age_seconds = envelope.freshness.max_age_seconds + 3600;
    await route.fulfill({ response, body: JSON.stringify(envelope) });
  });

  await page.setViewportSize({ width: 1440, height: 900 });
  await page.goto("/", { waitUntil: "domcontentloaded" });
  await page.getByRole("tab", { name: "Realtime" }).click();
  await expect(page.locator(".ws-alert-banner strong")).toHaveText("Dữ liệu đang chậm cập nhật");
  await expect(page.getByText(/không tự kết luận pipeline bị dừng/u)).toBeVisible();
  await expect(page.locator(".ws-live-selected .ws-selected-temperature strong")).toBeVisible();
  await page.evaluate(() => window.scrollTo(0, 0));
  await captureVisual(page, "desktop-realtime-stale");
});

test("keeps chart hover stable while province and timeline data change", async ({ page }) => {
  const pageErrors: string[] = [];
  const consoleWarnings: string[] = [];
  page.on("pageerror", (error) => pageErrors.push(error.stack ?? error.message));
  page.on("console", (message) => {
    if (message.type() === "warning" || message.type() === "error") {
      consoleWarnings.push(message.text());
    }
  });

  await page.setViewportSize({ width: 1440, height: 2600 });
  await mockOfficialAnalyticsPackage(page);
  await page.goto("/", { waitUntil: "domcontentloaded" });
  await expect(page.locator('[data-map-feature="true"]')).toHaveCount(63);

  const chartSection = page.locator(".ws-chart-section");
  await chartSection.scrollIntoViewIfNeeded();
  const timelineChart = page.locator(".ws-chart-box canvas").first();
  await expect(timelineChart).toBeVisible({ timeout: 15_000 });

  const hoverChart = async (chart: import("@playwright/test").Locator) => {
    const bounds = await chart.boundingBox();
    expect(bounds).not.toBeNull();
    if (!bounds) return;
    for (const yRatio of [0.3, 0.5, 0.7]) {
      for (let step = 0; step <= 16; step += 1) {
        const x = bounds.x + 48 + ((bounds.width - 96) * step) / 16;
        const y = bounds.y + bounds.height * yRatio;
        await page.mouse.move(x, y);
      }
    }
  };

  await hoverChart(timelineChart);

  const chartBounds = await timelineChart.boundingBox();
  const mapBounds = await page.locator(".ws-vietnam-map").first().boundingBox();
  expect(chartBounds).not.toBeNull();
  expect(mapBounds).not.toBeNull();
  expect(mapBounds?.y).toBeGreaterThanOrEqual(0);
  expect((mapBounds?.y ?? 0) + (mapBounds?.height ?? 0)).toBeLessThan(2600);
  const provinceIds = await page.locator('[data-map-feature="true"]').evaluateAll((features) =>
    features
      .map((feature) => feature.getAttribute("data-location-id"))
      .filter((locationId): locationId is string => locationId !== null)
      .slice(0, 12),
  );
  for (const [index, locationId] of provinceIds.entries()) {
    await page.locator(`[data-map-feature="true"][data-location-id="${locationId}"]`).focus();
    await page.keyboard.press("Enter");
    if (chartBounds) {
      await page.mouse.move(chartBounds.x + 80 + (index % 5) * 25, chartBounds.y + 130);
    }
  }

  const slider = page.getByLabel("Giờ lịch sử");
  await slider.press("ArrowRight");
  await slider.press("End");
  await slider.press("Home");

  const hanoi = page.locator('[data-map-feature="true"][data-location-id="VN_HANOI"]');
  await hanoi.focus();
  await hanoi.press("Enter");
  await expect(page.locator("#ws-selected-title")).toHaveText("Hà Nội");
  await chartSection.scrollIntoViewIfNeeded();
  await expect(timelineChart).toBeVisible();
  await hoverChart(timelineChart);

  const comparison = page.locator(".ws-model-details");
  const summary = comparison.locator(":scope > summary");
  await summary.click();
  const comparisonGrid = page.locator(".ws-comparison-grid");
  await comparisonGrid.scrollIntoViewIfNeeded();
  const comparisonCharts = comparisonGrid.locator("canvas");
  await expect(comparisonCharts).toHaveCount(2, { timeout: 15_000 });
  for (const chart of await comparisonCharts.all()) await hoverChart(chart);

  for (let cycle = 0; cycle < 3; cycle += 1) {
    await summary.click();
    await expect(comparisonGrid).toBeHidden();
    await summary.click();
    await comparisonGrid.scrollIntoViewIfNeeded();
    await expect(comparisonGrid.locator("canvas")).toHaveCount(2, { timeout: 15_000 });
  }

  await page.setViewportSize({ width: 390, height: 844 });
  await comparisonGrid.scrollIntoViewIfNeeded();
  for (const chart of await comparisonGrid.locator("canvas").all()) await hoverChart(chart);

  await page.getByRole("tab", { name: "Realtime" }).click();
  await expect(page.getByRole("tabpanel")).toBeVisible();
  await page.getByRole("tab", { name: "168 giờ" }).click();
  await expect(page.getByRole("tabpanel")).toBeVisible();

  expect(pageErrors, "unexpected uncaught browser exceptions").toEqual([]);
  expect(
    consoleWarnings.filter((message) =>
      /Unable to preventDefault inside passive event listener invocation/u.test(message),
    ),
    "passive wheel listener warnings",
  ).toEqual([]);
  expect(consoleWarnings, "unexpected browser console warnings/errors").toEqual([]);
});

test("ignores a lazy chart import that completes after switching tabs", async ({ page }) => {
  const pageErrors: string[] = [];
  const delayedChunks: string[] = [];
  let chunkRequestObserved = false;
  page.on("pageerror", (error) => pageErrors.push(error.stack ?? error.message));
  await page.setViewportSize({ width: 1440, height: 900 });
  await mockOfficialAnalyticsPackage(page);
  await page.goto("/", { waitUntil: "domcontentloaded" });
  await expect(page.getByRole("tab", { name: "168 giờ" })).toBeVisible();

  await page.route("**/_next/static/chunks/**", async (route) => {
    if (route.request().resourceType() === "script") {
      delayedChunks.push(route.request().url());
      chunkRequestObserved = true;
      await new Promise((resolve) => setTimeout(resolve, 1_200));
    }
    await route.continue();
  });

  await page.locator(".ws-chart-section").scrollIntoViewIfNeeded();
  await expect.poll(() => chunkRequestObserved, { timeout: 5_000 }).toBe(true);
  await page.getByRole("tab", { name: "Realtime" }).click();
  await expect(
    page.getByRole("heading", { name: "Thời tiết mới nhất trên toàn Việt Nam" }),
  ).toBeVisible();
  await page.waitForTimeout(1_400);

  await page.getByRole("tab", { name: "168 giờ" }).click();
  await page.locator(".ws-chart-section").scrollIntoViewIfNeeded();
  await expect(page.locator(".ws-chart-box canvas").first()).toBeVisible({ timeout: 15_000 });
  expect(delayedChunks.length).toBeGreaterThan(0);
  expect(pageErrors, "unexpected uncaught browser exceptions").toEqual([]);
});

test("zooms the map with a non-passive wheel listener while preserving page scrolling", async ({
  page,
}) => {
  const pageErrors: string[] = [];
  const consoleWarnings: string[] = [];
  page.on("pageerror", (error) => pageErrors.push(error.stack ?? error.message));
  page.on("console", (message) => {
    if (message.type() === "warning" || message.type() === "error") {
      consoleWarnings.push(message.text());
    }
  });

  await page.setViewportSize({ width: 1440, height: 900 });
  await mockOfficialAnalyticsPackage(page);
  await page.goto("/", { waitUntil: "domcontentloaded" });
  const map = page.locator(".ws-vietnam-map").first();
  await expect(map).toBeVisible();
  await page.getByRole("tab", { name: "Realtime" }).click();
  await page.getByRole("tab", { name: "168 giờ" }).click();
  await map.scrollIntoViewIfNeeded();

  const scrollBeforeMapWheel = await page.evaluate(() => window.scrollY);
  await map.hover();
  await page.mouse.wheel(0, -240);
  await expect(map).toHaveAttribute("data-map-zoom", "1.10");
  expect(await page.evaluate(() => window.scrollY)).toBe(scrollBeforeMapWheel);

  const mapBounds = await map.boundingBox();
  const geography = map.locator(".ws-map-geography");
  const transformBeforeDrag = await geography.getAttribute("transform");
  expect(mapBounds).not.toBeNull();
  if (mapBounds) {
    await page.mouse.move(mapBounds.x + 8, mapBounds.y + 8);
    await page.mouse.down();
    await page.mouse.move(mapBounds.x + 48, mapBounds.y + 38, { steps: 4 });
    await page.mouse.up();
  }
  await expect(geography).not.toHaveAttribute("transform", transformBeforeDrag ?? "");
  expect(await map.evaluate((element) => getComputedStyle(element).touchAction)).toBe("none");

  await page.mouse.move(12, 12);
  await page.mouse.wheel(0, 500);
  await expect
    .poll(() => page.evaluate(() => window.scrollY))
    .toBeGreaterThan(scrollBeforeMapWheel);

  expect(pageErrors, "unexpected uncaught browser exceptions").toEqual([]);
  expect(consoleWarnings, "unexpected browser console warnings/errors").toEqual([]);
});

test("ends failed historical and live loads in explicit states", async ({ page }) => {
  const pageErrors: string[] = [];
  page.on("pageerror", (error) => pageErrors.push(error.stack ?? error.message));
  await mockOfficialAnalyticsPackage(page);
  await page.route(`**/api/analytics/${PACKAGE_ID}/partitions/*.json`, (route) =>
    route.fulfill({ status: 503, contentType: "application/json", body: "{}" }),
  );
  await page.route("**/api/live-weather", (route) =>
    route.fulfill({
      status: 503,
      contentType: "application/json",
      body: JSON.stringify({
        state: "UNAVAILABLE",
        source_mode: "R2",
        received_at_utc: "2026-11-29T00:00:00.000Z",
        reason: "SNAPSHOT_NOT_PUBLISHED",
      }),
    }),
  );
  await page.goto("/", { waitUntil: "domcontentloaded" });
  await expect(page.locator(".ws-selected-temperature strong")).toHaveText("Không khả dụng", {
    timeout: 15_000,
  });
  await expect(page.getByText("Đang nạp dữ liệu biểu đồ đã xác minh…")).toHaveCount(0);

  await page.getByRole("tab", { name: "Realtime" }).click();
  await expect(page.getByText("Chưa có snapshot live khả dụng")).toBeVisible({ timeout: 15_000 });
  await expect(page.getByText("Đang đọc snapshot dự báo đã xác minh…")).toHaveCount(0);
  expect(pageErrors, "unexpected uncaught browser exceptions").toEqual([]);
});

test("turns a stalled live forecast request into an explicit unavailable state", async ({
  page,
}) => {
  const pageErrors: string[] = [];
  page.on("pageerror", (error) => pageErrors.push(error.stack ?? error.message));
  await mockOfficialAnalyticsPackage(page);
  await page.route("**/api/live-weather", async (route) => {
    await new Promise((resolve) => setTimeout(resolve, 16_000));
    try {
      await route.fulfill({
        status: 503,
        contentType: "application/json",
        body: JSON.stringify({
          state: "UNAVAILABLE",
          source_mode: "R2",
          received_at_utc: "2026-11-29T00:00:00.000Z",
          reason: "SNAPSHOT_NOT_PUBLISHED",
        }),
      });
    } catch {
      // The client timeout may already have cancelled this deliberately delayed request.
    }
  });

  await page.goto("/", { waitUntil: "domcontentloaded" });
  await page.getByRole("tab", { name: "Realtime" }).click();
  await expect(page.getByText("Đang đọc snapshot dự báo đã xác minh…")).toBeVisible();
  await expect(page.getByText("Không đọc được snapshot live")).toBeVisible({ timeout: 18_000 });
  await expect(page.getByText("Đang đọc snapshot dự báo đã xác minh…")).toHaveCount(0);
  expect(pageErrors, "unexpected uncaught browser exceptions").toEqual([]);
});
