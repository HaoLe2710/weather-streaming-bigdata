import { createHash } from "node:crypto";
import { mkdir, readFile } from "node:fs/promises";
import path from "node:path";
import { expect, test } from "@playwright/test";

const PACKAGE_ID = "b4c8e5e2f7ed6ca8b07b";
const PACKAGE_ROOT = path.resolve(process.cwd(), "../data/runtime/dashboard-export", PACKAGE_ID);
const LIVE_RUN_ID = "20261128T184335Z-dashboard-live-t2h";
const LIVE_TOPIC =
  "weather.hourly.observations.t2h.prospective.20261128T184335Z-dashboard-live-t2h.v1";
const LIVE_MODEL_ID = "WEATHER_XGBOOST_GLOBAL_T2H_V1_1";
const LIVE_MODEL_SHA = "bd5ee153b2709ac661557bdd11f8322b80de1264c65a27d1d6c79fbcf63ee66a";
const LIVE_FEATURE_ID = "WEATHER_FORECAST_FE_T2H_V1_1";
const LIVE_FEATURE_SHA = "20a5d2fb56d9b7231f4c43b39ad7a833298d76b1bfd0f127b2b251c57e5d7fd2";
const LIVE_PROVIDER_ENDPOINT = "https://api.open-meteo.com/v1/forecast";
const V2_SNAPSHOT_ID = "delta-v64-0123456789abcdefabcd";
const FIXTURE_HASH = "a".repeat(64);

function fixtureForecast(locationId: string, targetTime: string, suffix: string) {
  const targetMs = Date.parse(targetTime);
  const featureTime = new Date(targetMs - 2 * 60 * 60 * 1000).toISOString();
  const retrievedAt = new Date(Date.parse(featureTime) + 60_000).toISOString();
  const inferenceAt = new Date(targetMs - 60 * 60 * 1000).toISOString();
  const persistedAt = new Date(Date.parse(inferenceAt) + 30_000).toISOString();
  const forecastId = createHash("sha256")
    .update(`${locationId}\0${targetTime}\0${suffix}`)
    .digest("hex");
  return {
    forecast_id: forecastId,
    run_id: LIVE_RUN_ID,
    location_id: locationId,
    feature_time_utc: featureTime,
    target_time_utc: targetTime,
    inference_time_utc: inferenceAt,
    forecast_persisted_at_utc: persistedAt,
    source_timestamp_utc: featureTime,
    source_retrieved_at_utc: retrievedAt,
    prediction_temperature_c: 24.5,
    forecast_horizon_hours: 2,
    forecast_horizon_seconds: 7200,
    forecast_lead_seconds: (targetMs - Date.parse(inferenceAt)) / 1000,
    model_id: LIVE_MODEL_ID,
    model_sha256: LIVE_MODEL_SHA,
    feature_set_id: LIVE_FEATURE_ID,
    feature_list_sha256: LIVE_FEATURE_SHA,
    feature_count: 73,
    provider: "Open-Meteo",
    provider_endpoint: LIVE_PROVIDER_ENDPOINT,
    provider_model: "ecmwf_ifs",
    source: "OPEN_METEO_LIVE_HOURLY",
    source_event_id: `${locationId}-${suffix}`,
    persistence_receipt_kind: "NEW_DELTA_WRITE",
    persistence_record_sha256: createHash("sha256").update(`receipt-${forecastId}`).digest("hex"),
    minimum_useful_lead_seconds: null,
    minimum_useful_lead_met: null,
  };
}

function v2SummaryFixture(locationIds: string[], freshnessState: "FRESH" | "STALE" = "FRESH") {
  const now = Date.now();
  const sourceOffsetMs = freshnessState === "STALE" ? 6_000_000 : 600_000;
  const featureTime = new Date(now - sourceOffsetMs).toISOString();
  const retrievedAt = new Date(Date.parse(featureTime) + 60_000).toISOString();
  const exportedAt = new Date(now - 5_000).toISOString();
  const targetTime = new Date(Date.parse(featureTime) + 2 * 60 * 60_000).toISOString();
  const forecasts = locationIds.map((locationId) =>
    fixtureForecast(locationId, targetTime, "latest"),
  );
  return {
    schema_version: "weather-live-forecast-v2-response/v2",
    state: freshnessState,
    source_mode: "LOCAL",
    received_at_utc: new Date().toISOString(),
    reason: null,
    snapshot: {
      snapshot_id: V2_SNAPSHOT_ID,
      delta_table_version: 64,
      delta_commit_at_utc: new Date(now - 30_000).toISOString(),
      snapshot_exported_at_utc: exportedAt,
      pointer_published_at_utc: exportedAt,
      historical_forecast_count: 4032,
    },
    summary: {
      schema_version: "weather-live-forecast-summary/v2",
      run_id: LIVE_RUN_ID,
      source_delta_table_version: 64,
      delta_commit_at_utc: new Date(now - 30_000).toISOString(),
      exported_at_utc: exportedAt,
      total_historical_forecast_count: 4032,
      location_ids: locationIds,
      latest_cycle: {
        feature_time_utc: featureTime,
        target_time_utc: targetTime,
        state: "COMPLETE",
        expected_location_count: 63,
        observed_location_count: 63,
        forecasts,
      },
      source: {
        topic: LIVE_TOPIC,
        provider: "Open-Meteo",
        provider_model: "ecmwf_ifs",
        provider_endpoint: LIVE_PROVIDER_ENDPOINT,
        reference_semantics: "modeled provider forecast; not station observations",
        execution_origin: "LIVE_PROSPECTIVE",
      },
      model_contract: {
        model_id: LIVE_MODEL_ID,
        model_sha256: LIVE_MODEL_SHA,
        feature_set_id: LIVE_FEATURE_ID,
        feature_list_sha256: LIVE_FEATURE_SHA,
        feature_count: 73,
        forecast_horizon_hours: 2,
      },
      freshness: {
        max_age_seconds: 5400,
        latest_source_timestamp_utc: featureTime,
        latest_source_retrieved_at_utc: retrievedAt,
        source_age_seconds_at_export: (Date.parse(exportedAt) - Date.parse(featureTime)) / 1000,
        source_retrieval_age_seconds_at_export:
          (Date.parse(exportedAt) - Date.parse(retrievedAt)) / 1000,
        state_at_export: freshnessState,
      },
    },
    freshness: {
      max_age_seconds: 5400,
      source_age_seconds: (now - Date.parse(featureTime)) / 1000,
      source_retrieval_age_seconds: (now - Date.parse(retrievedAt)) / 1000,
      delta_commit_age_seconds: 30,
      snapshot_age_seconds: 5,
    },
    integrity: {
      state: "PASS",
      pointer_sha256: FIXTURE_HASH,
      manifest_sha256: FIXTURE_HASH,
      summary_sha256: FIXTURE_HASH,
    },
  };
}

function v2TimelineFixture(locationId: string, cursor: string | null) {
  const now = Date.now();
  const targets = cursor
    ? [now - 120 * 60 * 60_000, now - 96 * 60 * 60_000]
    : [now - 48 * 60 * 60_000, now - 24 * 60 * 60_000];
  const forecasts = targets.map((target, index) =>
    fixtureForecast(locationId, new Date(target).toISOString(), `${cursor ?? "first"}-${index}`),
  );
  return {
    schema_version: "weather-live-timeline-response/v2",
    run_id: LIVE_RUN_ID,
    snapshot_id: V2_SNAPSHOT_ID,
    delta_table_version: 64,
    location_id: locationId,
    historical_record_count: 4,
    delivered_record_count: 2,
    record_limit: 64,
    next_cursor: cursor ? null : "engineering-cursor-v2",
    forecasts,
    integrity: {
      state: "PASS",
      manifest_sha256: FIXTURE_HASH,
      index_root_sha256: FIXTURE_HASH,
      page_sha256: FIXTURE_HASH,
    },
  };
}

async function mockLiveWeatherV2(page: import("@playwright/test").Page, locationIds: string[]) {
  await page.route("**/api/live-weather/bounded", (route) =>
    route.fulfill({
      status: 200,
      contentType: "application/json",
      body: JSON.stringify(v2SummaryFixture(locationIds)),
    }),
  );
  await page.route("**/api/live-weather/bounded/timeline**", (route) => {
    const url = new URL(route.request().url());
    const locationId = url.searchParams.get("location_id") ?? "";
    return route.fulfill({
      status: 200,
      contentType: "application/json",
      body: JSON.stringify(v2TimelineFixture(locationId, url.searchParams.get("cursor"))),
    });
  });
}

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
  await mockLiveWeatherV2(
    page,
    (locations as { locations: Array<{ location_id: string }> }).locations.map(
      (location) => location.location_id,
    ),
  );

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
  await expect(page.getByRole("button", { name: "Tải các dự báo cũ hơn" })).toBeVisible();
  await expect(page.getByText("Đã tải 2 / 4 bản ghi của địa điểm này")).toBeVisible();
  await page.getByRole("button", { name: "Tải các dự báo cũ hơn" }).click();
  await expect(page.getByText("Đã tải 4 / 4 bản ghi của địa điểm này")).toBeVisible();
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
  await page.route("**/api/live-weather/bounded", (route) =>
    route.fulfill({
      status: 503,
      contentType: "application/json",
      body: JSON.stringify({
        schema_version: "weather-live-forecast-v2-response/v2",
        state: "UNAVAILABLE",
        source_mode: "R2",
        received_at_utc: "2026-11-29T00:00:00.000Z",
        reason: "SNAPSHOT_NOT_PUBLISHED",
        snapshot: null,
        summary: null,
        freshness: null,
        integrity: {
          state: "UNKNOWN",
          pointer_sha256: null,
          manifest_sha256: null,
          summary_sha256: null,
        },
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
  await page.route("**/api/live-weather/bounded", async (route) => {
    const locations = JSON.parse(
      await readFile(path.join(PACKAGE_ROOT, "locations.json"), "utf8"),
    ) as {
      locations: Array<{ location_id: string }>;
    };
    const envelope = v2SummaryFixture(
      locations.locations.map((location) => location.location_id),
      "STALE",
    );
    await route.fulfill({
      status: 200,
      contentType: "application/json",
      body: JSON.stringify(envelope),
    });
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
  test.setTimeout(90_000);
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
  await page.route("**/api/live-weather/bounded", (route) =>
    route.fulfill({
      status: 503,
      contentType: "application/json",
      body: JSON.stringify({
        schema_version: "weather-live-forecast-v2-response/v2",
        state: "UNAVAILABLE",
        source_mode: "R2",
        received_at_utc: "2026-11-29T00:00:00.000Z",
        reason: "SNAPSHOT_NOT_PUBLISHED",
        snapshot: null,
        summary: null,
        freshness: null,
        integrity: {
          state: "UNKNOWN",
          pointer_sha256: null,
          manifest_sha256: null,
          summary_sha256: null,
        },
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
  test.setTimeout(45_000);
  const pageErrors: string[] = [];
  page.on("pageerror", (error) => pageErrors.push(error.stack ?? error.message));
  await mockOfficialAnalyticsPackage(page);
  await page.route("**/api/live-weather/bounded", async (route) => {
    await new Promise((resolve) => setTimeout(resolve, 16_000));
    try {
      await route.fulfill({
        status: 503,
        contentType: "application/json",
        body: JSON.stringify({
          schema_version: "weather-live-forecast-v2-response/v2",
          state: "UNAVAILABLE",
          source_mode: "R2",
          received_at_utc: "2026-11-29T00:00:00.000Z",
          reason: "SNAPSHOT_NOT_PUBLISHED",
          snapshot: null,
          summary: null,
          freshness: null,
          integrity: {
            state: "UNKNOWN",
            pointer_sha256: null,
            manifest_sha256: null,
            summary_sha256: null,
          },
        }),
      });
    } catch {
      // The client timeout may already have cancelled this deliberately delayed request.
    }
  });

  await page.goto("/", { waitUntil: "domcontentloaded" });
  const liveRequest = page.waitForRequest(
    (request) => new URL(request.url()).pathname === "/api/live-weather/bounded",
  );
  await page.getByRole("tab", { name: "Realtime" }).click();
  await liveRequest;
  await expect(page.getByText("Đang đọc snapshot dự báo đã xác minh…")).toBeVisible();
  await expect(page.getByText("Không đọc được snapshot live")).toBeVisible({ timeout: 18_000 });
  await expect(page.getByText("Đang đọc snapshot dự báo đã xác minh…")).toHaveCount(0);
  expect(pageErrors, "unexpected uncaught browser exceptions").toEqual([]);
});
