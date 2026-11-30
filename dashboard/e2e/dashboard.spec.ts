import { readFile } from "node:fs/promises";
import path from "node:path";
import { expect, test } from "@playwright/test";

const PACKAGE_ID = "b4c8e5e2f7ed6ca8b07b";
const PACKAGE_ROOT = path.resolve(process.cwd(), "../data/runtime/dashboard-export", PACKAGE_ID);

async function mockOfficialAnalyticsPackage(page: import("@playwright/test").Page) {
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

  // The browser uses the authoritative local package; public API contracts are covered by route tests.
  await page.route("**/api/analytics/bootstrap", (route) =>
    route.fulfill({
      status: 200,
      contentType: "application/json",
      body: JSON.stringify(bootstrap),
    }),
  );
  await page.route(`**/api/analytics/${PACKAGE_ID}/partitions/*.json`, async (route) => {
    const date = new URL(route.request().url()).pathname.split("/").at(-1) ?? "";
    const bytes = await readFile(path.join(PACKAGE_ROOT, "partitions", date));
    await route.fulfill({ status: 200, contentType: "application/json", body: bytes });
  });
}

test("walks the verified cohort views, filtered detail, reports and public monitoring", async ({
  page,
}) => {
  await page.setViewportSize({ width: 1440, height: 960 });
  await mockOfficialAnalyticsPackage(page);
  await page.goto("/", { waitUntil: "domcontentloaded" });
  await expect(page.getByRole("heading", { name: "Tổng quan dự báo T+2h" })).toBeVisible();
  await expect(page.getByText("10,584 / 10,584").first()).toBeVisible();
  await expect(page.getByText("0 / 168 cycles")).toBeVisible();
  await expect(page.getByText("Archive checked · 202/204")).toBeVisible();

  await page.getByRole("button", { name: "Dữ liệu & độ phủ" }).click();
  await expect(page.getByRole("heading", { name: "Dữ liệu & độ phủ" })).toBeVisible();
  await expect(page.getByRole("heading", { name: "Coverage status heatmap" })).toBeVisible();
  await expect(page.getByRole("heading", { name: "Location coverage" })).toBeVisible();

  await page.getByRole("button", { name: "Đánh giá mô hình" }).click();
  await expect(page.getByRole("heading", { name: "Đánh giá mô hình" })).toBeVisible();
  await expect(page.getByText("10,584", { exact: true }).first()).toBeVisible({ timeout: 15_000 });
  await expect(page.getByRole("heading", { name: "Row-level evaluation" })).toBeVisible();
  await page.getByRole("button", { name: "Mở hồ sơ" }).first().click();
  await expect(page.getByText("Row-level provenance")).toBeVisible();
  await page.getByRole("button", { name: "Đóng chi tiết" }).click();

  await page.getByRole("button", { name: "Hiệu năng pipeline" }).click();
  await expect(page.getByRole("heading", { name: "Hiệu năng pipeline" })).toBeVisible();
  await expect(
    page.getByRole("heading", { name: "Độ phủ hoàn chỉnh, SLO phát hành không đạt" }),
  ).toBeVisible();
  await expect(page.getByText("0 / 168", { exact: true })).toBeVisible();

  await page.getByRole("button", { name: "Báo cáo & evidence" }).click();
  await expect(page.getByRole("heading", { name: "Báo cáo & evidence" })).toBeVisible();
  const downloadPromise = page.waitForEvent("download");
  await page.getByRole("button", { name: "Tải CSV đã lọc" }).click();
  const download = await downloadPromise;
  expect(download.suggestedFilename()).toMatch(/weather-t2h-.*\.csv/u);

  await page.getByRole("button", { name: "System Monitoring" }).click();
  await expect(page.getByRole("heading", { name: "System Monitoring" })).toBeVisible();
  await expect(page.getByText(/Forecast delivery/)).toBeVisible({ timeout: 15_000 });
  await expect(page.getByText(/Nguồn hiện tại không phát alert records riêng/)).toBeVisible();
  await expect(
    page.getByText(/MONITOR_READ_API_TOKEN|Access protection|Xác thực để tiếp tục/),
  ).toHaveCount(0);
});

test("keeps navigation and global UTC controls usable at mobile width", async ({ page }) => {
  await page.setViewportSize({ width: 390, height: 844 });
  await mockOfficialAnalyticsPackage(page);
  await page.goto("/", { waitUntil: "domcontentloaded" });
  await expect(page.getByRole("navigation", { name: "Các trang" })).toBeVisible();
  await expect(page.getByLabel("Từ thời điểm UTC")).toBeVisible();
  await expect(page.getByRole("button", { name: "Chọn địa điểm" })).toBeVisible();
  const overflow = await page.evaluate(
    () => document.documentElement.scrollWidth > document.documentElement.clientWidth,
  );
  expect(overflow).toBe(false);
});

test("shows live data as unavailable when no verified snapshot has been exported", async ({
  page,
}) => {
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
  await page.goto("/?view=live-weather", { waitUntil: "domcontentloaded" });
  await expect(page.getByRole("heading", { name: "Live Weather Forecasts" })).toBeVisible();
  await expect(
    page.getByRole("status").getByText(/UNAVAILABLE · Chưa có snapshot live/),
  ).toBeVisible();
  await expect(page.getByText(/Open-Meteo ECMWF IFS, không phải quan trắc tại trạm/)).toBeVisible();
  await expect(page.getByLabel("Location ID")).toHaveCount(0);
});
