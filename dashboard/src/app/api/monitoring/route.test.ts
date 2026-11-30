import { afterEach, describe, expect, it, vi } from "vitest";

const { loadSummaryMock, unavailableMock } = vi.hoisted(() => ({
  loadSummaryMock: vi.fn(),
  unavailableMock: vi.fn(),
}));

vi.mock("@/lib/public-monitoring.server", () => ({
  loadPublicMonitoringSummary: loadSummaryMock,
  unavailablePublicMonitoringSummary: unavailableMock,
}));

import { GET } from "@/app/api/monitoring/route";

afterEach(() => {
  loadSummaryMock.mockReset();
  unavailableMock.mockReset();
});

describe("public read-only Monitoring API", () => {
  it("serves allowlisted R2 summary without login, JWT, or Access headers", async () => {
    const summary = {
      schema_version: "weather-public-monitoring/v1",
      run_id: "20261128T184335Z-dashboard-live-t2h",
      telemetry_status: "UNKNOWN",
      pipeline: { state: "UNKNOWN" },
      data_freshness: { state: "SOURCE_STALE" },
    };
    loadSummaryMock.mockResolvedValue(summary);

    const response = await GET(new Request("https://dashboard.example.invalid/api/monitoring"));

    expect(response.status).toBe(200);
    expect(response.headers.get("cache-control")).toContain("no-store");
    expect(response.headers.get("x-content-type-options")).toBe("nosniff");
    expect(await response.json()).toEqual(summary);
    expect(loadSummaryMock).toHaveBeenCalledTimes(1);
  });

  it("rejects arbitrary filters without reading or proxying a backend", async () => {
    const response = await GET(
      new Request("https://dashboard.example.invalid/api/monitoring?url=https://internal.invalid"),
    );

    expect(response.status).toBe(400);
    expect(loadSummaryMock).not.toHaveBeenCalled();
    expect(unavailableMock).not.toHaveBeenCalled();
  });

  it("returns a bounded safe UNKNOWN/UNAVAILABLE document on source exceptions", async () => {
    loadSummaryMock.mockRejectedValue(new Error("secret=do-not-return"));
    unavailableMock.mockReturnValue({
      schema_version: "weather-public-monitoring/v1",
      telemetry_status: "UNAVAILABLE",
      telemetry_reason_code: "MONITORING_SOURCE_UNAVAILABLE",
      pipeline: { state: "UNKNOWN" },
    });

    const response = await GET(new Request("https://dashboard.example.invalid/api/monitoring"));
    const text = await response.text();

    expect(response.status).toBe(503);
    expect(text).toContain("MONITORING_SOURCE_UNAVAILABLE");
    expect(text).not.toContain("secret=");
    expect(unavailableMock).toHaveBeenCalledTimes(1);
  });
});
