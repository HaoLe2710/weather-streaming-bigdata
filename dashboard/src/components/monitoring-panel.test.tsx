import { cleanup, render, screen } from "@testing-library/react";
import { StrictMode } from "react";
import { afterEach, describe, expect, it, vi } from "vitest";
import { MonitoringPanel } from "@/components/monitoring-panel";
import { unavailablePublicMonitoringSummary } from "@/lib/public-monitoring.server";

afterEach(() => {
  cleanup();
  vi.unstubAllGlobals();
});

describe("public MonitoringPanel", () => {
  it("shows unavailable pipeline telemetry as UNKNOWN without a login or token prompt", async () => {
    const summary = unavailablePublicMonitoringSummary(new Date("2026-11-29T00:00:00.000Z"));
    const fetchMock = vi.fn(async (_input: RequestInfo | URL, _init?: RequestInit) =>
      Response.json(summary, { status: 503 }),
    );
    vi.stubGlobal("fetch", fetchMock);

    render(
      <StrictMode>
        <MonitoringPanel />
      </StrictMode>,
    );

    expect(await screen.findByRole("heading", { name: "System Monitoring" })).toBeInTheDocument();
    expect((await screen.findAllByText(/MONITORING_SOURCE_UNAVAILABLE/)).length).toBeGreaterThan(0);
    expect(screen.getAllByText("Chưa xác định").length).toBeGreaterThan(0);
    expect(
      screen.queryByText(/Access|JWT|TOKEN_NOT_CONFIGURED|đăng nhập/iu),
    ).not.toBeInTheDocument();
    expect(fetchMock).toHaveBeenCalled();
    expect(fetchMock.mock.calls[0]?.[0]).toBe("/api/monitoring");
    expect(fetchMock.mock.calls[0]?.[1]).not.toHaveProperty("headers.Authorization");
  });
});
