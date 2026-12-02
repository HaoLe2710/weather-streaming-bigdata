import { afterEach, describe, expect, test, vi } from "vitest";

const { loadLiveWeatherV2Timeline } = vi.hoisted(() => ({
  loadLiveWeatherV2Timeline: vi.fn(),
}));

vi.mock("@/lib/live-weather-v2.server", () => ({
  LiveWeatherV2ReadError: class LiveWeatherV2ReadError extends Error {
    constructor(
      readonly code: string,
      readonly status: number,
    ) {
      super(code);
    }
  },
  loadLiveWeatherV2Timeline,
}));

import { GET } from "@/app/api/live-weather/bounded/timeline/route";
import { LiveWeatherV2ReadError } from "@/lib/live-weather-v2.server";

afterEach(() => vi.clearAllMocks());

describe("GET /api/live-weather/bounded/timeline", () => {
  test("rejects arbitrary object selectors before reading artifacts", async () => {
    const response = await GET(
      new Request(
        "https://example.test/api/live-weather/bounded/timeline?location_id=VN_HANOI&key=../../current.json",
      ),
    );

    expect(response.status).toBe(400);
    expect(await response.json()).toEqual({ error: "TIMELINE_QUERY_INVALID" });
    expect(loadLiveWeatherV2Timeline).not.toHaveBeenCalled();
  });

  test("passes only the canonical location and opaque cursor to the V2 reader", async () => {
    vi.mocked(loadLiveWeatherV2Timeline).mockResolvedValue({
      schema_version: "weather-live-timeline-response/v2",
      run_id: "20261128T184335Z-dashboard-live-t2h",
      snapshot_id: `delta-v4-${"a".repeat(20)}`,
      delta_table_version: 4,
      location_id: "VN_HANOI",
      historical_record_count: 0,
      delivered_record_count: 0,
      record_limit: 64,
      next_cursor: null,
      forecasts: [],
      integrity: {
        state: "PASS",
        manifest_sha256: "a".repeat(64),
        index_root_sha256: null,
        page_sha256: null,
      },
    });
    const response = await GET(
      new Request(
        "https://example.test/api/live-weather/bounded/timeline?location_id=VN_HANOI&cursor=opaque-v2",
      ),
    );

    expect(response.status).toBe(200);
    expect(response.headers.get("cache-control")).toContain("no-store");
    expect(loadLiveWeatherV2Timeline).toHaveBeenCalledWith("VN_HANOI", "opaque-v2");
    expect((await response.json()).historical_record_count).toBe(0);
  });

  test("returns only safe reader error codes", async () => {
    vi.mocked(loadLiveWeatherV2Timeline).mockRejectedValue(
      new LiveWeatherV2ReadError("TIMELINE_SNAPSHOT_CHANGED", 409),
    );
    const response = await GET(
      new Request(
        "https://example.test/api/live-weather/bounded/timeline?location_id=VN_HANOI&cursor=opaque-v2",
      ),
    );

    expect(response.status).toBe(409);
    expect(await response.json()).toEqual({ error: "TIMELINE_SNAPSHOT_CHANGED" });
  });
});
