import { afterEach, describe, expect, test, vi } from "vitest";

const { loadLiveWeatherV2Summary } = vi.hoisted(() => ({
  loadLiveWeatherV2Summary: vi.fn(),
}));

vi.mock("@/lib/live-weather-v2.server", () => ({ loadLiveWeatherV2Summary }));

import { GET } from "@/app/api/live-weather/bounded/route";

afterEach(() => vi.clearAllMocks());

describe("GET /api/live-weather/bounded", () => {
  test("rejects arbitrary selectors without loading a snapshot", async () => {
    const response = await GET(
      new Request("https://example.test/api/live-weather/bounded?object_key=../../current.json"),
    );

    expect(response.status).toBe(400);
    expect(await response.json()).toEqual({ error: "SUMMARY_QUERY_NOT_SUPPORTED" });
    expect(loadLiveWeatherV2Summary).not.toHaveBeenCalled();
  });

  test("serves the bounded unavailable state without caching or inventing data", async () => {
    vi.mocked(loadLiveWeatherV2Summary).mockResolvedValue({
      schema_version: "weather-live-forecast-v2-response/v2",
      state: "UNAVAILABLE",
      source_mode: "R2",
      received_at_utc: "2026-11-28T17:02:00.000Z",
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
    });

    const response = await GET(new Request("https://example.test/api/live-weather/bounded"));

    expect(response.status).toBe(503);
    expect(response.headers.get("cache-control")).toContain("no-store");
    expect((await response.json()).state).toBe("UNAVAILABLE");
    expect(loadLiveWeatherV2Summary).toHaveBeenCalledTimes(1);
  });
});
