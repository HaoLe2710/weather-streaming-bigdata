import { afterEach, describe, expect, test, vi } from "vitest";

vi.mock("@/lib/live-weather.server", () => ({
  loadLiveWeatherSnapshot: vi.fn(),
}));

import { GET } from "@/app/api/live-weather/route";
import { loadLiveWeatherSnapshot } from "@/lib/live-weather.server";

const receivedAt = "2026-11-29T06:00:00.000Z";

afterEach(() => vi.clearAllMocks());

describe("GET /api/live-weather", () => {
  test("serves verified/stale data without HTTP caching", async () => {
    vi.mocked(loadLiveWeatherSnapshot).mockResolvedValue({
      state: "STALE",
      source_mode: "R2",
      received_at_utc: receivedAt,
      freshness: {
        max_age_seconds: 5400,
        snapshot_age_seconds: 6000,
        source_age_seconds: 6000,
        source_retrieval_age_seconds: 5940,
      },
      integrity: { snapshot_sha256: "a".repeat(64), manifest_sha256: "b".repeat(64) },
      snapshot: {} as never,
    });

    const response = await GET();
    expect(response.status).toBe(200);
    expect(response.headers.get("cache-control")).toContain("no-store");
    expect((await response.json()).source_mode).toBe("R2");
  });

  test("uses 503 for unavailable source and keeps reason bounded", async () => {
    vi.mocked(loadLiveWeatherSnapshot).mockResolvedValue({
      state: "UNAVAILABLE",
      source_mode: "R2",
      received_at_utc: receivedAt,
      reason: "R2_UNAUTHORIZED",
    });

    const response = await GET();
    expect(response.status).toBe(503);
    expect(await response.json()).toEqual({
      state: "UNAVAILABLE",
      source_mode: "R2",
      received_at_utc: receivedAt,
      reason: "R2_UNAUTHORIZED",
    });
  });
});
