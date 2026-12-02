import { afterEach, describe, expect, test, vi } from "vitest";

vi.mock("@/lib/live-weather.server", () => ({
  loadLiveWeatherSnapshot: vi.fn(),
}));

import { GET } from "@/app/api/live-weather/route";
import { loadLiveWeatherSnapshot } from "@/lib/live-weather.server";

afterEach(() => vi.clearAllMocks());

describe("GET /api/live-weather", () => {
  test("retires the unbounded V1 endpoint and directs clients to bounded V2", async () => {
    const response = await GET();

    expect(response.status).toBe(410);
    expect(response.headers.get("cache-control")).toContain("no-store");
    expect(await response.json()).toEqual({
      error: "LIVE_WEATHER_V1_ROUTE_RETIRED",
      replacement: "/api/live-weather/bounded",
    });
    expect(loadLiveWeatherSnapshot).not.toHaveBeenCalled();
  });
});
