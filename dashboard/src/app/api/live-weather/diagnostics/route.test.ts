import { afterEach, describe, expect, test, vi } from "vitest";

vi.mock("@/lib/live-weather-v2-observability.server", () => ({
  loadLiveWeatherV2Observability: vi.fn(),
}));

import { GET } from "@/app/api/live-weather/diagnostics/route";
import { loadLiveWeatherV2Observability } from "@/lib/live-weather-v2-observability.server";

afterEach(() => vi.clearAllMocks());

describe("GET /api/live-weather/diagnostics", () => {
  test("serves diagnostics without caching forecast or pipeline state", async () => {
    vi.mocked(loadLiveWeatherV2Observability).mockResolvedValue({
      schema_version: "weather-live-observability/v1",
      run_id: "20261128T184335Z-dashboard-live-t2h",
      received_at_utc: "2026-11-29T06:30:00.000Z",
      source_mode: "R2",
      data_freshness: {
        state: "SOURCE_STALE",
        reason_codes: ["SOURCE_AGE_EXCEEDS_5400_SECONDS"],
        max_age_seconds: 5400,
        source_age_seconds: 6000,
        source_retrieval_age_seconds: 5940,
        delta_commit_age_seconds: 120,
        snapshot_age_seconds: 60,
      },
      delivery: {
        state: "CURRENT",
        reason_codes: [],
        observed_delta_version: 16,
        published_delta_version: 16,
        delta_observed_at_utc: "2026-11-29T06:29:00.000Z",
        last_successful_delivery_at_utc: "2026-11-29T06:00:00.000Z",
        last_pointer_confirmed_at_utc: "2026-11-29T06:29:00.000Z",
        delivery_age_seconds: 1800,
      },
      pipeline: {
        state: "HEALTHY",
        reason_codes: [],
        reported_at_utc: "2026-11-29T06:29:00.000Z",
        reporting_age_seconds: 60,
        producer: {
          state: "HEALTHY",
          reason_code: null,
          provider_status: "HEALTHY",
          provider_reason_code: null,
          observed_at_utc: "2026-11-29T06:28:00.000Z",
          age_seconds: 120,
        },
        inference: {
          state: "HEALTHY",
          reason_code: null,
          observed_at_utc: "2026-11-29T06:25:00.000Z",
          age_seconds: 300,
          container_status: "RUNNING",
        },
        publisher: {
          state: "HEALTHY",
          reason_code: null,
          observed_at_utc: "2026-11-29T06:29:00.000Z",
          age_seconds: 60,
        },
      },
      completeness: {
        state: "UNKNOWN",
        reason_code: "COMPLETENESS_NOT_PROVABLE_FROM_CURRENT_TELEMETRY",
        expected_locations: 63,
        producer_unique_location_hour_keys: null,
        producer_events_delivered: null,
        inference_counts: {
          source_rows: null,
          hourly_canonical_rows: null,
          feature_ready_rows: null,
          predicted_rows: null,
          new_forecast_rows: null,
        },
      },
      integrity: {
        state: "PASS",
        reason_code: null,
        record_count: 1008,
        snapshot_sha256: "a".repeat(64),
      },
    });

    const response = await GET();
    expect(response.status).toBe(200);
    expect(response.headers.get("cache-control")).toContain("no-store");
    const body = await response.json();
    expect(body.data_freshness.state).toBe("SOURCE_STALE");
    expect(body.pipeline.state).toBe("HEALTHY");
  });
});
