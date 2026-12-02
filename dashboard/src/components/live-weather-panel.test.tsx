import { cleanup, render, screen } from "@testing-library/react";
import { afterEach, beforeEach, describe, expect, test, vi } from "vitest";
import { LiveWeatherPanel } from "@/components/live-weather-panel";
import { LIVE_WEATHER_RUN_ID, LIVE_WEATHER_TOPIC } from "@/lib/live-weather-schema";

const unavailableR2 = {
  schema_version: "weather-live-forecast-v2-response/v2",
  state: "UNAVAILABLE",
  source_mode: "R2",
  received_at_utc: "2026-11-29T06:00:00.000Z",
  reason: "R2_CREDENTIALS_NOT_CONFIGURED",
  snapshot: null,
  summary: null,
  freshness: null,
  integrity: {
    state: "UNKNOWN",
    pointer_sha256: null,
    manifest_sha256: null,
    summary_sha256: null,
  },
};

const staleEnvelope = {
  state: "STALE",
  source_mode: "R2",
  received_at_utc: "2026-11-29T06:30:00.000Z",
  freshness: {
    max_age_seconds: 5400,
    snapshot_age_seconds: 5401,
    source_age_seconds: 6000,
    source_retrieval_age_seconds: 5940,
  },
  integrity: { snapshot_sha256: "a".repeat(64), manifest_sha256: "b".repeat(64) },
  snapshot: {
    schema_version: "weather-live-forecast-snapshot/v1",
    snapshot_id: `delta-v3-${"c".repeat(20)}`,
    run_id: LIVE_WEATHER_RUN_ID,
    snapshot_exported_at_utc: "2026-11-29T05:00:00.000000Z",
    delta_table_version: 3,
    delta_commit_at_utc: "2026-11-29T04:55:00.000000Z",
    record_count: 1,
    latest_source_timestamp_utc: "2026-11-29T04:50:00.000000Z",
    latest_source_retrieved_at_utc: "2026-11-29T04:51:00.000000Z",
    freshness: {
      max_age_seconds: 5400,
      source_age_seconds_at_export: 600,
      source_retrieval_age_seconds_at_export: 540,
      state_at_export: "FRESH",
    },
    source: {
      snapshot_origin: "AZURE_READ_ONLY_DELTA_EXPORT",
      execution_origin: "LIVE_PROSPECTIVE",
      topic: LIVE_WEATHER_TOPIC,
      provider: "Open-Meteo",
      provider_endpoint: "https://api.open-meteo.com/v1/forecast",
      provider_model: "ecmwf_ifs",
      reference_semantics: "modeled provider forecast; not station observations",
    },
    model_contract: {
      model_id: "WEATHER_XGBOOST_GLOBAL_T2H_V1_1",
      model_sha256: "bd5ee153b2709ac661557bdd11f8322b80de1264c65a27d1d6c79fbcf63ee66a",
      feature_set_id: "WEATHER_FORECAST_FE_T2H_V1_1",
      feature_list_sha256: "20a5d2fb56d9b7231f4c43b39ad7a833298d76b1bfd0f127b2b251c57e5d7fd2",
      feature_count: 73,
      forecast_horizon_hours: 2,
    },
    forecasts: [
      {
        forecast_id: "a".repeat(64),
        run_id: LIVE_WEATHER_RUN_ID,
        location_id: "loc-01",
        feature_time_utc: "2026-11-29T04:50:00.000000Z",
        target_time_utc: "2026-11-29T06:50:00.000000Z",
        inference_time_utc: "2026-11-29T04:54:00.000000Z",
        forecast_persisted_at_utc: "2026-11-29T04:54:01.000000Z",
        source_timestamp_utc: "2026-11-29T04:50:00.000000Z",
        source_retrieved_at_utc: "2026-11-29T04:51:00.000000Z",
        prediction_temperature_c: 28.75,
        forecast_horizon_hours: 2,
        forecast_horizon_seconds: 7200,
        forecast_lead_seconds: 6960,
        model_id: "WEATHER_XGBOOST_GLOBAL_T2H_V1_1",
        model_sha256: "bd5ee153b2709ac661557bdd11f8322b80de1264c65a27d1d6c79fbcf63ee66a",
        feature_set_id: "WEATHER_FORECAST_FE_T2H_V1_1",
        feature_list_sha256: "20a5d2fb56d9b7231f4c43b39ad7a833298d76b1bfd0f127b2b251c57e5d7fd2",
        feature_count: 73,
        provider: "Open-Meteo",
        provider_endpoint: "https://api.open-meteo.com/v1/forecast",
        provider_model: "ecmwf_ifs",
        source: "OPEN_METEO_LIVE_HOURLY",
        source_event_id: "event-loc-01",
        persistence_receipt_kind: "NEW_DELTA_WRITE",
        persistence_record_sha256: "b".repeat(64),
        minimum_useful_lead_seconds: 3600,
        minimum_useful_lead_met: true,
      },
    ],
  },
};

const locationIds = Array.from(
  { length: 63 },
  (_, index) => `loc-${String(index + 1).padStart(2, "0")}`,
);
const staleSummary = {
  schema_version: "weather-live-forecast-summary/v2",
  run_id: LIVE_WEATHER_RUN_ID,
  source_delta_table_version: 3,
  delta_commit_at_utc: "2026-11-29T04:55:00.000000Z",
  exported_at_utc: "2026-11-29T05:00:00.000000Z",
  total_historical_forecast_count: 1,
  location_ids: locationIds,
  latest_cycle: {
    feature_time_utc: "2026-11-29T04:50:00.000000Z",
    target_time_utc: "2026-11-29T06:50:00.000000Z",
    state: "INCOMPLETE",
    expected_location_count: 63,
    observed_location_count: 1,
    forecasts: staleEnvelope.snapshot.forecasts,
  },
  source: {
    topic: LIVE_WEATHER_TOPIC,
    provider: "Open-Meteo",
    provider_model: "ecmwf_ifs",
    provider_endpoint: "https://api.open-meteo.com/v1/forecast",
    reference_semantics: "modeled provider forecast; not station observations",
    execution_origin: "LIVE_PROSPECTIVE",
  },
  model_contract: staleEnvelope.snapshot.model_contract,
  freshness: {
    max_age_seconds: 5400,
    latest_source_timestamp_utc: "2026-11-29T04:50:00.000000Z",
    latest_source_retrieved_at_utc: "2026-11-29T04:51:00.000000Z",
    source_age_seconds_at_export: 600,
    source_retrieval_age_seconds_at_export: 540,
    state_at_export: "FRESH",
  },
};

const staleV2 = {
  schema_version: "weather-live-forecast-v2-response/v2",
  state: "STALE",
  source_mode: "R2",
  received_at_utc: "2026-11-29T06:30:00.000Z",
  reason: "SOURCE_AGE_EXCEEDS_CONFIGURED_THRESHOLD",
  snapshot: {
    snapshot_id: `delta-v3-${"c".repeat(20)}`,
    delta_table_version: 3,
    delta_commit_at_utc: "2026-11-29T04:55:00.000000Z",
    snapshot_exported_at_utc: "2026-11-29T05:00:00.000000Z",
    pointer_published_at_utc: "2026-11-29T05:01:00.000000Z",
    historical_forecast_count: 1,
  },
  summary: staleSummary,
  freshness: {
    max_age_seconds: 5400,
    source_age_seconds: 6000,
    source_retrieval_age_seconds: 5940,
    delta_commit_age_seconds: 5700,
    snapshot_age_seconds: 5401,
  },
  integrity: {
    state: "PASS",
    pointer_sha256: "c".repeat(64),
    manifest_sha256: "b".repeat(64),
    summary_sha256: "d".repeat(64),
  },
};

const timelineResponse = {
  schema_version: "weather-live-timeline-response/v2",
  run_id: LIVE_WEATHER_RUN_ID,
  snapshot_id: `delta-v3-${"c".repeat(20)}`,
  delta_table_version: 3,
  location_id: "loc-01",
  historical_record_count: 1,
  delivered_record_count: 1,
  record_limit: 64,
  next_cursor: null,
  forecasts: staleEnvelope.snapshot.forecasts,
  integrity: {
    state: "PASS",
    manifest_sha256: "b".repeat(64),
    index_root_sha256: "e".repeat(64),
    page_sha256: "f".repeat(64),
  },
};

function mockLiveResponses(summary: unknown) {
  vi.mocked(fetch).mockImplementation(async (input) => {
    const url = String(input);
    const body = url.includes("/bounded/timeline")
      ? timelineResponse
      : url.endsWith("/diagnostics")
        ? {}
        : summary;
    return new Response(JSON.stringify(body), {
      status: 200,
      headers: { "Content-Type": "application/json" },
    });
  });
}

beforeEach(() => {
  vi.stubGlobal("fetch", vi.fn());
});

afterEach(() => {
  cleanup();
  vi.unstubAllGlobals();
});

describe("LiveWeatherPanel delivery status", () => {
  test("renders an R2 credential failure without claiming source freshness", async () => {
    mockLiveResponses(unavailableR2);
    render(<LiveWeatherPanel />);

    expect(await screen.findByText(/R2 reader chưa được cấu hình credentials/)).toBeInTheDocument();
    expect(screen.getByText(/UNAVAILABLE · Chưa có V2 snapshot khả dụng/)).toBeInTheDocument();
  });

  test("shows R2 source mode and marks an old snapshot STALE", async () => {
    mockLiveResponses(staleV2);
    render(<LiveWeatherPanel />);

    expect(
      await screen.findByText(/STALE · Source hoặc snapshot vượt ngưỡng freshness hiện hành/),
    ).toBeInTheDocument();
    expect(screen.getByText("R2")).toBeInTheDocument();
    expect(screen.getByText("1.7 giờ")).toBeInTheDocument();
  });

  test("clears previous freshness when the dashboard API request fails", async () => {
    vi.mocked(fetch).mockRejectedValue(new Error("network failure"));
    render(<LiveWeatherPanel />);

    expect(await screen.findByText(/Không lấy được phản hồi từ dashboard API/)).toBeInTheDocument();
    expect(screen.queryByText(/FRESH · Snapshot/)).not.toBeInTheDocument();
  });
});
