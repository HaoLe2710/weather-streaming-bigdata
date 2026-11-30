import { describe, expect, test } from "vitest";
import {
  LIVE_WEATHER_FEATURE_SHA256,
  LIVE_WEATHER_MODEL_SHA256,
  LIVE_WEATHER_RUN_ID,
  LIVE_WEATHER_TOPIC,
  LiveWeatherEnvelopeSchema,
  LiveWeatherSnapshotSchema,
} from "@/lib/live-weather-schema";

const forecast = {
  forecast_id: "a".repeat(64),
  run_id: LIVE_WEATHER_RUN_ID,
  location_id: "loc-01",
  feature_time_utc: "2026-11-28T16:00:00.000000Z",
  target_time_utc: "2026-11-28T18:00:00.000000Z",
  inference_time_utc: "2026-11-28T16:04:00.000000Z",
  forecast_persisted_at_utc: "2026-11-28T16:04:01.000000Z",
  source_timestamp_utc: "2026-11-28T16:00:00.000000Z",
  source_retrieved_at_utc: "2026-11-28T16:01:00.000000Z",
  prediction_temperature_c: 28.75,
  forecast_horizon_hours: 2,
  forecast_horizon_seconds: 7200,
  forecast_lead_seconds: 6960,
  model_id: "WEATHER_XGBOOST_GLOBAL_T2H_V1_1",
  model_sha256: LIVE_WEATHER_MODEL_SHA256,
  feature_set_id: "WEATHER_FORECAST_FE_T2H_V1_1",
  feature_list_sha256: LIVE_WEATHER_FEATURE_SHA256,
  feature_count: 73,
  provider: "Open-Meteo",
  provider_endpoint: "https://api.open-meteo.com/v1/forecast",
  provider_model: "ecmwf_ifs",
  source: "OPEN_METEO_LIVE_HOURLY",
  source_event_id: "event-loc-01-16",
  persistence_receipt_kind: "NEW_DELTA_WRITE",
  persistence_record_sha256: "b".repeat(64),
  minimum_useful_lead_seconds: 3600,
  minimum_useful_lead_met: true,
};

function snapshot(overrides: Record<string, unknown> = {}) {
  return {
    schema_version: "weather-live-forecast-snapshot/v1",
    snapshot_id: `delta-v3-${"c".repeat(20)}`,
    run_id: LIVE_WEATHER_RUN_ID,
    snapshot_exported_at_utc: "2026-11-28T17:00:00.000000Z",
    delta_table_version: 3,
    delta_commit_at_utc: "2026-11-28T16:10:00.000000Z",
    record_count: 1,
    latest_source_timestamp_utc: "2026-11-28T16:00:00.000000Z",
    latest_source_retrieved_at_utc: "2026-11-28T16:01:00.000000Z",
    freshness: {
      max_age_seconds: 5400,
      source_age_seconds_at_export: 3600,
      source_retrieval_age_seconds_at_export: 3540,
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
      model_sha256: LIVE_WEATHER_MODEL_SHA256,
      feature_set_id: "WEATHER_FORECAST_FE_T2H_V1_1",
      feature_list_sha256: LIVE_WEATHER_FEATURE_SHA256,
      feature_count: 73,
      forecast_horizon_hours: 2,
    },
    forecasts: [forecast],
    ...overrides,
  };
}

describe("live weather snapshot contract", () => {
  test("accepts only the approved run, model, provider and UTC forecast contract", () => {
    expect(LiveWeatherSnapshotSchema.safeParse(snapshot()).success).toBe(true);
    expect(
      LiveWeatherEnvelopeSchema.safeParse({
        state: "UNAVAILABLE",
        source_mode: "LOCAL",
        received_at_utc: "2026-11-28T17:00:00.000Z",
        reason: "SNAPSHOT_NOT_PUBLISHED",
      }).success,
    ).toBe(true);
  });

  test("rejects non-UTC timestamps, model drift, unknown fields and wrong run identity", () => {
    expect(
      LiveWeatherSnapshotSchema.safeParse(
        snapshot({
          forecasts: [{ ...forecast, feature_time_utc: "2026-11-28T23:00:00+07:00" }],
        }),
      ).success,
    ).toBe(false);
    expect(
      LiveWeatherSnapshotSchema.safeParse(
        snapshot({
          forecasts: [{ ...forecast, feature_time_utc: "2026-99-99T16:00:00.000000Z" }],
        }),
      ).success,
    ).toBe(false);
    expect(
      LiveWeatherSnapshotSchema.safeParse(
        snapshot({
          forecasts: [{ ...forecast, model_sha256: "0".repeat(64) }],
        }),
      ).success,
    ).toBe(false);
    expect(LiveWeatherSnapshotSchema.safeParse(snapshot({ run_id: "another-run" })).success).toBe(
      false,
    );
    expect(
      LiveWeatherSnapshotSchema.safeParse({ ...snapshot(), azure_host: "private-host" }).success,
    ).toBe(false);
  });

  test("accepts Spark microsecond lead-time precision within JavaScript millisecond precision", () => {
    const preciseForecast = {
      ...forecast,
      inference_time_utc: "2026-11-28T16:04:00.123456Z",
      forecast_persisted_at_utc: "2026-11-28T16:04:01.000000Z",
      forecast_lead_seconds: 6_959.876544,
    };
    expect(
      LiveWeatherSnapshotSchema.safeParse(snapshot({ forecasts: [preciseForecast] })).success,
    ).toBe(true);
  });

  test("rejects duplicate forecast identities and duplicate location-target slots", () => {
    const duplicateId = { ...forecast, source_event_id: "second" };
    expect(
      LiveWeatherSnapshotSchema.safeParse(
        snapshot({ record_count: 2, forecasts: [forecast, duplicateId] }),
      ).success,
    ).toBe(false);

    const duplicateSlot = { ...forecast, forecast_id: "d".repeat(64), location_id: "loc-01" };
    expect(
      LiveWeatherSnapshotSchema.safeParse(
        snapshot({ record_count: 2, forecasts: [forecast, duplicateSlot] }),
      ).success,
    ).toBe(false);
  });

  test("requires empty snapshots to disclose no source timestamp and unknown export freshness", () => {
    const empty = snapshot({
      record_count: 0,
      latest_source_timestamp_utc: null,
      latest_source_retrieved_at_utc: null,
      freshness: {
        max_age_seconds: 5400,
        source_age_seconds_at_export: null,
        source_retrieval_age_seconds_at_export: null,
        state_at_export: "UNKNOWN",
      },
      forecasts: [],
    });
    expect(LiveWeatherSnapshotSchema.safeParse(empty).success).toBe(true);
    expect(
      LiveWeatherSnapshotSchema.safeParse(snapshot({ record_count: 0, forecasts: [] })).success,
    ).toBe(false);
  });
});
