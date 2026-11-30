import { z } from "zod";

export const LIVE_WEATHER_RUN_ID = "20261128T184335Z-dashboard-live-t2h";
export const LIVE_WEATHER_TOPIC =
  "weather.hourly.observations.t2h.prospective.20261128T184335Z-dashboard-live-t2h.v1";
export const LIVE_WEATHER_MODEL_ID = "WEATHER_XGBOOST_GLOBAL_T2H_V1_1";
export const LIVE_WEATHER_MODEL_SHA256 =
  "bd5ee153b2709ac661557bdd11f8322b80de1264c65a27d1d6c79fbcf63ee66a";
export const LIVE_WEATHER_FEATURE_SET_ID = "WEATHER_FORECAST_FE_T2H_V1_1";
export const LIVE_WEATHER_FEATURE_SHA256 =
  "20a5d2fb56d9b7231f4c43b39ad7a833298d76b1bfd0f127b2b251c57e5d7fd2";
export const LIVE_WEATHER_PROVIDER_ENDPOINT = "https://api.open-meteo.com/v1/forecast";

const utcTimestamp = z.string().datetime({ offset: false });
const sha256 = z.string().regex(/^[a-f0-9]{64}$/u);

function epochSecondsUtc(value: string): number {
  const fraction = value.match(/\.(\d+)Z$/u)?.[1];
  const wholeSeconds = Date.parse(value.replace(/\.\d+Z$/u, "Z")) / 1000;
  return wholeSeconds + (fraction ? Number(`0.${fraction}`) : 0);
}

export const LiveWeatherForecastSchema = z
  .object({
    forecast_id: sha256,
    run_id: z.literal(LIVE_WEATHER_RUN_ID),
    location_id: z.string().min(1).max(128),
    feature_time_utc: utcTimestamp,
    target_time_utc: utcTimestamp,
    inference_time_utc: utcTimestamp,
    forecast_persisted_at_utc: utcTimestamp,
    source_timestamp_utc: utcTimestamp,
    source_retrieved_at_utc: utcTimestamp,
    prediction_temperature_c: z.number().finite(),
    forecast_horizon_hours: z.literal(2),
    forecast_horizon_seconds: z.literal(7200),
    forecast_lead_seconds: z.number().positive().finite(),
    model_id: z.literal(LIVE_WEATHER_MODEL_ID),
    model_sha256: z.literal(LIVE_WEATHER_MODEL_SHA256),
    feature_set_id: z.literal(LIVE_WEATHER_FEATURE_SET_ID),
    feature_list_sha256: z.literal(LIVE_WEATHER_FEATURE_SHA256),
    feature_count: z.literal(73),
    provider: z.literal("Open-Meteo"),
    provider_endpoint: z.literal(LIVE_WEATHER_PROVIDER_ENDPOINT),
    provider_model: z.literal("ecmwf_ifs"),
    source: z.literal("OPEN_METEO_LIVE_HOURLY"),
    source_event_id: z.string().min(1).max(256),
    persistence_receipt_kind: z.enum(["NEW_DELTA_WRITE", "RECOVERED_POST_MERGE_CONFIRMATION"]),
    persistence_record_sha256: sha256,
    minimum_useful_lead_seconds: z.number().int().nonnegative().nullable(),
    minimum_useful_lead_met: z.boolean().nullable(),
  })
  .strict();

export const LiveWeatherSnapshotSchema = z
  .object({
    schema_version: z.literal("weather-live-forecast-snapshot/v1"),
    snapshot_id: z.string().regex(/^delta-v\d+-[a-f0-9]{20}$/u),
    run_id: z.literal(LIVE_WEATHER_RUN_ID),
    snapshot_exported_at_utc: utcTimestamp,
    delta_table_version: z.number().int().nonnegative(),
    delta_commit_at_utc: utcTimestamp,
    record_count: z.number().int().nonnegative(),
    latest_source_timestamp_utc: utcTimestamp.nullable(),
    latest_source_retrieved_at_utc: utcTimestamp.nullable(),
    freshness: z
      .object({
        max_age_seconds: z.literal(5400),
        source_age_seconds_at_export: z.number().nonnegative().finite().nullable(),
        source_retrieval_age_seconds_at_export: z.number().nonnegative().finite().nullable(),
        state_at_export: z.enum(["FRESH", "STALE", "UNKNOWN"]),
      })
      .strict(),
    source: z
      .object({
        snapshot_origin: z.literal("AZURE_READ_ONLY_DELTA_EXPORT"),
        execution_origin: z.literal("LIVE_PROSPECTIVE"),
        topic: z.literal(LIVE_WEATHER_TOPIC),
        provider: z.literal("Open-Meteo"),
        provider_endpoint: z.literal(LIVE_WEATHER_PROVIDER_ENDPOINT),
        provider_model: z.literal("ecmwf_ifs"),
        reference_semantics: z.literal("modeled provider forecast; not station observations"),
      })
      .strict(),
    model_contract: z
      .object({
        model_id: z.literal(LIVE_WEATHER_MODEL_ID),
        model_sha256: z.literal(LIVE_WEATHER_MODEL_SHA256),
        feature_set_id: z.literal(LIVE_WEATHER_FEATURE_SET_ID),
        feature_list_sha256: z.literal(LIVE_WEATHER_FEATURE_SHA256),
        feature_count: z.literal(73),
        forecast_horizon_hours: z.literal(2),
      })
      .strict(),
    forecasts: z.array(LiveWeatherForecastSchema),
  })
  .strict()
  .superRefine((snapshot, context) => {
    if (snapshot.record_count !== snapshot.forecasts.length) {
      context.addIssue({ code: "custom", message: "record_count does not match forecasts length" });
    }
    const ids = new Set<string>();
    const slots = new Set<string>();
    for (const [index, forecast] of snapshot.forecasts.entries()) {
      if (ids.has(forecast.forecast_id)) {
        context.addIssue({
          code: "custom",
          path: ["forecasts", index, "forecast_id"],
          message: "duplicate forecast identity",
        });
      }
      ids.add(forecast.forecast_id);
      const slot = `${forecast.location_id}\u0000${forecast.target_time_utc}`;
      if (slots.has(slot)) {
        context.addIssue({
          code: "custom",
          path: ["forecasts", index, "target_time_utc"],
          message: "duplicate location and target slot",
        });
      }
      slots.add(slot);
      if (
        Math.abs(
          epochSecondsUtc(forecast.target_time_utc) -
            epochSecondsUtc(forecast.feature_time_utc) -
            7_200,
        ) > 0.000001
      ) {
        context.addIssue({
          code: "custom",
          path: ["forecasts", index, "target_time_utc"],
          message: "target must be exactly two hours after feature time",
        });
      }
      if (
        Math.abs(
          epochSecondsUtc(forecast.target_time_utc) -
            epochSecondsUtc(forecast.inference_time_utc) -
            forecast.forecast_lead_seconds,
        ) > 0.000001
      ) {
        context.addIssue({
          code: "custom",
          path: ["forecasts", index, "forecast_lead_seconds"],
          message: "lead time must equal target time minus inference time",
        });
      }
      if (
        forecast.source_timestamp_utc !== forecast.feature_time_utc ||
        epochSecondsUtc(forecast.source_retrieved_at_utc) >
          epochSecondsUtc(forecast.inference_time_utc) ||
        epochSecondsUtc(forecast.inference_time_utc) >= epochSecondsUtc(forecast.target_time_utc) ||
        epochSecondsUtc(forecast.forecast_persisted_at_utc) <
          epochSecondsUtc(forecast.inference_time_utc)
      ) {
        context.addIssue({
          code: "custom",
          path: ["forecasts", index],
          message:
            "forecast source, inference, target, and persistence timestamps are inconsistent",
        });
      }
    }
    if (snapshot.record_count > 0) {
      const latestSourceSeconds = Math.max(
        ...snapshot.forecasts.map((forecast) => epochSecondsUtc(forecast.source_timestamp_utc)),
      );
      const latestSourceForecasts = snapshot.forecasts.filter(
        (forecast) => epochSecondsUtc(forecast.source_timestamp_utc) === latestSourceSeconds,
      );
      if (
        epochSecondsUtc(snapshot.latest_source_timestamp_utc ?? "") !== latestSourceSeconds ||
        !latestSourceForecasts.some(
          (forecast) =>
            forecast.source_retrieved_at_utc === snapshot.latest_source_retrieved_at_utc,
        )
      ) {
        context.addIssue({
          code: "custom",
          path: ["latest_source_timestamp_utc"],
          message: "latest source metadata must identify a forecast in this snapshot",
        });
      }
      const expectedSourceAge =
        epochSecondsUtc(snapshot.snapshot_exported_at_utc) -
        epochSecondsUtc(snapshot.latest_source_timestamp_utc ?? "");
      const expectedRetrievalAge =
        epochSecondsUtc(snapshot.snapshot_exported_at_utc) -
        epochSecondsUtc(snapshot.latest_source_retrieved_at_utc ?? "");
      if (
        Math.abs(
          expectedSourceAge - (snapshot.freshness.source_age_seconds_at_export ?? Number.NaN),
        ) > 0.000001 ||
        Math.abs(
          expectedRetrievalAge -
            (snapshot.freshness.source_retrieval_age_seconds_at_export ?? Number.NaN),
        ) > 0.000001
      ) {
        context.addIssue({
          code: "custom",
          path: ["freshness"],
          message: "freshness age metadata does not match source and export timestamps",
        });
      }
      const expectedFreshnessState =
        Math.max(expectedSourceAge, expectedRetrievalAge) > snapshot.freshness.max_age_seconds
          ? "STALE"
          : "FRESH";
      if (snapshot.freshness.state_at_export !== expectedFreshnessState) {
        context.addIssue({
          code: "custom",
          path: ["freshness", "state_at_export"],
          message: "freshness state does not match source age metadata",
        });
      }
    }
    if (
      snapshot.snapshot_id !==
      `delta-v${snapshot.delta_table_version}-${snapshot.snapshot_id.split("-").at(-1)}`
    ) {
      context.addIssue({
        code: "custom",
        path: ["snapshot_id"],
        message: "snapshot ID version does not match Delta version",
      });
    }
    if (
      epochSecondsUtc(snapshot.delta_commit_at_utc) >
      epochSecondsUtc(snapshot.snapshot_exported_at_utc)
    ) {
      context.addIssue({
        code: "custom",
        path: ["delta_commit_at_utc"],
        message: "Delta commit cannot be after export time",
      });
    }
    if (snapshot.record_count === 0 && snapshot.freshness.state_at_export !== "UNKNOWN") {
      context.addIssue({
        code: "custom",
        path: ["freshness", "state_at_export"],
        message: "empty snapshot freshness must be UNKNOWN",
      });
    }
    if (
      snapshot.record_count === 0 &&
      (snapshot.latest_source_timestamp_utc !== null ||
        snapshot.latest_source_retrieved_at_utc !== null ||
        snapshot.freshness.source_age_seconds_at_export !== null ||
        snapshot.freshness.source_retrieval_age_seconds_at_export !== null)
    ) {
      context.addIssue({
        code: "custom",
        path: ["record_count"],
        message: "empty snapshot cannot claim source freshness timestamps",
      });
    }
    if (snapshot.record_count > 0 && snapshot.freshness.state_at_export === "UNKNOWN") {
      context.addIssue({
        code: "custom",
        path: ["freshness", "state_at_export"],
        message: "non-empty snapshot cannot have unknown freshness",
      });
    }
    if (
      snapshot.record_count > 0 &&
      (snapshot.latest_source_timestamp_utc === null ||
        snapshot.latest_source_retrieved_at_utc === null ||
        snapshot.freshness.source_age_seconds_at_export === null ||
        snapshot.freshness.source_retrieval_age_seconds_at_export === null)
    ) {
      context.addIssue({
        code: "custom",
        path: ["record_count"],
        message: "non-empty snapshot requires source freshness metadata",
      });
    }
  });

export const LiveWeatherManifestSchema = z
  .object({
    schema_version: z.literal("weather-live-forecast-manifest/v1"),
    run_id: z.literal(LIVE_WEATHER_RUN_ID),
    snapshot_id: z.string().regex(/^delta-v\d+-[a-f0-9]{20}$/u),
    delta_table_version: z.number().int().nonnegative(),
    snapshot_exported_at_utc: utcTimestamp,
    record_count: z.number().int().nonnegative(),
    snapshot_bytes: z.number().int().positive(),
    snapshot_sha256: sha256,
  })
  .strict();

export const LiveWeatherPointerSchema = z
  .object({
    schema_version: z.literal("weather-live-forecast-pointer/v1"),
    run_id: z.literal(LIVE_WEATHER_RUN_ID),
    snapshot_id: z.string().regex(/^delta-v\d+-[a-f0-9]{20}$/u),
    delta_table_version: z.number().int().nonnegative(),
    snapshot_exported_at_utc: utcTimestamp,
    manifest_sha256: sha256,
  })
  .strict();

const LiveWeatherAvailableSchema = z
  .object({
    state: z.enum(["FRESH", "STALE", "EMPTY"]),
    source_mode: z.enum(["LOCAL", "R2"]),
    received_at_utc: utcTimestamp,
    freshness: z
      .object({
        max_age_seconds: z.literal(5400),
        snapshot_age_seconds: z.number().nonnegative().finite().nullable(),
        source_age_seconds: z.number().nonnegative().finite().nullable(),
        source_retrieval_age_seconds: z.number().nonnegative().finite().nullable(),
      })
      .strict(),
    integrity: z.object({ snapshot_sha256: sha256, manifest_sha256: sha256 }).strict(),
    snapshot: LiveWeatherSnapshotSchema,
  })
  .strict();

const LiveWeatherUnavailableSchema = z
  .object({
    state: z.literal("UNAVAILABLE"),
    source_mode: z.enum(["LOCAL", "R2", "UNKNOWN"]),
    received_at_utc: utcTimestamp,
    reason: z.enum([
      "SNAPSHOT_NOT_PUBLISHED",
      "INTEGRITY_FAILURE",
      "SOURCE_CONFIGURATION_INVALID",
      "R2_CREDENTIALS_NOT_CONFIGURED",
      "R2_CONFIGURATION_INVALID",
      "R2_UNAUTHORIZED",
      "R2_TIMEOUT",
      "R2_UNAVAILABLE",
    ]),
  })
  .strict();

export const LiveWeatherEnvelopeSchema = z.discriminatedUnion("state", [
  LiveWeatherAvailableSchema,
  LiveWeatherUnavailableSchema,
]);

export type LiveWeatherForecast = z.infer<typeof LiveWeatherForecastSchema>;
export type LiveWeatherSnapshot = z.infer<typeof LiveWeatherSnapshotSchema>;
export type LiveWeatherEnvelope = z.infer<typeof LiveWeatherEnvelopeSchema>;
