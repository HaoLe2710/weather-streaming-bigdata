import { z } from "zod";
import { LIVE_WEATHER_RUN_ID } from "@/lib/live-weather-schema";

export const PUBLIC_MONITORING_REASON_CODES = [
  "COMPLETENESS_NOT_PROVABLE_FROM_CURRENT_TELEMETRY",
  "COMPLETENESS_TELEMETRY_UNKNOWN",
  "DELIVERY_LAGGING",
  "DELIVERY_TIMESTAMP_CLOCK_SKEW",
  "DELTA_COMMIT_TIME_MISSING",
  "DELTA_OBSERVATION_UNAVAILABLE_OR_EXPIRED",
  "DELTA_VERSION_UNAVAILABLE",
  "DRY_RUN_HAS_NO_DELIVERY_EVIDENCE",
  "FRESHNESS_THRESHOLD_CONFIGURATION_INVALID",
  "INCOMPLETE_LOCATION_SLOT_BATCH",
  "INFERENCE_BATCH_DEGRADED",
  "INFERENCE_BATCH_HAS_NO_SOURCE_ROWS",
  "INFERENCE_BATCH_MISSING",
  "INFERENCE_TELEMETRY_INVALID",
  "INTEGRITY_FAILURE",
  "LATEST_PUBLISHER_ATTEMPT_FAILED",
  "MONITORING_SOURCE_UNAVAILABLE",
  "NO_NEW_PRODUCER_EVENTS_IN_LATEST_CYCLE",
  "OBSERVED_DELTA_AHEAD_OF_R2_POINTER",
  "OBSERVED_DELTA_BEHIND_R2_POINTER",
  "PRODUCER_CYCLE_FAILED",
  "PRODUCER_SAFE_HOUR_IN_FUTURE",
  "PRODUCER_TELEMETRY_INVALID",
  "PRODUCER_TELEMETRY_MISSING",
  "PRODUCER_TELEMETRY_UNAVAILABLE",
  "PROVIDER_LOCATION_FAILURE",
  "PROVIDER_POLL_DEGRADED",
  "PROVIDER_POLL_NOT_OBSERVED",
  "PUBLISHER_ATTEMPT_FAILED",
  "PUBLISHER_VERIFICATION_INCOMPLETE",
  "R2_CONFIGURATION_INVALID",
  "R2_CREDENTIALS_NOT_CONFIGURED",
  "R2_POINTER_CONFIRMATION_EXPIRED",
  "REQUIRED_TELEMETRY_UNKNOWN",
  "SAFE_HOUR_ALREADY_CACHED",
  "SNAPSHOT_AGE_EXCEEDS_THRESHOLD",
  "SNAPSHOT_HAS_NO_FORECASTS",
  "SNAPSHOT_INTEGRITY_FAILURE",
  "SNAPSHOT_POINTER_VERSION_DISAGREEMENT",
  "SNAPSHOT_TIMESTAMP_CLOCK_SKEW",
  "SOURCE_AGE_EXCEEDS_THRESHOLD",
  "SOURCE_TIMESTAMP_MISSING",
  "STATUS_CONFIGURATION_INVALID",
  "STATUS_INTEGRITY_FAILURE",
  "STATUS_NOT_PUBLISHED",
  "STATUS_READ_FORBIDDEN",
  "STATUS_READ_TIMEOUT",
  "STATUS_READ_UNAVAILABLE",
  "STATUS_REPORTING_CLOCK_SKEW",
  "STATUS_REPORTING_EXPIRED",
  "TELEMETRY_CLOCK_SKEW",
  "TELEMETRY_EXPIRED",
  "TELEMETRY_MISSING",
  "TELEMETRY_NOT_COLLECTED",
  "TELEMETRY_TTL_CONFIGURATION_INVALID",
  "UNRECOGNIZED_DIAGNOSTIC_CODE",
] as const;

const reasonCode = z.enum(PUBLIC_MONITORING_REASON_CODES);
const utcTimestamp = z.string().datetime({ offset: false }).nullable();
const counter = z.number().int().nonnegative().nullable();
const componentState = z.enum(["HEALTHY", "DEGRADED", "UNKNOWN"]);

const component = z
  .object({
    state: componentState,
    reason_code: reasonCode.nullable(),
    observed_at_utc: utcTimestamp,
    age_seconds: z.number().nonnegative().finite().nullable(),
  })
  .strict();

export const PublicMonitoringSummarySchema = z
  .object({
    schema_version: z.literal("weather-public-monitoring/v1"),
    run_id: z.literal(LIVE_WEATHER_RUN_ID),
    observed_at_utc: z.string().datetime({ offset: false }),
    telemetry_status: z.enum(["AVAILABLE", "UNKNOWN", "UNAVAILABLE"]),
    telemetry_reason_code: reasonCode.nullable(),
    data_freshness: z
      .object({
        state: z.enum([
          "FRESH",
          "SOURCE_STALE",
          "SNAPSHOT_STALE",
          "EMPTY",
          "UNAVAILABLE",
          "UNKNOWN",
        ]),
        reason_codes: z.array(reasonCode).max(24),
        max_age_seconds: z.number().int().positive().nullable(),
        source_age_seconds: z.number().nonnegative().finite().nullable(),
        source_retrieval_age_seconds: z.number().nonnegative().finite().nullable(),
        delta_commit_age_seconds: z.number().nonnegative().finite().nullable(),
        snapshot_age_seconds: z.number().nonnegative().finite().nullable(),
      })
      .strict(),
    delivery: z
      .object({
        state: z.enum(["CURRENT", "DELIVERY_LAGGING", "DEGRADED", "UNKNOWN"]),
        reason_codes: z.array(reasonCode).max(24),
        observed_delta_version: counter,
        published_delta_version: counter,
        delta_observed_at_utc: utcTimestamp,
        last_successful_delivery_at_utc: utcTimestamp,
        last_pointer_confirmed_at_utc: utcTimestamp,
        delivery_age_seconds: z.number().nonnegative().finite().nullable(),
      })
      .strict(),
    pipeline: z
      .object({
        state: componentState,
        reason_codes: z.array(reasonCode).max(24),
        reported_at_utc: utcTimestamp,
        reporting_age_seconds: z.number().nonnegative().finite().nullable(),
        producer: component
          .extend({
            provider_status: componentState,
            provider_reason_code: reasonCode.nullable(),
          })
          .strict(),
        inference: component
          .extend({
            container_status: z.enum(["RUNNING", "UNAVAILABLE", "UNKNOWN"]),
          })
          .strict(),
        publisher: component,
      })
      .strict(),
    completeness: z
      .object({
        state: z.enum(["PASS", "DEGRADED", "UNKNOWN"]),
        reason_code: reasonCode.nullable(),
        expected_locations: z.literal(63),
        producer_unique_location_hour_keys: counter,
        producer_events_delivered: counter,
        inference_counts: z
          .object({
            source_rows: counter,
            hourly_canonical_rows: counter,
            feature_ready_rows: counter,
            predicted_rows: counter,
            new_forecast_rows: counter,
          })
          .strict(),
      })
      .strict(),
    integrity: z
      .object({
        state: z.enum(["PASS", "INTEGRITY_ERROR", "UNKNOWN"]),
        reason_code: reasonCode.nullable(),
        record_count: counter,
      })
      .strict(),
    alert_records_status: z.literal("NOT_PROVIDED_BY_SOURCE"),
  })
  .strict();

export type PublicMonitoringSummary = z.infer<typeof PublicMonitoringSummarySchema>;
