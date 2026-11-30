import { z } from "zod";
import { LIVE_WEATHER_RUN_ID } from "@/lib/live-weather-schema";

const utcTimestamp = z.string().datetime({ offset: false });
const nullableTimestamp = utcTimestamp.nullable();
const counter = z.number().int().nonnegative().nullable();
const componentState = z.enum(["HEALTHY", "DEGRADED", "UNKNOWN"]);
const statusReason = z
  .string()
  .regex(/^[A-Z][A-Z0-9_]{1,63}$/u)
  .nullable();

const ProducerTelemetrySchema = z
  .object({
    state: componentState,
    reason_code: statusReason,
    provider_status: componentState,
    provider_reason_code: statusReason,
    observed_at_utc: nullableTimestamp,
    safe_hour_utc: nullableTimestamp,
    requested_locations: counter,
    successful_locations: counter,
    failed_location_count: counter,
    events_enqueued: counter,
    events_delivered: counter,
    delivery_failure_count: counter,
    producer_flush_remaining: counter,
    same_hour_cache_skips: counter,
    unique_location_hour_keys: counter,
    api_request_count: counter,
  })
  .strict();

const InferenceTelemetrySchema = z
  .object({
    state: componentState,
    reason_code: statusReason,
    observed_at_utc: nullableTimestamp,
    container_status: z.enum(["RUNNING", "UNAVAILABLE", "UNKNOWN"]),
    batch_id: counter,
    source_rows: counter,
    hourly_canonical_rows: counter,
    feature_ready_rows: counter,
    predicted_rows: counter,
    new_forecast_rows: counter,
    duplicate_conflict_keys: counter,
    gap_in_history_rows: counter,
    invalid_provenance_rows: counter,
    nonpositive_live_lead_rows: counter,
    rejected_rows: counter,
  })
  .strict();

const PublisherTelemetrySchema = z
  .object({
    state: componentState,
    reason_code: statusReason,
    observed_at_utc: nullableTimestamp,
    execution_status: z.enum(["PASS", "NO_CHANGE", "FAIL", "DRY_RUN_PASS", "UNKNOWN"]),
    pointer_status: z.string().regex(/^[A-Z][A-Z0-9_]{1,63}$/u),
    remote_verification_status: z.string().regex(/^[A-Z][A-Z0-9_]{1,63}$/u),
    resource_guard_status: z.enum(["PASS", "FAIL", "UNKNOWN"]),
  })
  .strict();

export const LiveWeatherStatusSidecarSchema = z
  .object({
    schema_version: z.literal("weather-live-delivery-status/v1"),
    run_id: z.literal(LIVE_WEATHER_RUN_ID),
    execution_id: z.string().uuid(),
    reported_at_utc: utcTimestamp,
    execution_status: z.enum(["PASS", "NO_CHANGE", "FAIL", "DRY_RUN_PASS"]),
    error_category: statusReason,
    component_health: componentState,
    reason_codes: z.array(z.string().regex(/^[A-Z][A-Z0-9_]{1,63}$/u)).max(12),
    ttl_seconds: z
      .object({
        reporting: z.number().int().min(300).max(86_400),
        producer: z.number().int().min(120).max(86_400),
        inference: z.number().int().min(600).max(86_400),
      })
      .strict(),
    timestamps: z
      .object({
        latest_source_timestamp_utc: nullableTimestamp,
        latest_source_retrieved_at_utc: nullableTimestamp,
        delta_commit_at_utc: nullableTimestamp,
        snapshot_exported_at_utc: nullableTimestamp,
        delta_observed_at_utc: nullableTimestamp,
        published_pointer_observed_at_utc: nullableTimestamp,
        last_successful_delivery_at_utc: nullableTimestamp,
        last_pointer_confirmed_at_utc: nullableTimestamp,
      })
      .strict(),
    delta: z
      .object({
        observed_version: counter,
        published_version: counter,
      })
      .strict(),
    delivery: z
      .object({
        state: z.enum(["CURRENT", "DEGRADED", "UNKNOWN"]),
        pointer_status: z.string().regex(/^[A-Z][A-Z0-9_]{1,63}$/u),
        remote_verification_status: z.string().regex(/^[A-Z][A-Z0-9_]{1,63}$/u),
      })
      .strict(),
    resource_guard: z
      .object({
        status: z.enum(["PASS", "FAIL", "UNKNOWN"]),
        cpu_percent: z.number().nonnegative().finite().nullable(),
        memory_percent: z.number().nonnegative().finite().nullable(),
      })
      .strict(),
    completeness: z
      .object({
        state: z.enum(["PASS", "DEGRADED", "UNKNOWN"]),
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
        reason_code: statusReason,
      })
      .strict(),
    components: z
      .object({
        producer: ProducerTelemetrySchema,
        inference: InferenceTelemetrySchema,
        publisher: PublisherTelemetrySchema,
      })
      .strict(),
    status_sha256: z.string().regex(/^[a-f0-9]{64}$/u),
  })
  .strict();

const diagnosticReasonCodes = z.array(z.string().regex(/^[A-Z][A-Z0-9_]{1,63}$/u)).max(24);

export const LiveWeatherObservabilitySchema = z
  .object({
    schema_version: z.literal("weather-live-observability/v1"),
    run_id: z.literal(LIVE_WEATHER_RUN_ID),
    received_at_utc: utcTimestamp,
    source_mode: z.enum(["LOCAL", "R2", "UNKNOWN"]),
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
        reason_codes: diagnosticReasonCodes,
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
        reason_codes: diagnosticReasonCodes,
        observed_delta_version: counter,
        published_delta_version: counter,
        delta_observed_at_utc: nullableTimestamp,
        last_successful_delivery_at_utc: nullableTimestamp,
        last_pointer_confirmed_at_utc: nullableTimestamp,
        delivery_age_seconds: z.number().nonnegative().finite().nullable(),
      })
      .strict(),
    pipeline: z
      .object({
        state: componentState,
        reason_codes: diagnosticReasonCodes,
        reported_at_utc: nullableTimestamp,
        reporting_age_seconds: z.number().nonnegative().finite().nullable(),
        producer: z
          .object({
            state: componentState,
            reason_code: statusReason,
            provider_status: componentState,
            provider_reason_code: statusReason,
            observed_at_utc: nullableTimestamp,
            age_seconds: z.number().nonnegative().finite().nullable(),
          })
          .strict(),
        inference: z
          .object({
            state: componentState,
            reason_code: statusReason,
            observed_at_utc: nullableTimestamp,
            age_seconds: z.number().nonnegative().finite().nullable(),
            container_status: z.enum(["RUNNING", "UNAVAILABLE", "UNKNOWN"]),
          })
          .strict(),
        publisher: z
          .object({
            state: componentState,
            reason_code: statusReason,
            observed_at_utc: nullableTimestamp,
            age_seconds: z.number().nonnegative().finite().nullable(),
          })
          .strict(),
      })
      .strict(),
    completeness: z
      .object({
        state: z.enum(["PASS", "DEGRADED", "UNKNOWN"]),
        reason_code: statusReason,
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
        reason_code: statusReason,
        record_count: counter,
        snapshot_sha256: z
          .string()
          .regex(/^[a-f0-9]{64}$/u)
          .nullable(),
      })
      .strict(),
  })
  .strict();

export type LiveWeatherStatusSidecar = z.infer<typeof LiveWeatherStatusSidecarSchema>;
export type LiveWeatherObservability = z.infer<typeof LiveWeatherObservabilitySchema>;
