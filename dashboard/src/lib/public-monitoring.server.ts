import "server-only";

import type { LiveWeatherObservability } from "@/lib/live-weather-observability-schema";
import { LIVE_WEATHER_RUN_ID } from "@/lib/live-weather-schema";
import { loadLiveWeatherV2Observability } from "@/lib/live-weather-v2-observability.server";
import {
  PUBLIC_MONITORING_REASON_CODES,
  type PublicMonitoringSummary,
  PublicMonitoringSummarySchema,
} from "@/lib/public-monitoring-schema";

const knownReasonCodes = new Set<string>(PUBLIC_MONITORING_REASON_CODES);
const unavailableTelemetryReasons = new Set([
  "STATUS_CONFIGURATION_INVALID",
  "STATUS_INTEGRITY_FAILURE",
  "STATUS_READ_FORBIDDEN",
  "STATUS_READ_TIMEOUT",
  "STATUS_READ_UNAVAILABLE",
]);

function safeReason(value: string | null): string | null {
  if (!value) return null;
  if (/^SOURCE_AGE_EXCEEDS_\d+_SECONDS$/u.test(value)) return "SOURCE_AGE_EXCEEDS_THRESHOLD";
  if (/^SNAPSHOT_AGE_EXCEEDS_\d+_SECONDS$/u.test(value)) return "SNAPSHOT_AGE_EXCEEDS_THRESHOLD";
  return knownReasonCodes.has(value) ? value : "UNRECOGNIZED_DIAGNOSTIC_CODE";
}

function safeReasons(values: string[]): string[] {
  return [
    ...new Set(values.map((value) => safeReason(value) ?? "UNRECOGNIZED_DIAGNOSTIC_CODE")),
  ].slice(0, 24);
}

function stateForUnknownReason<T extends string>(state: T, reason: string | null): T | "UNKNOWN" {
  return reason && safeReason(reason) === "UNRECOGNIZED_DIAGNOSTIC_CODE" && state === "HEALTHY"
    ? "UNKNOWN"
    : state;
}

function mapComponent(component: {
  state: "HEALTHY" | "DEGRADED" | "UNKNOWN";
  reason_code: string | null;
  observed_at_utc: string | null;
  age_seconds: number | null;
}) {
  const reason = safeReason(component.reason_code);
  return {
    state: stateForUnknownReason(component.state, component.reason_code),
    reason_code: reason,
    observed_at_utc: component.observed_at_utc,
    age_seconds: component.age_seconds,
  };
}

export function projectPublicMonitoring(
  diagnostics: LiveWeatherObservability,
  observedAt = diagnostics.received_at_utc,
): PublicMonitoringSummary {
  const pipelineReasons = safeReasons(diagnostics.pipeline.reason_codes);
  const dataReasons = safeReasons(diagnostics.data_freshness.reason_codes);
  const deliveryReasons = safeReasons(diagnostics.delivery.reason_codes);
  const pipelineReasonValues = [
    ...diagnostics.pipeline.reason_codes,
    diagnostics.pipeline.producer.reason_code,
    diagnostics.pipeline.producer.provider_reason_code,
    diagnostics.pipeline.inference.reason_code,
    diagnostics.pipeline.publisher.reason_code,
  ].filter((reason): reason is string => Boolean(reason));
  const hasUnknownPipelineReason = pipelineReasonValues.some(
    (reason) => safeReason(reason) === "UNRECOGNIZED_DIAGNOSTIC_CODE",
  );
  const hasUnknownDataReason = diagnostics.data_freshness.reason_codes.some(
    (reason) => safeReason(reason) === "UNRECOGNIZED_DIAGNOSTIC_CODE",
  );
  const hasUnknownDeliveryReason = diagnostics.delivery.reason_codes.some(
    (reason) => safeReason(reason) === "UNRECOGNIZED_DIAGNOSTIC_CODE",
  );
  const hasUnknownCompletenessReason =
    safeReason(diagnostics.completeness.reason_code) === "UNRECOGNIZED_DIAGNOSTIC_CODE";
  const unavailableTelemetry = diagnostics.pipeline.reason_codes.find((reason) =>
    unavailableTelemetryReasons.has(reason),
  );
  const telemetryStatus = unavailableTelemetry
    ? "UNAVAILABLE"
    : diagnostics.pipeline.reported_at_utc
      ? hasUnknownPipelineReason && diagnostics.pipeline.state === "HEALTHY"
        ? "UNKNOWN"
        : "AVAILABLE"
      : "UNKNOWN";
  const telemetryReason = unavailableTelemetry
    ? safeReason(unavailableTelemetry)
    : diagnostics.pipeline.reported_at_utc
      ? hasUnknownPipelineReason
        ? "UNRECOGNIZED_DIAGNOSTIC_CODE"
        : null
      : (pipelineReasons[0] ?? "TELEMETRY_MISSING");

  return PublicMonitoringSummarySchema.parse({
    schema_version: "weather-public-monitoring/v1",
    run_id: LIVE_WEATHER_RUN_ID,
    observed_at_utc: observedAt,
    telemetry_status: telemetryStatus,
    telemetry_reason_code: telemetryReason,
    data_freshness: {
      ...diagnostics.data_freshness,
      reason_codes: dataReasons,
      state:
        hasUnknownDataReason && diagnostics.data_freshness.state === "FRESH"
          ? "UNKNOWN"
          : diagnostics.data_freshness.state,
    },
    delivery: {
      ...diagnostics.delivery,
      reason_codes: deliveryReasons,
      state:
        hasUnknownDeliveryReason && diagnostics.delivery.state === "CURRENT"
          ? "UNKNOWN"
          : diagnostics.delivery.state,
    },
    pipeline: {
      ...diagnostics.pipeline,
      state:
        hasUnknownPipelineReason && diagnostics.pipeline.state === "HEALTHY"
          ? "UNKNOWN"
          : diagnostics.pipeline.state,
      reason_codes: pipelineReasons,
      producer: {
        ...mapComponent(diagnostics.pipeline.producer),
        provider_status: stateForUnknownReason(
          diagnostics.pipeline.producer.provider_status,
          diagnostics.pipeline.producer.provider_reason_code,
        ),
        provider_reason_code: safeReason(diagnostics.pipeline.producer.provider_reason_code),
      },
      inference: {
        ...mapComponent(diagnostics.pipeline.inference),
        container_status: diagnostics.pipeline.inference.container_status,
      },
      publisher: mapComponent(diagnostics.pipeline.publisher),
    },
    completeness: {
      ...diagnostics.completeness,
      reason_code: safeReason(diagnostics.completeness.reason_code),
      state:
        hasUnknownCompletenessReason && diagnostics.completeness.state === "PASS"
          ? "UNKNOWN"
          : diagnostics.completeness.state,
    },
    integrity: {
      state:
        safeReason(diagnostics.integrity.reason_code) === "UNRECOGNIZED_DIAGNOSTIC_CODE" &&
        diagnostics.integrity.state === "PASS"
          ? "UNKNOWN"
          : diagnostics.integrity.state,
      reason_code: safeReason(diagnostics.integrity.reason_code),
      record_count: diagnostics.integrity.record_count,
    },
    alert_records_status: "NOT_PROVIDED_BY_SOURCE",
  });
}

export async function loadPublicMonitoringSummary(): Promise<PublicMonitoringSummary> {
  return projectPublicMonitoring(await loadLiveWeatherV2Observability());
}

export function unavailablePublicMonitoringSummary(now = new Date()): PublicMonitoringSummary {
  const observedAt = now.toISOString();
  const reason = "MONITORING_SOURCE_UNAVAILABLE" as const;
  return PublicMonitoringSummarySchema.parse({
    schema_version: "weather-public-monitoring/v1",
    run_id: LIVE_WEATHER_RUN_ID,
    observed_at_utc: observedAt,
    telemetry_status: "UNAVAILABLE",
    telemetry_reason_code: reason,
    data_freshness: {
      state: "UNAVAILABLE",
      reason_codes: [reason],
      max_age_seconds: null,
      source_age_seconds: null,
      source_retrieval_age_seconds: null,
      delta_commit_age_seconds: null,
      snapshot_age_seconds: null,
    },
    delivery: {
      state: "UNKNOWN",
      reason_codes: [reason],
      observed_delta_version: null,
      published_delta_version: null,
      delta_observed_at_utc: null,
      last_successful_delivery_at_utc: null,
      last_pointer_confirmed_at_utc: null,
      delivery_age_seconds: null,
    },
    pipeline: {
      state: "UNKNOWN",
      reason_codes: [reason],
      reported_at_utc: null,
      reporting_age_seconds: null,
      producer: {
        state: "UNKNOWN",
        reason_code: reason,
        observed_at_utc: null,
        age_seconds: null,
        provider_status: "UNKNOWN",
        provider_reason_code: reason,
      },
      inference: {
        state: "UNKNOWN",
        reason_code: reason,
        observed_at_utc: null,
        age_seconds: null,
        container_status: "UNKNOWN",
      },
      publisher: {
        state: "UNKNOWN",
        reason_code: reason,
        observed_at_utc: null,
        age_seconds: null,
      },
    },
    completeness: {
      state: "UNKNOWN",
      reason_code: reason,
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
    integrity: { state: "UNKNOWN", reason_code: reason, record_count: null },
    alert_records_status: "NOT_PROVIDED_BY_SOURCE",
  });
}
