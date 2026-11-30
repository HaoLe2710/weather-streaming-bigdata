import { describe, expect, it } from "vitest";
import type { LiveWeatherObservability } from "@/lib/live-weather-observability-schema";
import {
  projectPublicMonitoring,
  unavailablePublicMonitoringSummary,
} from "@/lib/public-monitoring.server";
import { PublicMonitoringSummarySchema } from "@/lib/public-monitoring-schema";

const NOW = "2026-11-29T06:30:00.000Z";

function diagnostics(): LiveWeatherObservability {
  return {
    schema_version: "weather-live-observability/v1",
    run_id: "20261128T184335Z-dashboard-live-t2h",
    received_at_utc: NOW,
    source_mode: "R2",
    data_freshness: {
      state: "SOURCE_STALE",
      reason_codes: ["SOURCE_AGE_EXCEEDS_5400_SECONDS"],
      max_age_seconds: 5400,
      source_age_seconds: 6200,
      source_retrieval_age_seconds: 6140,
      delta_commit_age_seconds: 180,
      snapshot_age_seconds: 90,
    },
    delivery: {
      state: "CURRENT",
      reason_codes: [],
      observed_delta_version: 24,
      published_delta_version: 24,
      delta_observed_at_utc: "2026-11-29T06:27:00.000Z",
      last_successful_delivery_at_utc: "2026-11-29T06:20:00.000Z",
      last_pointer_confirmed_at_utc: "2026-11-29T06:28:00.000Z",
      delivery_age_seconds: 600,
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
        observed_at_utc: "2026-11-29T06:27:00.000Z",
        age_seconds: 180,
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
      state: "PASS",
      reason_code: null,
      expected_locations: 63,
      producer_unique_location_hour_keys: 63,
      producer_events_delivered: 63,
      inference_counts: {
        source_rows: 63,
        hourly_canonical_rows: 63,
        feature_ready_rows: 63,
        predicted_rows: 63,
        new_forecast_rows: 63,
      },
    },
    integrity: {
      state: "PASS",
      reason_code: null,
      record_count: 1512,
      snapshot_sha256: "a".repeat(64),
    },
  };
}

describe("public monitoring projection", () => {
  it("keeps source freshness independent from pipeline health and omits integrity hashes", () => {
    const summary = projectPublicMonitoring(diagnostics());

    expect(summary.data_freshness.state).toBe("SOURCE_STALE");
    expect(summary.data_freshness.reason_codes).toContain("SOURCE_AGE_EXCEEDS_THRESHOLD");
    expect(summary.pipeline.state).toBe("HEALTHY");
    expect(summary.delivery.state).toBe("CURRENT");
    expect(summary.integrity.record_count).toBe(1512);
    expect(summary).not.toHaveProperty("integrity.snapshot_sha256");
    expect(summary.alert_records_status).toBe("NOT_PROVIDED_BY_SOURCE");
    expect(PublicMonitoringSummarySchema.safeParse(summary).success).toBe(true);
  });

  it("masks unknown diagnostic text and never reports healthy from an unrecognized reason", () => {
    const source = diagnostics();
    source.pipeline.state = "HEALTHY";
    source.pipeline.reason_codes = ["INTERNAL_TOKEN_DO_NOT_EXPOSE"];

    const summary = projectPublicMonitoring(source);
    const serialized = JSON.stringify(summary);

    expect(summary.pipeline.state).toBe("UNKNOWN");
    expect(summary.telemetry_status).toBe("UNKNOWN");
    expect(summary.pipeline.reason_codes).toEqual(["UNRECOGNIZED_DIAGNOSTIC_CODE"]);
    expect(summary.data_freshness.state).toBe("SOURCE_STALE");
    expect(serialized).not.toContain("INTERNAL_TOKEN_DO_NOT_EXPOSE");
  });

  it("preserves safe-hour cache skip as healthy Producer with unknown Provider", () => {
    const source = diagnostics();
    source.pipeline.state = "UNKNOWN";
    source.pipeline.producer.provider_status = "UNKNOWN";
    source.pipeline.producer.provider_reason_code = "SAFE_HOUR_ALREADY_CACHED";
    source.pipeline.reason_codes = ["SAFE_HOUR_ALREADY_CACHED"];

    const summary = projectPublicMonitoring(source);

    expect(summary.pipeline.producer.state).toBe("HEALTHY");
    expect(summary.pipeline.producer.provider_status).toBe("UNKNOWN");
    expect(summary.pipeline.producer.provider_reason_code).toBe("SAFE_HOUR_ALREADY_CACHED");
    expect(summary.pipeline.state).toBe("UNKNOWN");
  });

  it("does not let a healthy publisher mask forecast integrity failure", () => {
    const source = diagnostics();
    source.integrity.state = "INTEGRITY_ERROR";
    source.integrity.reason_code = "SNAPSHOT_INTEGRITY_FAILURE";

    const summary = projectPublicMonitoring(source);
    expect(summary.integrity.state).toBe("INTEGRITY_ERROR");
    expect(summary.pipeline.state).toBe("HEALTHY");
  });

  it("fails closed with a bounded UNKNOWN summary when the telemetry source is unavailable", () => {
    const summary = unavailablePublicMonitoringSummary(new Date(NOW));
    expect(summary.telemetry_status).toBe("UNAVAILABLE");
    expect(summary.pipeline.state).toBe("UNKNOWN");
    expect(summary.data_freshness.state).toBe("UNAVAILABLE");
    expect(summary.integrity.state).toBe("UNKNOWN");
    expect(PublicMonitoringSummarySchema.safeParse(summary).success).toBe(true);
  });
});
