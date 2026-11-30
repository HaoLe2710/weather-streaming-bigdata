import { createHash } from "node:crypto";
import { mkdir, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import path from "node:path";
import { describe, expect, test } from "vitest";
import {
  buildLiveWeatherObservability,
  configuredFreshnessThreshold,
  loadLiveWeatherStatusSidecar,
  parseLiveWeatherStatusSidecar,
} from "@/lib/live-weather-observability.server";
import type { LiveWeatherStatusSidecar } from "@/lib/live-weather-observability-schema";
import {
  LIVE_WEATHER_RUN_ID,
  LIVE_WEATHER_TOPIC,
  type LiveWeatherEnvelope,
} from "@/lib/live-weather-schema";

const NOW = new Date("2026-11-29T06:30:00.000Z");
type AvailableSnapshot = Exclude<LiveWeatherEnvelope, { state: "UNAVAILABLE" }>;

function reasonCode(
  value: Awaited<ReturnType<typeof loadLiveWeatherStatusSidecar>>,
): string | null {
  return value.state === "AVAILABLE" ? null : value.reason_code;
}

function canonicalJson(value: unknown): string {
  if (Array.isArray(value)) return `[${value.map(canonicalJson).join(",")}]`;
  if (value && typeof value === "object") {
    const record = value as Record<string, unknown>;
    return `{${Object.keys(record)
      .sort()
      .map((key) => `${JSON.stringify(key)}:${canonicalJson(record[key])}`)
      .join(",")}}`;
  }
  return JSON.stringify(value) ?? "null";
}

function seal(status: Omit<LiveWeatherStatusSidecar, "status_sha256">): LiveWeatherStatusSidecar {
  return {
    ...status,
    status_sha256: createHash("sha256").update(canonicalJson(status)).digest("hex"),
  };
}

function status(overrides: Partial<LiveWeatherStatusSidecar> = {}): LiveWeatherStatusSidecar {
  return seal({
    schema_version: "weather-live-delivery-status/v1",
    run_id: LIVE_WEATHER_RUN_ID,
    execution_id: "00000000-0000-4000-8000-000000000001",
    reported_at_utc: "2026-11-29T06:29:00.000Z",
    execution_status: "NO_CHANGE",
    error_category: null,
    component_health: "HEALTHY",
    reason_codes: [],
    ttl_seconds: { reporting: 1200, producer: 900, inference: 7200 },
    timestamps: {
      latest_source_timestamp_utc: "2026-11-29T04:45:00.000Z",
      latest_source_retrieved_at_utc: "2026-11-29T04:46:00.000Z",
      delta_commit_at_utc: "2026-11-29T06:20:00.000Z",
      snapshot_exported_at_utc: "2026-11-29T06:28:00.000Z",
      delta_observed_at_utc: "2026-11-29T06:29:00.000Z",
      published_pointer_observed_at_utc: "2026-11-29T06:29:00.000Z",
      last_successful_delivery_at_utc: "2026-11-29T06:00:00.000Z",
      last_pointer_confirmed_at_utc: "2026-11-29T06:29:00.000Z",
    },
    delta: { observed_version: 16, published_version: 16 },
    delivery: {
      state: "CURRENT",
      pointer_status: "ALREADY_CURRENT",
      remote_verification_status: "SKIPPED",
    },
    resource_guard: { status: "PASS", cpu_percent: 12, memory_percent: 24 },
    completeness: {
      state: "PASS",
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
      reason_code: null,
    },
    components: {
      producer: {
        state: "HEALTHY",
        reason_code: null,
        provider_status: "HEALTHY",
        provider_reason_code: null,
        observed_at_utc: "2026-11-29T06:28:00.000Z",
        safe_hour_utc: "2026-11-29T05:00:00.000Z",
        requested_locations: 63,
        successful_locations: 63,
        failed_location_count: 0,
        events_enqueued: 0,
        events_delivered: 0,
        delivery_failure_count: 0,
        producer_flush_remaining: 0,
        same_hour_cache_skips: 63,
        unique_location_hour_keys: 0,
        api_request_count: 0,
      },
      inference: {
        state: "HEALTHY",
        reason_code: null,
        observed_at_utc: "2026-11-29T06:25:00.000Z",
        container_status: "RUNNING",
        batch_id: 42,
        source_rows: 63,
        hourly_canonical_rows: 63,
        feature_ready_rows: 63,
        predicted_rows: 63,
        new_forecast_rows: 63,
        duplicate_conflict_keys: 0,
        gap_in_history_rows: 0,
        invalid_provenance_rows: 0,
        nonpositive_live_lead_rows: 0,
        rejected_rows: 0,
      },
      publisher: {
        state: "HEALTHY",
        reason_code: null,
        observed_at_utc: "2026-11-29T06:29:00.000Z",
        execution_status: "NO_CHANGE",
        pointer_status: "ALREADY_CURRENT",
        remote_verification_status: "SKIPPED",
        resource_guard_status: "PASS",
      },
    },
    ...overrides,
  } as Omit<LiveWeatherStatusSidecar, "status_sha256">);
}

function snapshot(overrides: Partial<AvailableSnapshot> = {}): AvailableSnapshot {
  const fresh: AvailableSnapshot = {
    state: "FRESH",
    source_mode: "R2",
    received_at_utc: NOW.toISOString(),
    freshness: {
      max_age_seconds: 5400,
      snapshot_age_seconds: 120,
      source_age_seconds: 6300,
      source_retrieval_age_seconds: 6240,
    },
    integrity: { snapshot_sha256: "a".repeat(64), manifest_sha256: "b".repeat(64) },
    snapshot: {
      schema_version: "weather-live-forecast-snapshot/v1",
      snapshot_id: `delta-v16-${"c".repeat(20)}`,
      run_id: LIVE_WEATHER_RUN_ID,
      snapshot_exported_at_utc: "2026-11-29T06:28:00.000Z",
      delta_table_version: 16,
      delta_commit_at_utc: "2026-11-29T06:20:00.000Z",
      record_count: 1008,
      latest_source_timestamp_utc: "2026-11-29T04:45:00.000Z",
      latest_source_retrieved_at_utc: "2026-11-29T04:46:00.000Z",
      freshness: {
        max_age_seconds: 5400,
        source_age_seconds_at_export: 5520,
        source_retrieval_age_seconds_at_export: 5460,
        state_at_export: "STALE",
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
      forecasts: [],
    },
  };
  return { ...fresh, ...overrides } as AvailableSnapshot;
}

function sidecarBytes(value: LiveWeatherStatusSidecar): Buffer {
  return Buffer.from(JSON.stringify(value), "utf8");
}

describe("live weather status sidecar validation", () => {
  test("accepts a checksum-valid sidecar and rejects a tampered or malformed document", () => {
    const valid = status();
    expect(parseLiveWeatherStatusSidecar(sidecarBytes(valid)).state).toBe("AVAILABLE");
    const tampered = { ...valid, component_health: "DEGRADED" };
    expect(parseLiveWeatherStatusSidecar(Buffer.from(JSON.stringify(tampered))).state).toBe(
      "INTEGRITY_ERROR",
    );
    expect(reasonCode(parseLiveWeatherStatusSidecar(Buffer.from("not-json")))).toBe(
      "STATUS_INTEGRITY_FAILURE",
    );
  });

  test("missing sidecar and R2 403, 404, and timeout stay UNKNOWN", async () => {
    const absent = await loadLiveWeatherStatusSidecar({
      source: "r2",
      remoteReader: async () => {
        throw Object.assign(new Error("missing"), { $metadata: { httpStatusCode: 404 } });
      },
    });
    const denied = await loadLiveWeatherStatusSidecar({
      source: "r2",
      remoteReader: async () => {
        throw Object.assign(new Error("denied"), { $metadata: { httpStatusCode: 403 } });
      },
    });
    const timeout = await loadLiveWeatherStatusSidecar({
      source: "r2",
      remoteReader: async () => {
        throw Object.assign(new Error("timeout"), { name: "TimeoutError" });
      },
    });
    expect(reasonCode(absent)).toBe("STATUS_NOT_PUBLISHED");
    expect(reasonCode(denied)).toBe("STATUS_READ_FORBIDDEN");
    expect(reasonCode(timeout)).toBe("STATUS_READ_TIMEOUT");
  });

  test("local mode accepts an explicitly staged real status file and reports missing as UNKNOWN", async () => {
    const root = path.join(tmpdir(), `weather-status-${Date.now()}`, LIVE_WEATHER_RUN_ID);
    const missing = await loadLiveWeatherStatusSidecar({ source: "local", root });
    expect(reasonCode(missing)).toBe("STATUS_NOT_PUBLISHED");
    await mkdir(path.join(root, "status"), { recursive: true });
    await writeFile(path.join(root, "status", "current.json"), sidecarBytes(status()));
    const loaded = await loadLiveWeatherStatusSidecar({ source: "local", root });
    expect(loaded.state).toBe("AVAILABLE");
  });

  test("invalid timestamp syntax is an integrity error while a missing delivery time remains nullable", () => {
    const malformedTimestamp = status({
      timestamps: { ...status().timestamps, delta_observed_at_utc: "yesterday" },
    });
    const missingDeliveryTime = status({
      timestamps: { ...status().timestamps, last_successful_delivery_at_utc: null },
    });
    expect(parseLiveWeatherStatusSidecar(sidecarBytes(malformedTimestamp)).state).toBe(
      "INTEGRITY_ERROR",
    );
    expect(parseLiveWeatherStatusSidecar(sidecarBytes(missingDeliveryTime)).state).toBe(
      "AVAILABLE",
    );
  });
});

describe("buildLiveWeatherObservability", () => {
  test("source can be stale while independently fresh pipeline telemetry remains healthy", () => {
    const diagnostics = buildLiveWeatherObservability(
      snapshot(),
      { state: "AVAILABLE", status: status() },
      NOW,
    );
    expect(diagnostics.data_freshness.state).toBe("SOURCE_STALE");
    expect(diagnostics.pipeline.state).toBe("HEALTHY");
    expect(diagnostics.pipeline.producer.provider_status).toBe("HEALTHY");
    expect(diagnostics.delivery.state).toBe("CURRENT");
    expect(diagnostics.integrity.state).toBe("PASS");
  });

  test("safe-hour cache skip leaves provider and overall pipeline health UNKNOWN", () => {
    const current = status();
    const waitingForNextSafeHour = status({
      component_health: "UNKNOWN",
      components: {
        ...current.components,
        producer: {
          ...current.components.producer,
          provider_status: "UNKNOWN",
          provider_reason_code: "SAFE_HOUR_ALREADY_CACHED",
        },
      },
    });
    const diagnostics = buildLiveWeatherObservability(
      snapshot(),
      { state: "AVAILABLE", status: waitingForNextSafeHour },
      NOW,
    );
    expect(diagnostics.pipeline.producer.state).toBe("HEALTHY");
    expect(diagnostics.pipeline.producer.provider_status).toBe("UNKNOWN");
    expect(diagnostics.pipeline.state).toBe("UNKNOWN");
    expect(diagnostics.pipeline.reason_codes).toContain("SAFE_HOUR_ALREADY_CACHED");
  });

  test("a fresh source and newer observed Delta version reports delivery lag", () => {
    const delayed = status({ delta: { observed_version: 17, published_version: 16 } });
    const freshSnapshot = snapshot({
      snapshot: {
        ...snapshot().snapshot,
        latest_source_timestamp_utc: "2026-11-29T06:00:00.000Z",
        latest_source_retrieved_at_utc: "2026-11-29T06:01:00.000Z",
      },
    });
    const diagnostics = buildLiveWeatherObservability(
      freshSnapshot,
      { state: "AVAILABLE", status: delayed },
      NOW,
    );
    expect(diagnostics.data_freshness.state).toBe("FRESH");
    expect(diagnostics.delivery.state).toBe("DELIVERY_LAGGING");
    expect(diagnostics.pipeline.state).toBe("DEGRADED");
  });

  test("NO_CHANGE heartbeat does not claim a new publication or change current Delta identity", () => {
    const noChange = status({
      execution_status: "NO_CHANGE",
      timestamps: {
        ...status().timestamps,
        last_successful_delivery_at_utc: null,
      },
    });
    const diagnostics = buildLiveWeatherObservability(
      snapshot(),
      { state: "AVAILABLE", status: noChange },
      NOW,
    );
    expect(diagnostics.delivery.state).toBe("CURRENT");
    expect(diagnostics.delivery.last_successful_delivery_at_utc).toBeNull();
    expect(diagnostics.delivery.last_pointer_confirmed_at_utc).toBe("2026-11-29T06:29:00.000Z");
  });

  test("expired report and missing inference batch become UNKNOWN even if the container was up", () => {
    const staleStatus = status({ reported_at_utc: "2026-11-29T05:00:00.000Z" });
    const expired = buildLiveWeatherObservability(
      snapshot(),
      { state: "AVAILABLE", status: staleStatus },
      NOW,
    );
    expect(expired.pipeline.state).toBe("UNKNOWN");
    expect(expired.delivery.state).toBe("UNKNOWN");

    const noBatch = status({
      component_health: "UNKNOWN",
      components: {
        ...status().components,
        inference: {
          ...status().components.inference,
          state: "UNKNOWN",
          reason_code: "INFERENCE_BATCH_MISSING",
          observed_at_utc: null,
        },
      },
    });
    const unknown = buildLiveWeatherObservability(
      snapshot(),
      { state: "AVAILABLE", status: noBatch },
      NOW,
    );
    expect(unknown.pipeline.inference.state).toBe("UNKNOWN");
    expect(unknown.pipeline.inference.container_status).toBe("RUNNING");
    expect(unknown.pipeline.state).toBe("UNKNOWN");
  });

  test("future timestamps cause UNKNOWN instead of future freshness", () => {
    const futureReport = status({ reported_at_utc: "2026-11-29T06:35:00.000Z" });
    const reportDiagnostics = buildLiveWeatherObservability(
      snapshot(),
      { state: "AVAILABLE", status: futureReport },
      NOW,
    );
    expect(reportDiagnostics.pipeline.state).toBe("UNKNOWN");
    const futureSource = snapshot({
      snapshot: {
        ...snapshot().snapshot,
        latest_source_timestamp_utc: "2026-11-29T06:35:00.000Z",
      },
    });
    const dataDiagnostics = buildLiveWeatherObservability(
      futureSource,
      { state: "AVAILABLE", status: status() },
      NOW,
    );
    expect(dataDiagnostics.data_freshness.state).toBe("UNKNOWN");
  });

  test("freshness threshold defaults to 5400 and invalid configuration fails closed", () => {
    expect(configuredFreshnessThreshold(undefined)).toBe(5400);
    expect(configuredFreshnessThreshold("5400")).toBe(5400);
    expect(configuredFreshnessThreshold("forever")).toBeNull();
    const diagnostics = buildLiveWeatherObservability(
      snapshot(),
      { state: "AVAILABLE", status: status() },
      NOW,
      null,
    );
    expect(diagnostics.data_freshness.state).toBe("UNKNOWN");
    expect(diagnostics.data_freshness.max_age_seconds).toBeNull();
    expect(diagnostics.data_freshness.reason_codes).toContain(
      "FRESHNESS_THRESHOLD_CONFIGURATION_INVALID",
    );
  });

  test("snapshot integrity failure is not hidden by healthy publisher telemetry", () => {
    const brokenSnapshot: LiveWeatherEnvelope = {
      state: "UNAVAILABLE",
      source_mode: "R2",
      received_at_utc: NOW.toISOString(),
      reason: "INTEGRITY_FAILURE",
    };
    const diagnostics = buildLiveWeatherObservability(
      brokenSnapshot,
      { state: "AVAILABLE", status: status() },
      NOW,
    );
    expect(diagnostics.integrity.state).toBe("INTEGRITY_ERROR");
    expect(diagnostics.pipeline.state).toBe("HEALTHY");
  });
});
