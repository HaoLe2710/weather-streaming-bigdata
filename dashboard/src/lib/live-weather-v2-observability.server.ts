import "server-only";

import {
  buildLiveWeatherObservability,
  configuredFreshnessThreshold,
  loadLiveWeatherStatusSidecar,
  type StatusSidecarRead,
} from "@/lib/live-weather-observability.server";
import type { LiveWeatherObservability } from "@/lib/live-weather-observability-schema";
import type { LiveWeatherEnvelope } from "@/lib/live-weather-schema";
import { LIVE_WEATHER_RUN_ID } from "@/lib/live-weather-schema";
import { loadLiveWeatherV2Summary } from "@/lib/live-weather-v2.server";

function diagnosticEnvelope(
  result: Awaited<ReturnType<typeof loadLiveWeatherV2Summary>>,
): LiveWeatherEnvelope {
  if (result.state === "UNAVAILABLE" || !result.snapshot || !result.summary || !result.freshness) {
    return {
      state: "UNAVAILABLE",
      source_mode: result.source_mode,
      received_at_utc: result.received_at_utc,
      reason: result.reason ?? "R2_UNAVAILABLE",
    } as LiveWeatherEnvelope;
  }

  const summary = result.summary;
  const snapshot = {
    schema_version: "weather-live-forecast-snapshot/v1",
    snapshot_id: result.snapshot.snapshot_id,
    run_id: LIVE_WEATHER_RUN_ID,
    snapshot_exported_at_utc: result.snapshot.snapshot_exported_at_utc,
    delta_table_version: result.snapshot.delta_table_version,
    delta_commit_at_utc: result.snapshot.delta_commit_at_utc,
    record_count: result.snapshot.historical_forecast_count,
    latest_source_timestamp_utc: summary.freshness.latest_source_timestamp_utc,
    latest_source_retrieved_at_utc: summary.freshness.latest_source_retrieved_at_utc,
    freshness: {
      max_age_seconds: summary.freshness.max_age_seconds,
      source_age_seconds_at_export: summary.freshness.source_age_seconds_at_export,
      source_retrieval_age_seconds_at_export:
        summary.freshness.source_retrieval_age_seconds_at_export,
      state_at_export: summary.freshness.state_at_export,
    },
  };
  return {
    state: result.state as "FRESH" | "STALE" | "EMPTY",
    source_mode: result.source_mode as "LOCAL" | "R2",
    received_at_utc: result.received_at_utc,
    freshness: {
      max_age_seconds: result.freshness.max_age_seconds,
      snapshot_age_seconds: result.freshness.snapshot_age_seconds ?? 0,
      source_age_seconds: result.freshness.source_age_seconds,
      source_retrieval_age_seconds: result.freshness.source_retrieval_age_seconds,
    },
    integrity: {
      snapshot_sha256: null,
      manifest_sha256: result.integrity.manifest_sha256,
    },
    snapshot,
  } as unknown as LiveWeatherEnvelope;
}

function ageSeconds(timestamp: string | null, now: Date): number | null {
  if (!timestamp) return null;
  const age = (now.getTime() - Date.parse(timestamp)) / 1_000;
  return !Number.isFinite(age) || age < -60 ? null : Math.max(0, age);
}

function applyV2DeliveryEvidence(
  diagnostics: LiveWeatherObservability,
  result: Awaited<ReturnType<typeof loadLiveWeatherV2Summary>>,
  statusRead: StatusSidecarRead,
  now: Date,
): LiveWeatherObservability {
  if (result.state === "UNAVAILABLE" || !result.snapshot) return diagnostics;
  const status = statusRead.state === "AVAILABLE" ? statusRead.status : null;
  const publishedAt = result.snapshot.pointer_published_at_utc;
  const deliveryAge = ageSeconds(publishedAt, now);
  const reportAge = status ? ageSeconds(status.reported_at_utc, now) : null;
  const reportFresh = Boolean(
    status && reportAge !== null && reportAge <= status.ttl_seconds.reporting,
  );
  const observedVersion = reportFresh ? (status?.delta.observed_version ?? null) : null;
  const publishedVersion = result.snapshot.delta_table_version;
  let deliveryState: LiveWeatherObservability["delivery"]["state"] = "UNKNOWN";
  let reasonCodes: string[] = [];
  if (statusRead.state === "INTEGRITY_ERROR") {
    reasonCodes = ["STATUS_INTEGRITY_FAILURE"];
  } else if (!reportFresh || observedVersion === null) {
    reasonCodes = [
      status
        ? "STATUS_REPORTING_EXPIRED"
        : statusRead.state === "UNKNOWN"
          ? statusRead.reason_code
          : "TELEMETRY_MISSING",
    ];
  } else if (observedVersion > publishedVersion) {
    deliveryState = "DELIVERY_LAGGING";
    reasonCodes = ["OBSERVED_DELTA_AHEAD_OF_R2_POINTER"];
  } else if (observedVersion === publishedVersion && deliveryAge !== null) {
    deliveryState = "CURRENT";
  } else {
    reasonCodes = [deliveryAge === null ? "V2_POINTER_CLOCK_SKEW" : "V2_POINTER_AHEAD_OF_STATUS"];
  }
  if (deliveryAge === null && deliveryState === "CURRENT") {
    deliveryState = "UNKNOWN";
    reasonCodes = ["V2_POINTER_CLOCK_SKEW"];
  }
  return {
    ...diagnostics,
    delivery: {
      ...diagnostics.delivery,
      state: deliveryState,
      reason_codes: reasonCodes,
      observed_delta_version: status?.delta.observed_version ?? null,
      published_delta_version: publishedVersion,
      last_successful_delivery_at_utc: publishedAt,
      last_pointer_confirmed_at_utc: publishedAt,
      delivery_age_seconds: deliveryAge,
    },
  };
}

export async function loadLiveWeatherV2Observability(
  options: {
    now?: Date;
    source?: "local" | "r2";
    root?: string;
    remoteReader?: (key: string, maxBytes: number) => Promise<Buffer>;
  } = {},
): Promise<LiveWeatherObservability> {
  const now = options.now ?? new Date();
  const [summary, statusRead] = await Promise.all([
    loadLiveWeatherV2Summary(options),
    loadLiveWeatherStatusSidecar(options),
  ]);
  const diagnostics = buildLiveWeatherObservability(
    diagnosticEnvelope(summary),
    statusRead,
    now,
    configuredFreshnessThreshold(),
  );
  return applyV2DeliveryEvidence(diagnostics, summary, statusRead, now);
}
