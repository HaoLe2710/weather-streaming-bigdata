import "server-only";

import { createHash } from "node:crypto";
import { lstat, readFile } from "node:fs/promises";
import path from "node:path";
import { loadLiveWeatherSnapshot, readLiveWeatherR2Object } from "@/lib/live-weather.server";
import {
  type LiveWeatherObservability,
  LiveWeatherObservabilitySchema,
  type LiveWeatherStatusSidecar,
  LiveWeatherStatusSidecarSchema,
} from "@/lib/live-weather-observability-schema";
import { LIVE_WEATHER_RUN_ID, type LiveWeatherEnvelope } from "@/lib/live-weather-schema";

const MAX_STATUS_BYTES = 16_384;
const MAX_FUTURE_SKEW_SECONDS = 60;
const DEFAULT_STATUS_ROOT = path.resolve(
  /* turbopackIgnore: true */ process.cwd(),
  "../data/runtime/live-weather",
  LIVE_WEATHER_RUN_ID,
);

type StatusReadReason =
  | "STATUS_NOT_PUBLISHED"
  | "STATUS_READ_FORBIDDEN"
  | "STATUS_READ_TIMEOUT"
  | "STATUS_READ_UNAVAILABLE"
  | "STATUS_CONFIGURATION_INVALID"
  | "STATUS_INTEGRITY_FAILURE";
type StatusReader = (key: string, maxBytes: number) => Promise<Buffer>;

export type StatusSidecarRead =
  | { state: "AVAILABLE"; status: LiveWeatherStatusSidecar }
  | { state: "UNKNOWN"; reason_code: Exclude<StatusReadReason, "STATUS_INTEGRITY_FAILURE"> }
  | { state: "INTEGRITY_ERROR"; reason_code: "STATUS_INTEGRITY_FAILURE" };

type StatusLoadOptions = {
  now?: Date;
  source?: "local" | "r2";
  root?: string;
  remoteReader?: StatusReader;
};

type ObservabilityOptions = StatusLoadOptions & {
  snapshotEnvelope?: LiveWeatherEnvelope;
};

function digest(value: Buffer): string {
  return createHash("sha256").update(value).digest("hex");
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

export function parseLiveWeatherStatusSidecar(bytes: Buffer): StatusSidecarRead {
  if (bytes.byteLength > MAX_STATUS_BYTES) {
    return { state: "INTEGRITY_ERROR", reason_code: "STATUS_INTEGRITY_FAILURE" };
  }
  try {
    const parsed = JSON.parse(bytes.toString("utf8")) as Record<string, unknown>;
    if (!parsed || typeof parsed !== "object" || Array.isArray(parsed)) {
      return { state: "INTEGRITY_ERROR", reason_code: "STATUS_INTEGRITY_FAILURE" };
    }
    const { status_sha256: checksum, ...unsigned } = parsed;
    if (
      typeof checksum !== "string" ||
      digest(Buffer.from(canonicalJson(unsigned), "utf8")) !== checksum
    ) {
      return { state: "INTEGRITY_ERROR", reason_code: "STATUS_INTEGRITY_FAILURE" };
    }
    const status = LiveWeatherStatusSidecarSchema.parse(parsed);
    return { state: "AVAILABLE", status };
  } catch {
    return { state: "INTEGRITY_ERROR", reason_code: "STATUS_INTEGRITY_FAILURE" };
  }
}

function statusReadReason(error: unknown): StatusReadReason {
  const value = error as {
    reason?: string;
    name?: string;
    Code?: string;
    message?: string;
    $metadata?: { httpStatusCode?: number };
  };
  if (value?.reason === "R2_CREDENTIALS_NOT_CONFIGURED") return "STATUS_CONFIGURATION_INVALID";
  if (value?.reason === "R2_CONFIGURATION_INVALID") return "STATUS_CONFIGURATION_INVALID";
  const status = value?.$metadata?.httpStatusCode;
  const code = String(value?.Code ?? value?.name ?? "").toLowerCase();
  if (status === 404 || code === "nosuchkey" || code === "notfound") return "STATUS_NOT_PUBLISHED";
  if (status === 401 || status === 403 || code.includes("accessdenied"))
    return "STATUS_READ_FORBIDDEN";
  if (code.includes("timeout") || code.includes("abort") || code.includes("etimedout")) {
    return "STATUS_READ_TIMEOUT";
  }
  if (/byte limit|object length|object response/iu.test(String(value?.message ?? ""))) {
    return "STATUS_INTEGRITY_FAILURE";
  }
  return "STATUS_READ_UNAVAILABLE";
}

async function readLocalStatus(root: string): Promise<Buffer> {
  const rootInfo = await lstat(root);
  if (
    !rootInfo.isDirectory() ||
    rootInfo.isSymbolicLink() ||
    path.basename(root) !== LIVE_WEATHER_RUN_ID
  ) {
    throw new Error("status root violates the local run boundary");
  }
  const statusDirectory = path.join(root, "status");
  const directoryInfo = await lstat(statusDirectory);
  if (!directoryInfo.isDirectory() || directoryInfo.isSymbolicLink()) {
    throw new Error("status directory violates the local file boundary");
  }
  const statusPath = path.join(statusDirectory, "current.json");
  const info = await lstat(statusPath);
  if (!info.isFile() || info.isSymbolicLink() || info.size > MAX_STATUS_BYTES) {
    throw new Error("status object violates the local file boundary");
  }
  return readFile(statusPath);
}

export async function loadLiveWeatherStatusSidecar(
  options: StatusLoadOptions = {},
): Promise<StatusSidecarRead> {
  const source = options.source ?? process.env.DASHBOARD_LIVE_WEATHER_SOURCE ?? "local";
  try {
    if (source === "r2") {
      const reader = options.remoteReader ?? readLiveWeatherR2Object;
      const bytes = await reader(
        `weather/live/${LIVE_WEATHER_RUN_ID}/status/current.json`,
        MAX_STATUS_BYTES,
      );
      return parseLiveWeatherStatusSidecar(bytes);
    }
    if (source !== "local") {
      return { state: "UNKNOWN", reason_code: "STATUS_CONFIGURATION_INVALID" };
    }
    const configuredRoot =
      options.root ?? process.env.DASHBOARD_LIVE_WEATHER_DIR ?? DEFAULT_STATUS_ROOT;
    const root = path.resolve(/* turbopackIgnore: true */ process.cwd(), configuredRoot);
    let bytes: Buffer;
    try {
      bytes = await readLocalStatus(root);
    } catch (error) {
      if ((error as { code?: string }).code === "ENOENT") {
        return { state: "UNKNOWN", reason_code: "STATUS_NOT_PUBLISHED" };
      }
      if (
        /byte limit|violates the local .*boundary/iu.test(
          (error as { message?: string }).message ?? "",
        )
      ) {
        return { state: "INTEGRITY_ERROR", reason_code: "STATUS_INTEGRITY_FAILURE" };
      }
      return { state: "UNKNOWN", reason_code: "STATUS_READ_UNAVAILABLE" };
    }
    return parseLiveWeatherStatusSidecar(bytes);
  } catch (error) {
    const reason = statusReadReason(error);
    return reason === "STATUS_INTEGRITY_FAILURE"
      ? { state: "INTEGRITY_ERROR", reason_code: reason }
      : { state: "UNKNOWN", reason_code: reason };
  }
}

function ageSeconds(
  timestamp: string | null,
  now: Date,
): { age: number | null; clockSkew: boolean } {
  if (!timestamp) return { age: null, clockSkew: false };
  const age = (now.getTime() - Date.parse(timestamp)) / 1_000;
  if (!Number.isFinite(age) || age < -MAX_FUTURE_SKEW_SECONDS) {
    return { age: null, clockSkew: true };
  }
  return { age: Math.max(0, age), clockSkew: false };
}

export function configuredFreshnessThreshold(
  raw = process.env.DASHBOARD_LIVE_WEATHER_FRESHNESS_THRESHOLD_SECONDS,
): number | null {
  if (raw === undefined || raw === "") return 5_400;
  if (!/^\d+$/u.test(raw)) return null;
  const value = Number(raw);
  return Number.isSafeInteger(value) && value >= 60 && value <= 86_400 ? value : null;
}

function unknownComponent(reason: string) {
  return {
    state: "UNKNOWN" as const,
    reason_code: reason,
    observed_at_utc: null,
    age_seconds: null,
  };
}

function componentState(
  component: {
    state: "HEALTHY" | "DEGRADED" | "UNKNOWN";
    reason_code: string | null;
    observed_at_utc: string | null;
  },
  ttl: number,
  now: Date,
) {
  const measured = ageSeconds(component.observed_at_utc, now);
  if (measured.clockSkew)
    return {
      ...unknownComponent("TELEMETRY_CLOCK_SKEW"),
      observed_at_utc: component.observed_at_utc,
    };
  if (measured.age === null)
    return {
      ...unknownComponent(component.reason_code ?? "TELEMETRY_MISSING"),
      observed_at_utc: null,
    };
  if (measured.age > ttl) {
    return {
      state: "UNKNOWN" as const,
      reason_code: "TELEMETRY_EXPIRED",
      observed_at_utc: component.observed_at_utc,
      age_seconds: measured.age,
    };
  }
  return { ...component, age_seconds: measured.age };
}

function makeDataFreshness(snapshot: LiveWeatherEnvelope, now: Date, maxAgeSeconds: number | null) {
  const reasons: string[] = [];
  if (snapshot.state === "UNAVAILABLE") {
    if (snapshot.reason === "INTEGRITY_FAILURE") {
      return {
        state: "UNAVAILABLE" as const,
        reason_codes: ["SNAPSHOT_INTEGRITY_FAILURE"],
        max_age_seconds: maxAgeSeconds,
        source_age_seconds: null,
        source_retrieval_age_seconds: null,
        delta_commit_age_seconds: null,
        snapshot_age_seconds: null,
      };
    }
    return {
      state: "UNAVAILABLE" as const,
      reason_codes: [snapshot.reason],
      max_age_seconds: maxAgeSeconds,
      source_age_seconds: null,
      source_retrieval_age_seconds: null,
      delta_commit_age_seconds: null,
      snapshot_age_seconds: null,
    };
  }
  const snapshotAge = ageSeconds(snapshot.snapshot.snapshot_exported_at_utc, now);
  const sourceAge = ageSeconds(snapshot.snapshot.latest_source_timestamp_utc, now);
  const retrievalAge = ageSeconds(snapshot.snapshot.latest_source_retrieved_at_utc, now);
  const commitAge = ageSeconds(snapshot.snapshot.delta_commit_at_utc, now);
  if (snapshot.state === "EMPTY") {
    return {
      state: "EMPTY" as const,
      reason_codes: ["SNAPSHOT_HAS_NO_FORECASTS"],
      max_age_seconds: maxAgeSeconds,
      source_age_seconds: sourceAge.age,
      source_retrieval_age_seconds: retrievalAge.age,
      delta_commit_age_seconds: commitAge.age,
      snapshot_age_seconds: snapshotAge.age,
    };
  }
  if (
    snapshotAge.clockSkew ||
    sourceAge.clockSkew ||
    retrievalAge.clockSkew ||
    commitAge.clockSkew
  ) {
    reasons.push("SNAPSHOT_TIMESTAMP_CLOCK_SKEW");
    return {
      state: "UNKNOWN" as const,
      reason_codes: reasons,
      max_age_seconds: maxAgeSeconds,
      source_age_seconds: sourceAge.age,
      source_retrieval_age_seconds: retrievalAge.age,
      delta_commit_age_seconds: commitAge.age,
      snapshot_age_seconds: snapshotAge.age,
    };
  }
  if (sourceAge.age === null || retrievalAge.age === null || snapshotAge.age === null) {
    reasons.push("SOURCE_TIMESTAMP_MISSING");
    return {
      state: "UNKNOWN" as const,
      reason_codes: reasons,
      max_age_seconds: maxAgeSeconds,
      source_age_seconds: sourceAge.age,
      source_retrieval_age_seconds: retrievalAge.age,
      delta_commit_age_seconds: commitAge.age,
      snapshot_age_seconds: snapshotAge.age,
    };
  }
  if (maxAgeSeconds === null) {
    reasons.push("FRESHNESS_THRESHOLD_CONFIGURATION_INVALID");
    return {
      state: "UNKNOWN" as const,
      reason_codes: reasons,
      max_age_seconds: null,
      source_age_seconds: sourceAge.age,
      source_retrieval_age_seconds: retrievalAge.age,
      delta_commit_age_seconds: commitAge.age,
      snapshot_age_seconds: snapshotAge.age,
    };
  }
  let state: "FRESH" | "SOURCE_STALE" | "SNAPSHOT_STALE" = "FRESH";
  if (sourceAge.age > maxAgeSeconds || retrievalAge.age > maxAgeSeconds) {
    state = "SOURCE_STALE";
    reasons.push(`SOURCE_AGE_EXCEEDS_${maxAgeSeconds}_SECONDS`);
  } else if (snapshotAge.age > maxAgeSeconds) {
    state = "SNAPSHOT_STALE";
    reasons.push(`SNAPSHOT_AGE_EXCEEDS_${maxAgeSeconds}_SECONDS`);
  }
  if (commitAge.age === null) reasons.push("DELTA_COMMIT_TIME_MISSING");
  return {
    state,
    reason_codes: reasons,
    max_age_seconds: maxAgeSeconds,
    source_age_seconds: sourceAge.age,
    source_retrieval_age_seconds: retrievalAge.age,
    delta_commit_age_seconds: commitAge.age,
    snapshot_age_seconds: snapshotAge.age,
  };
}

function makeUnavailablePipeline(read: StatusSidecarRead) {
  const reason = read.state === "AVAILABLE" ? "STATUS_READ_UNAVAILABLE" : read.reason_code;
  return {
    state: "UNKNOWN" as const,
    reason_codes: [reason],
    reported_at_utc: null,
    reporting_age_seconds: null,
    producer: {
      ...unknownComponent(reason),
      provider_status: "UNKNOWN" as const,
      provider_reason_code: reason,
    },
    inference: { ...unknownComponent(reason), container_status: "UNKNOWN" as const },
    publisher: unknownComponent(reason),
  };
}

function makeUnavailableDelivery(reason: string) {
  return {
    state: "UNKNOWN" as const,
    reason_codes: [reason],
    observed_delta_version: null,
    published_delta_version: null,
    delta_observed_at_utc: null,
    last_successful_delivery_at_utc: null,
    last_pointer_confirmed_at_utc: null,
    delivery_age_seconds: null,
  };
}

function buildDelivery(status: LiveWeatherStatusSidecar, now: Date, reportFresh: boolean) {
  const reasons: string[] = [];
  const observedAt = ageSeconds(status.timestamps.delta_observed_at_utc, now);
  const pointerAt = ageSeconds(status.timestamps.last_pointer_confirmed_at_utc, now);
  const deliveryAt = ageSeconds(status.timestamps.last_successful_delivery_at_utc, now);
  const observedVersion = status.delta.observed_version;
  const publishedVersion = status.delta.published_version;
  let state: "CURRENT" | "DELIVERY_LAGGING" | "DEGRADED" | "UNKNOWN" = "UNKNOWN";
  if (observedAt.clockSkew || pointerAt.clockSkew || deliveryAt.clockSkew) {
    reasons.push("DELIVERY_TIMESTAMP_CLOCK_SKEW");
  } else if (!reportFresh || observedAt.age === null) {
    reasons.push("DELTA_OBSERVATION_UNAVAILABLE_OR_EXPIRED");
  } else if (observedVersion === null || publishedVersion === null) {
    reasons.push("DELTA_VERSION_UNAVAILABLE");
  } else if (observedVersion > publishedVersion) {
    state = "DELIVERY_LAGGING";
    reasons.push("OBSERVED_DELTA_AHEAD_OF_R2_POINTER");
  } else if (observedVersion < publishedVersion) {
    state = "DEGRADED";
    reasons.push("OBSERVED_DELTA_BEHIND_R2_POINTER");
  } else if (status.components.publisher.state === "DEGRADED") {
    state = "DEGRADED";
    reasons.push(status.components.publisher.reason_code ?? "PUBLISHER_ATTEMPT_FAILED");
  } else if (pointerAt.age !== null && pointerAt.age <= status.ttl_seconds.reporting) {
    state = "CURRENT";
  } else {
    reasons.push("R2_POINTER_CONFIRMATION_EXPIRED");
  }
  if (status.execution_status === "FAIL" && state === "CURRENT") {
    state = "DEGRADED";
    reasons.push("LATEST_PUBLISHER_ATTEMPT_FAILED");
  }
  return {
    state,
    reason_codes: reasons,
    observed_delta_version: observedVersion,
    published_delta_version: publishedVersion,
    delta_observed_at_utc: status.timestamps.delta_observed_at_utc,
    last_successful_delivery_at_utc: status.timestamps.last_successful_delivery_at_utc,
    last_pointer_confirmed_at_utc: status.timestamps.last_pointer_confirmed_at_utc,
    delivery_age_seconds: deliveryAt.clockSkew ? null : deliveryAt.age,
  };
}

function buildPipeline(status: LiveWeatherStatusSidecar, now: Date) {
  const reportAge = ageSeconds(status.reported_at_utc, now);
  const reportFresh =
    !reportAge.clockSkew && reportAge.age !== null && reportAge.age <= status.ttl_seconds.reporting;
  const producer = componentState(status.components.producer, status.ttl_seconds.producer, now);
  const inference = componentState(status.components.inference, status.ttl_seconds.inference, now);
  const publisher = componentState(status.components.publisher, status.ttl_seconds.reporting, now);
  const reasons = [...status.reason_codes];
  if (reportAge.clockSkew) reasons.push("STATUS_REPORTING_CLOCK_SKEW");
  else if (reportAge.age === null || reportAge.age > status.ttl_seconds.reporting)
    reasons.push("STATUS_REPORTING_EXPIRED");
  for (const component of [producer, inference, publisher]) {
    if (component.reason_code) reasons.push(component.reason_code);
  }
  if (status.components.producer.provider_reason_code) {
    reasons.push(status.components.producer.provider_reason_code);
  }
  if (status.component_health === "DEGRADED" && reportFresh) reasons.push(...status.reason_codes);
  let state: "HEALTHY" | "DEGRADED" | "UNKNOWN";
  if (
    reportFresh &&
    (status.components.producer.provider_status === "DEGRADED" ||
      [producer, inference, publisher].some((component) => component.state === "DEGRADED"))
  ) {
    state = "DEGRADED";
  } else if (
    !reportFresh ||
    status.component_health === "UNKNOWN" ||
    status.components.producer.provider_status === "UNKNOWN" ||
    [producer, inference, publisher].some((component) => component.state === "UNKNOWN")
  ) {
    state = "UNKNOWN";
  } else {
    state = "HEALTHY";
  }
  return {
    state,
    reason_codes: [...new Set(reasons)].slice(0, 24),
    reported_at_utc: status.reported_at_utc,
    reporting_age_seconds: reportAge.clockSkew ? null : reportAge.age,
    producer: {
      state: producer.state,
      reason_code: producer.reason_code,
      provider_status: status.components.producer.provider_status,
      provider_reason_code: status.components.producer.provider_reason_code,
      observed_at_utc: producer.observed_at_utc,
      age_seconds: producer.age_seconds,
    },
    inference: {
      state: inference.state,
      reason_code: inference.reason_code,
      observed_at_utc: inference.observed_at_utc,
      age_seconds: inference.age_seconds,
      container_status: status.components.inference.container_status,
    },
    publisher: {
      state: publisher.state,
      reason_code: publisher.reason_code,
      observed_at_utc: publisher.observed_at_utc,
      age_seconds: publisher.age_seconds,
    },
  };
}

export function buildLiveWeatherObservability(
  snapshot: LiveWeatherEnvelope,
  statusRead: StatusSidecarRead,
  now = new Date(),
  freshnessThresholdSeconds = configuredFreshnessThreshold(),
): LiveWeatherObservability {
  const dataFreshness = makeDataFreshness(snapshot, now, freshnessThresholdSeconds);
  const status = statusRead.state === "AVAILABLE" ? statusRead.status : null;
  const pipeline = status ? buildPipeline(status, now) : makeUnavailablePipeline(statusRead);
  const reportFresh = Boolean(
    status &&
      pipeline.reporting_age_seconds !== null &&
      pipeline.reporting_age_seconds <= status.ttl_seconds.reporting,
  );
  const unavailableReason =
    statusRead.state === "AVAILABLE" ? "STATUS_READ_UNAVAILABLE" : statusRead.reason_code;
  const delivery = status
    ? buildDelivery(status, now, reportFresh)
    : makeUnavailableDelivery(unavailableReason);
  if (
    status &&
    snapshot.state !== "UNAVAILABLE" &&
    snapshot.snapshot.delta_table_version !== status.delta.published_version
  ) {
    delivery.state = "DEGRADED";
    delivery.reason_codes = [
      ...new Set([...delivery.reason_codes, "SNAPSHOT_POINTER_VERSION_DISAGREEMENT"]),
    ].slice(0, 24);
  }
  if (delivery.state === "DELIVERY_LAGGING" && pipeline.state === "HEALTHY") {
    pipeline.state = "DEGRADED";
    pipeline.reason_codes = [...new Set([...pipeline.reason_codes, "DELIVERY_LAGGING"])].slice(
      0,
      24,
    );
  }
  if (
    dataFreshness.state === "UNAVAILABLE" &&
    dataFreshness.reason_codes.includes("SNAPSHOT_INTEGRITY_FAILURE")
  ) {
    pipeline.reason_codes = [
      ...new Set([...pipeline.reason_codes, "SNAPSHOT_INTEGRITY_FAILURE"]),
    ].slice(0, 24);
  }
  const sidecarFresh = Boolean(reportFresh);
  const integrityState =
    (dataFreshness.state === "UNAVAILABLE" &&
      dataFreshness.reason_codes.includes("SNAPSHOT_INTEGRITY_FAILURE")) ||
    statusRead.state === "INTEGRITY_ERROR"
      ? "INTEGRITY_ERROR"
      : snapshot.state === "UNAVAILABLE"
        ? "UNKNOWN"
        : "PASS";
  const completeness =
    status && sidecarFresh
      ? status.completeness
      : {
          state: "UNKNOWN" as const,
          reason_code:
            statusRead.state === "AVAILABLE" ? "STATUS_REPORTING_EXPIRED" : unavailableReason,
          expected_locations: 63 as const,
          producer_unique_location_hour_keys: null,
          producer_events_delivered: null,
          inference_counts: {
            source_rows: null,
            hourly_canonical_rows: null,
            feature_ready_rows: null,
            predicted_rows: null,
            new_forecast_rows: null,
          },
        };
  const integrityReason =
    integrityState === "INTEGRITY_ERROR"
      ? statusRead.state === "INTEGRITY_ERROR"
        ? statusRead.reason_code
        : "SNAPSHOT_INTEGRITY_FAILURE"
      : snapshot.state === "UNAVAILABLE"
        ? snapshot.reason
        : null;
  const recordCount = snapshot.state === "UNAVAILABLE" ? null : snapshot.snapshot.record_count;
  const snapshotSha = snapshot.state === "UNAVAILABLE" ? null : snapshot.integrity.snapshot_sha256;
  return LiveWeatherObservabilitySchema.parse({
    schema_version: "weather-live-observability/v1",
    run_id: LIVE_WEATHER_RUN_ID,
    received_at_utc: now.toISOString(),
    source_mode: snapshot.source_mode,
    data_freshness: dataFreshness,
    delivery,
    pipeline,
    completeness,
    integrity: {
      state: integrityState,
      reason_code: integrityReason,
      record_count: recordCount,
      snapshot_sha256: snapshotSha,
    },
  });
}

export async function loadLiveWeatherObservability(
  options: ObservabilityOptions = {},
): Promise<LiveWeatherObservability> {
  const now = options.now ?? new Date();
  const freshnessThreshold = configuredFreshnessThreshold();
  const [snapshot, statusRead] = await Promise.all([
    options.snapshotEnvelope
      ? Promise.resolve(options.snapshotEnvelope)
      : loadLiveWeatherSnapshot({ now, source: options.source }),
    loadLiveWeatherStatusSidecar(options),
  ]);
  return buildLiveWeatherObservability(snapshot, statusRead, now, freshnessThreshold);
}
