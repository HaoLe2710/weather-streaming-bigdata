import "server-only";

import { createHash } from "node:crypto";
import { lstat, readFile } from "node:fs/promises";
import path from "node:path";
import { readLiveWeatherR2Object } from "@/lib/live-weather.server";
import { configuredFreshnessThreshold } from "@/lib/live-weather-observability.server";
import { LIVE_WEATHER_RUN_ID } from "@/lib/live-weather-schema";
import {
  type LiveWeatherV2Manifest,
  LiveWeatherV2ManifestSchema,
  LiveWeatherV2PointerSchema,
  type LiveWeatherV2SummaryArtifact,
  LiveWeatherV2SummaryArtifactSchema,
  type LiveWeatherV2SummaryResponse,
  LiveWeatherV2SummaryResponseSchema,
  type LiveWeatherV2TimelineResponse,
  LiveWeatherV2TimelineResponseSchema,
  LiveWeatherV2TimelineIndexNodeSchema as TimelineIndexSchema,
  LiveWeatherV2TimelinePageSchema as TimelinePageSchema,
} from "@/lib/live-weather-v2-schema";

const PREFIX = `weather/live/${LIVE_WEATHER_RUN_ID}/v2`;
const MAX_POINTER_BYTES = 4_096;
const MAX_MANIFEST_BYTES = 32_000;
const MAX_SUMMARY_BYTES = 512_000;
const MAX_INDEX_NODE_BYTES = 64_000;
const MAX_PAGE_BYTES = 256_000;
const MAX_CLOCK_SKEW_SECONDS = 60;
const DEFAULT_ROOT = path.resolve(
  /* turbopackIgnore: true */ process.cwd(),
  "../data/runtime/live-weather",
  LIVE_WEATHER_RUN_ID,
);
const OBJECT_KEY = new RegExp(`^${PREFIX}/objects/sha256/([a-f0-9]{64})\\.json$`, "u");
const SNAPSHOT_ID = /^delta-v(\d+)-([a-f0-9]{20})$/u;
const LOCATION_ID = /^[A-Za-z0-9._-]{1,128}$/u;
const UTC_DATE = /^\d{4}-\d{2}-\d{2}$/u;

type Source = "local" | "r2";
type ObjectReader = (key: string, maxBytes: number) => Promise<Buffer>;
type ReadOptions = {
  now?: Date;
  source?: Source;
  root?: string;
  remoteReader?: ObjectReader;
};

type TimelineCursor = {
  schema_version: "weather-live-timeline-cursor/v2";
  run_id: typeof LIVE_WEATHER_RUN_ID;
  snapshot_id: string;
  location_id: string;
  before_key: string;
};

type PointerAndManifest = {
  source: "LOCAL" | "R2";
  pointerBytes: Buffer;
  pointer: ReturnType<typeof LiveWeatherV2PointerSchema.parse>;
  manifestBytes: Buffer;
  manifest: LiveWeatherV2Manifest;
  readObject: ObjectReader;
};

export class LiveWeatherV2ReadError extends Error {
  readonly status: number;
  readonly code: string;

  constructor(code: string, status: number) {
    super(code);
    this.code = code;
    this.status = status;
  }
}

function digest(bytes: Buffer): string {
  return createHash("sha256").update(bytes).digest("hex");
}

function canonicalJson(value: unknown): string {
  if (Array.isArray(value)) return `[${value.map(canonicalJson).join(",")}]`;
  if (value !== null && typeof value === "object") {
    const record = value as Record<string, unknown>;
    return `{${Object.keys(record)
      .sort()
      .map((key) => `${JSON.stringify(key)}:${canonicalJson(record[key])}`)
      .join(",")}}`;
  }
  return JSON.stringify(value);
}

function rootDirectory(options: ReadOptions): string {
  const configured = options.root ?? process.env.DASHBOARD_LIVE_WEATHER_DIR;
  return configured
    ? path.resolve(/* turbopackIgnore: true */ process.cwd(), configured)
    : DEFAULT_ROOT;
}

function localRelativePath(key: string): string {
  if (key === `${PREFIX}/current.json`) return path.join("v2", "current.json");
  const match = OBJECT_KEY.exec(key);
  if (!match) throw new LiveWeatherV2ReadError("INTEGRITY_FAILURE", 502);
  return path.join("v2", "objects", "sha256", `${match[1]}.json`);
}

async function readLocalObject(root: string, key: string, maxBytes: number): Promise<Buffer> {
  const rootInfo = await lstat(root).catch(() => null);
  if (!rootInfo) throw new LiveWeatherV2ReadError("SNAPSHOT_NOT_PUBLISHED", 503);
  if (
    !rootInfo.isDirectory() ||
    rootInfo.isSymbolicLink() ||
    path.basename(root) !== LIVE_WEATHER_RUN_ID
  ) {
    throw new LiveWeatherV2ReadError("INTEGRITY_FAILURE", 502);
  }
  const relative = localRelativePath(key);
  const target = path.resolve(root, relative);
  const fromRoot = path.relative(root, target);
  if (fromRoot.startsWith(`..${path.sep}`) || fromRoot === ".." || path.isAbsolute(fromRoot)) {
    throw new LiveWeatherV2ReadError("INTEGRITY_FAILURE", 502);
  }
  const parts = relative.split(path.sep);
  let current = root;
  for (const part of parts.slice(0, -1)) {
    current = path.join(current, part);
    const directory = await lstat(current).catch((error: unknown) => {
      if ((error as { code?: string }).code === "ENOENT") {
        throw new LiveWeatherV2ReadError(
          key.endsWith("/current.json") ? "SNAPSHOT_NOT_PUBLISHED" : "INTEGRITY_FAILURE",
          key.endsWith("/current.json") ? 503 : 502,
        );
      }
      throw error;
    });
    if (!directory.isDirectory() || directory.isSymbolicLink()) {
      throw new LiveWeatherV2ReadError("INTEGRITY_FAILURE", 502);
    }
  }
  const info = await lstat(target).catch((error: unknown) => {
    if ((error as { code?: string }).code === "ENOENT") {
      throw new LiveWeatherV2ReadError(
        key.endsWith("/current.json") ? "SNAPSHOT_NOT_PUBLISHED" : "INTEGRITY_FAILURE",
        key.endsWith("/current.json") ? 503 : 502,
      );
    }
    throw error;
  });
  if (!info.isFile() || info.isSymbolicLink() || info.size > maxBytes) {
    throw new LiveWeatherV2ReadError("INTEGRITY_FAILURE", 502);
  }
  const bytes = await readFile(target).catch((error: unknown) => {
    if ((error as { code?: string }).code === "ENOENT") {
      throw new LiveWeatherV2ReadError(
        key.endsWith("/current.json") ? "SNAPSHOT_NOT_PUBLISHED" : "INTEGRITY_FAILURE",
        key.endsWith("/current.json") ? 503 : 502,
      );
    }
    throw error;
  });
  if (bytes.byteLength > maxBytes) throw new LiveWeatherV2ReadError("INTEGRITY_FAILURE", 502);
  return bytes;
}

function remoteReadReason(error: unknown, pointer: boolean): LiveWeatherV2ReadError {
  const value = error as {
    reason?: string;
    name?: string;
    Code?: string;
    message?: string;
    $metadata?: { httpStatusCode?: number };
  };
  if (error instanceof LiveWeatherV2ReadError) return error;
  if (value?.reason === "R2_CREDENTIALS_NOT_CONFIGURED") {
    return new LiveWeatherV2ReadError("R2_CREDENTIALS_NOT_CONFIGURED", 503);
  }
  if (value?.reason === "R2_CONFIGURATION_INVALID") {
    return new LiveWeatherV2ReadError("R2_CONFIGURATION_INVALID", 503);
  }
  const status = value?.$metadata?.httpStatusCode;
  const code = String(value?.Code ?? value?.name ?? "").toLowerCase();
  if (status === 404 || code === "nosuchkey" || code === "notfound") {
    return new LiveWeatherV2ReadError(
      pointer ? "SNAPSHOT_NOT_PUBLISHED" : "INTEGRITY_FAILURE",
      pointer ? 503 : 502,
    );
  }
  if (status === 401 || status === 403 || code.includes("accessdenied")) {
    return new LiveWeatherV2ReadError("R2_UNAUTHORIZED", 503);
  }
  if (code.includes("timeout") || code.includes("abort") || code.includes("etimedout")) {
    return new LiveWeatherV2ReadError("R2_TIMEOUT", 503);
  }
  if (/byte limit|object length|object response|exceeds/iu.test(value?.message ?? "")) {
    return new LiveWeatherV2ReadError("INTEGRITY_FAILURE", 502);
  }
  return new LiveWeatherV2ReadError("R2_UNAVAILABLE", 503);
}

function makeReader(options: ReadOptions): { source: "LOCAL" | "R2"; read: ObjectReader } {
  const source = options.source ?? process.env.DASHBOARD_LIVE_WEATHER_SOURCE ?? "local";
  if (source === "r2") {
    return {
      source: "R2",
      read: options.remoteReader ?? readLiveWeatherR2Object,
    };
  }
  if (source !== "local") throw new LiveWeatherV2ReadError("SOURCE_CONFIGURATION_INVALID", 503);
  const root = rootDirectory(options);
  return {
    source: "LOCAL",
    read: async (key, maxBytes) => {
      try {
        return await readLocalObject(root, key, maxBytes);
      } catch (error) {
        if (error instanceof LiveWeatherV2ReadError) throw error;
        throw new LiveWeatherV2ReadError("LOCAL_UNAVAILABLE", 503);
      }
    },
  };
}

async function readObject(
  read: ObjectReader,
  key: string,
  maxBytes: number,
  isPointer = false,
): Promise<Buffer> {
  try {
    const bytes = await read(key, maxBytes);
    if (!Buffer.isBuffer(bytes) || bytes.byteLength > maxBytes) {
      throw new LiveWeatherV2ReadError("INTEGRITY_FAILURE", 502);
    }
    return bytes;
  } catch (error) {
    throw remoteReadReason(error, isPointer);
  }
}

async function readVerifiedReference(
  read: ObjectReader,
  reference: { object_key: string; sha256: string; bytes: number },
  maxBytes: number,
): Promise<Buffer> {
  if (
    reference.bytes > maxBytes ||
    reference.object_key !== `${PREFIX}/objects/sha256/${reference.sha256}.json`
  ) {
    throw new LiveWeatherV2ReadError("INTEGRITY_FAILURE", 502);
  }
  const bytes = await readObject(read, reference.object_key, maxBytes);
  if (bytes.byteLength !== reference.bytes || digest(bytes) !== reference.sha256) {
    throw new LiveWeatherV2ReadError("INTEGRITY_FAILURE", 502);
  }
  return bytes;
}

function verifySnapshotIdentity(
  pointer: ReturnType<typeof LiveWeatherV2PointerSchema.parse>,
  manifest: LiveWeatherV2Manifest,
): void {
  const match = SNAPSHOT_ID.exec(pointer.snapshot_id);
  if (!match) throw new LiveWeatherV2ReadError("INTEGRITY_FAILURE", 502);
  const rootSha = manifest.timeline_index.root?.sha256 ?? null;
  const identity = {
    run_id: LIVE_WEATHER_RUN_ID,
    delta_table_version: manifest.delta_table_version,
    delta_commit_at_utc: manifest.delta_commit_at_utc,
    summary_sha256: manifest.summary.sha256,
    index_root_sha256: rootSha,
    total_historical_forecast_count: manifest.total_historical_forecast_count,
  };
  const expected = `delta-v${manifest.delta_table_version}-${digest(Buffer.from(canonicalJson(identity), "utf8")).slice(0, 20)}`;
  if (
    Number(match[1]) !== manifest.delta_table_version ||
    pointer.snapshot_id !== expected ||
    pointer.snapshot_id !== manifest.snapshot_id ||
    pointer.delta_table_version !== manifest.delta_table_version ||
    pointer.parent_snapshot_id !== manifest.parent_snapshot_id ||
    pointer.manifest_key !== `${PREFIX}/objects/sha256/${pointer.manifest_sha256}.json` ||
    manifest.contract_version !== "weather-live-forecast-v2"
  ) {
    throw new LiveWeatherV2ReadError("INTEGRITY_FAILURE", 502);
  }
}

async function readPointerAndManifest(options: ReadOptions = {}): Promise<PointerAndManifest> {
  const { source, read } = makeReader(options);
  const pointerKey = `${PREFIX}/current.json`;
  const pointerBytes = await readObject(read, pointerKey, MAX_POINTER_BYTES, true);
  let pointer: ReturnType<typeof LiveWeatherV2PointerSchema.parse>;
  try {
    pointer = LiveWeatherV2PointerSchema.parse(JSON.parse(pointerBytes.toString("utf8")));
  } catch {
    throw new LiveWeatherV2ReadError("INTEGRITY_FAILURE", 502);
  }
  const manifestRef = {
    object_key: pointer.manifest_key,
    sha256: pointer.manifest_sha256,
    bytes: pointer.manifest_bytes,
  };
  const manifestBytes = await readVerifiedReference(read, manifestRef, MAX_MANIFEST_BYTES);
  let manifest: LiveWeatherV2Manifest;
  try {
    manifest = LiveWeatherV2ManifestSchema.parse(JSON.parse(manifestBytes.toString("utf8")));
  } catch {
    throw new LiveWeatherV2ReadError("INTEGRITY_FAILURE", 502);
  }
  verifySnapshotIdentity(pointer, manifest);
  return { source, pointerBytes, pointer, manifestBytes, manifest, readObject: read };
}

function timestampAge(
  timestamp: string | null,
  now: Date,
): { age: number | null; clockSkew: boolean } {
  if (timestamp === null) return { age: null, clockSkew: false };
  const parsed = Date.parse(timestamp);
  if (!Number.isFinite(parsed)) throw new LiveWeatherV2ReadError("INTEGRITY_FAILURE", 502);
  const age = (now.getTime() - parsed) / 1_000;
  if (age < -MAX_CLOCK_SKEW_SECONDS) return { age: null, clockSkew: true };
  return { age: Math.max(0, age), clockSkew: false };
}

function responseFreshness(summary: LiveWeatherV2SummaryArtifact, now: Date) {
  const threshold = configuredFreshnessThreshold();
  const source = timestampAge(summary.freshness.latest_source_timestamp_utc, now);
  const retrieval = timestampAge(summary.freshness.latest_source_retrieved_at_utc, now);
  const commit = timestampAge(summary.delta_commit_at_utc, now);
  const snapshot = timestampAge(summary.exported_at_utc, now);
  const sourceAge = source.age;
  const retrievalAge = retrieval.age;
  const commitAge = commit.age;
  const snapshotAge = snapshot.age;
  const max_age_seconds = threshold;
  const clockSkew =
    source.clockSkew || retrieval.clockSkew || commit.clockSkew || snapshot.clockSkew;
  if (
    threshold === null ||
    clockSkew ||
    sourceAge === null ||
    retrievalAge === null ||
    snapshotAge === null
  ) {
    return {
      state: "UNKNOWN" as const,
      reason:
        threshold === null
          ? "FRESHNESS_THRESHOLD_INVALID"
          : clockSkew
            ? "FRESHNESS_CLOCK_SKEW"
            : "FRESHNESS_TELEMETRY_MISSING",
      freshness: {
        max_age_seconds,
        source_age_seconds: sourceAge,
        source_retrieval_age_seconds: retrievalAge,
        delta_commit_age_seconds: commitAge,
        snapshot_age_seconds: snapshotAge,
      },
    };
  }
  const sourceStale = Math.max(sourceAge, retrievalAge) > threshold;
  const snapshotStale = snapshotAge > threshold;
  const stale = sourceStale || snapshotStale;
  return {
    state: stale ? ("STALE" as const) : ("FRESH" as const),
    reason: sourceStale
      ? "SOURCE_AGE_EXCEEDS_CONFIGURED_THRESHOLD"
      : snapshotStale
        ? "SNAPSHOT_AGE_EXCEEDS_CONFIGURED_THRESHOLD"
        : null,
    freshness: {
      max_age_seconds,
      source_age_seconds: sourceAge,
      source_retrieval_age_seconds: retrievalAge,
      delta_commit_age_seconds: commitAge,
      snapshot_age_seconds: snapshotAge,
    },
  };
}

async function readVerifiedSummary(
  bundle: PointerAndManifest,
): Promise<LiveWeatherV2SummaryArtifact> {
  const summaryBytes = await readVerifiedReference(
    bundle.readObject,
    bundle.manifest.summary,
    MAX_SUMMARY_BYTES,
  );
  let summary: LiveWeatherV2SummaryArtifact;
  try {
    summary = LiveWeatherV2SummaryArtifactSchema.parse(JSON.parse(summaryBytes.toString("utf8")));
  } catch {
    throw new LiveWeatherV2ReadError("INTEGRITY_FAILURE", 502);
  }
  if (
    bundle.manifest.summary.record_count !== summary.latest_cycle.forecasts.length ||
    summary.run_id !== LIVE_WEATHER_RUN_ID ||
    summary.source_delta_table_version !== bundle.manifest.delta_table_version ||
    summary.delta_commit_at_utc !== bundle.manifest.delta_commit_at_utc ||
    summary.exported_at_utc !== bundle.manifest.snapshot_exported_at_utc ||
    summary.total_historical_forecast_count !== bundle.manifest.total_historical_forecast_count ||
    summary.latest_cycle.state !== bundle.manifest.latest_cycle.state ||
    summary.latest_cycle.feature_time_utc !== bundle.manifest.latest_cycle.feature_time_utc ||
    summary.latest_cycle.target_time_utc !== bundle.manifest.latest_cycle.target_time_utc ||
    summary.latest_cycle.expected_location_count !==
      bundle.manifest.latest_cycle.expected_location_count ||
    summary.latest_cycle.observed_location_count !==
      bundle.manifest.latest_cycle.observed_location_count ||
    canonicalJson(summary.location_ids) !== canonicalJson(bundle.manifest.location_ids) ||
    canonicalJson(summary.freshness) !== canonicalJson(bundle.manifest.freshness) ||
    canonicalJson(summary.source) !== canonicalJson(bundle.manifest.source) ||
    canonicalJson(summary.model_contract) !== canonicalJson(bundle.manifest.model_contract)
  ) {
    throw new LiveWeatherV2ReadError("INTEGRITY_FAILURE", 502);
  }
  return summary;
}

function unavailableResponse(
  source: "LOCAL" | "R2" | "UNKNOWN",
  now: Date,
  reason: string,
  integrity = false,
): LiveWeatherV2SummaryResponse {
  return LiveWeatherV2SummaryResponseSchema.parse({
    schema_version: "weather-live-forecast-v2-response/v2",
    state: "UNAVAILABLE",
    source_mode: source,
    received_at_utc: now.toISOString(),
    reason,
    snapshot: null,
    summary: null,
    freshness: null,
    integrity: {
      state: integrity ? "INTEGRITY_ERROR" : "UNKNOWN",
      pointer_sha256: null,
      manifest_sha256: null,
      summary_sha256: null,
    },
  });
}

export async function loadLiveWeatherV2Summary(
  options: ReadOptions = {},
): Promise<LiveWeatherV2SummaryResponse> {
  const now = options.now ?? new Date();
  const requestedSource = options.source ?? process.env.DASHBOARD_LIVE_WEATHER_SOURCE ?? "local";
  const sourceMode =
    requestedSource === "local" ? "LOCAL" : requestedSource === "r2" ? "R2" : "UNKNOWN";
  try {
    const bundle = await readPointerAndManifest(options);
    const summary = await readVerifiedSummary(bundle);
    const freshness = responseFreshness(summary, now);
    return LiveWeatherV2SummaryResponseSchema.parse({
      schema_version: "weather-live-forecast-v2-response/v2",
      state: summary.total_historical_forecast_count === 0 ? "EMPTY" : freshness.state,
      source_mode: bundle.source,
      received_at_utc: now.toISOString(),
      reason: freshness.reason,
      snapshot: {
        snapshot_id: bundle.pointer.snapshot_id,
        delta_table_version: bundle.pointer.delta_table_version,
        delta_commit_at_utc: summary.delta_commit_at_utc,
        snapshot_exported_at_utc: summary.exported_at_utc,
        pointer_published_at_utc: bundle.pointer.published_at_utc,
        historical_forecast_count: summary.total_historical_forecast_count,
      },
      summary,
      freshness: freshness.freshness,
      integrity: {
        state: "PASS",
        pointer_sha256: digest(bundle.pointerBytes),
        manifest_sha256: bundle.pointer.manifest_sha256,
        summary_sha256: bundle.manifest.summary.sha256,
      },
    });
  } catch (error) {
    const failure = remoteReadReason(error, false);
    return unavailableResponse(sourceMode, now, failure.code, failure.code === "INTEGRITY_FAILURE");
  }
}

function decodeCursor(raw: string, locationId: string): TimelineCursor {
  if (!raw || raw.length > 512 || !/^[A-Za-z0-9_-]+$/u.test(raw)) {
    throw new LiveWeatherV2ReadError("TIMELINE_CURSOR_INVALID", 400);
  }
  try {
    const decoded = JSON.parse(Buffer.from(raw, "base64url").toString("utf8")) as TimelineCursor;
    if (
      decoded.schema_version !== "weather-live-timeline-cursor/v2" ||
      decoded.run_id !== LIVE_WEATHER_RUN_ID ||
      !SNAPSHOT_ID.test(decoded.snapshot_id) ||
      !LOCATION_ID.test(decoded.location_id) ||
      decoded.location_id !== locationId ||
      !decoded.before_key.startsWith(`${locationId}|`) ||
      !UTC_DATE.test(decoded.before_key.slice(locationId.length + 1)) ||
      new Date(`${decoded.before_key.slice(locationId.length + 1)}T00:00:00.000Z`)
        .toISOString()
        .slice(0, 10) !== decoded.before_key.slice(locationId.length + 1)
    )
      throw new Error("cursor identity mismatch");
    return decoded;
  } catch {
    throw new LiveWeatherV2ReadError("TIMELINE_CURSOR_INVALID", 400);
  }
}

function encodeCursor(cursor: TimelineCursor): string {
  return Buffer.from(canonicalJson(cursor), "utf8").toString("base64url");
}

type TimelineEntry = {
  key: string;
  location_id: string;
  target_date_utc: string;
  object_key: string;
  sha256: string;
  bytes: number;
  record_count: number;
  first_target_time_utc: string;
  last_target_time_utc: string;
};

type ChildEntry = {
  min_key: string;
  max_key: string;
  object_key: string;
  sha256: string;
  bytes: number;
};
type IndexRef = {
  min_key: string;
  max_key: string;
  object_key: string;
  sha256: string;
  bytes: number;
};
type IndexNode = ReturnType<typeof TimelineIndexSchema.parse>;

async function readIndexNode(
  bundle: PointerAndManifest,
  ref: IndexRef,
  depth: number,
): Promise<IndexNode> {
  const tree = bundle.manifest.timeline_index;
  if (depth >= tree.height || ref.bytes > MAX_INDEX_NODE_BYTES)
    throw new LiveWeatherV2ReadError("INTEGRITY_FAILURE", 502);
  const bytes = await readVerifiedReference(bundle.readObject, ref, MAX_INDEX_NODE_BYTES);
  let node: IndexNode;
  try {
    node = TimelineIndexSchema.parse(JSON.parse(bytes.toString("utf8")));
  } catch {
    throw new LiveWeatherV2ReadError("INTEGRITY_FAILURE", 502);
  }
  const entries = node.entries as (TimelineEntry | ChildEntry)[];
  if (!entries.length || entries.length > 16)
    throw new LiveWeatherV2ReadError("INTEGRITY_FAILURE", 502);
  if (node.node_type === "LEAF") {
    const leaf = node.entries as TimelineEntry[];
    for (let index = 0; index < leaf.length; index += 1) {
      const entry = leaf[index];
      const previous = index > 0 ? leaf[index - 1] : undefined;
      if (
        !entry ||
        entry.key !== `${entry.location_id}|${entry.target_date_utc}` ||
        entry.object_key !== `${PREFIX}/objects/sha256/${entry.sha256}.json` ||
        (previous !== undefined && previous.key >= entry.key)
      )
        throw new LiveWeatherV2ReadError("INTEGRITY_FAILURE", 502);
    }
    const first = leaf[0];
    const last = leaf.at(-1);
    if (
      depth + 1 !== tree.height ||
      !first ||
      !last ||
      first.key !== ref.min_key ||
      last.key !== ref.max_key
    )
      throw new LiveWeatherV2ReadError("INTEGRITY_FAILURE", 502);
  } else {
    const branch = node.entries as ChildEntry[];
    for (let index = 0; index < branch.length; index += 1) {
      const entry = branch[index];
      const previous = index > 0 ? branch[index - 1] : undefined;
      if (
        !entry ||
        entry.min_key > entry.max_key ||
        entry.object_key !== `${PREFIX}/objects/sha256/${entry.sha256}.json` ||
        (previous !== undefined && previous.max_key >= entry.min_key)
      )
        throw new LiveWeatherV2ReadError("INTEGRITY_FAILURE", 502);
    }
    const first = branch[0];
    const last = branch.at(-1);
    if (
      depth + 1 >= tree.height ||
      !first ||
      !last ||
      first.min_key !== ref.min_key ||
      last.max_key !== ref.max_key
    )
      throw new LiveWeatherV2ReadError("INTEGRITY_FAILURE", 502);
  }
  return node;
}

async function findExactPage(
  bundle: PointerAndManifest,
  key: string,
  ref = bundle.manifest.timeline_index.root,
  depth = 0,
): Promise<TimelineEntry | null> {
  if (!ref) return null;
  if (key < ref.min_key || key > ref.max_key) return null;
  const node = await readIndexNode(bundle, ref, depth);
  if (node.node_type === "LEAF")
    return (node.entries as TimelineEntry[]).find((entry) => entry.key === key) ?? null;
  const child = (node.entries as ChildEntry[]).find(
    (entry) => entry.min_key <= key && key <= entry.max_key,
  );
  return child ? findExactPage(bundle, key, child, depth + 1) : null;
}

async function findPredecessor(
  bundle: PointerAndManifest,
  key: string,
  ref = bundle.manifest.timeline_index.root,
  depth = 0,
): Promise<TimelineEntry | null> {
  if (!ref || key <= ref.min_key) return null;
  const node = await readIndexNode(bundle, ref, depth);
  if (node.node_type === "LEAF") {
    const candidates = (node.entries as TimelineEntry[]).filter((entry) => entry.key < key);
    return candidates.at(-1) ?? null;
  }
  const children = node.entries as ChildEntry[];
  for (const child of children.slice().reverse()) {
    if (child.min_key >= key) continue;
    const result = await findPredecessor(bundle, key, child, depth + 1);
    if (result) return result;
  }
  return null;
}

export async function loadLiveWeatherV2Timeline(
  locationId: string,
  cursor?: string | null,
  options: ReadOptions = {},
): Promise<LiveWeatherV2TimelineResponse> {
  if (!LOCATION_ID.test(locationId)) throw new LiveWeatherV2ReadError("LOCATION_ID_INVALID", 400);
  const bundle = await readPointerAndManifest(options);
  if (!bundle.manifest.location_ids.includes(locationId))
    throw new LiveWeatherV2ReadError("LOCATION_NOT_FOUND", 404);
  const locationCount = bundle.manifest.location_history_counts[locationId] ?? 0;
  const range = bundle.manifest.location_target_date_ranges[locationId];
  let entry: TimelineEntry | null = null;
  if (locationCount > 0) {
    const before = cursor ? decodeCursor(cursor, locationId) : null;
    if (before && before.snapshot_id !== bundle.pointer.snapshot_id)
      throw new LiveWeatherV2ReadError("TIMELINE_SNAPSHOT_CHANGED", 409);
    const key = before?.before_key ?? (range?.last ? `${locationId}|${range.last}` : "");
    if (!key) throw new LiveWeatherV2ReadError("INTEGRITY_FAILURE", 502);
    entry = before ? await findPredecessor(bundle, key) : await findExactPage(bundle, key);
    if (!entry) {
      if (!cursor && range?.last) throw new LiveWeatherV2ReadError("INTEGRITY_FAILURE", 502);
      return LiveWeatherV2TimelineResponseSchema.parse({
        schema_version: "weather-live-timeline-response/v2",
        run_id: LIVE_WEATHER_RUN_ID,
        snapshot_id: bundle.pointer.snapshot_id,
        delta_table_version: bundle.pointer.delta_table_version,
        location_id: locationId,
        historical_record_count: locationCount,
        delivered_record_count: 0,
        record_limit: 64,
        next_cursor: null,
        forecasts: [],
        integrity: {
          state: "PASS",
          manifest_sha256: bundle.pointer.manifest_sha256,
          index_root_sha256: bundle.manifest.timeline_index.root?.sha256 ?? null,
          page_sha256: null,
        },
      });
    }
  }

  let forecasts: ReturnType<typeof TimelinePageSchema.parse>["forecasts"] = [];
  let pageSha: string | null = null;
  if (entry) {
    const pageBytes = await readVerifiedReference(bundle.readObject, entry, MAX_PAGE_BYTES);
    pageSha = entry.sha256;
    let page: ReturnType<typeof TimelinePageSchema.parse>;
    try {
      page = TimelinePageSchema.parse(JSON.parse(pageBytes.toString("utf8")));
    } catch {
      throw new LiveWeatherV2ReadError("INTEGRITY_FAILURE", 502);
    }
    if (
      page.run_id !== LIVE_WEATHER_RUN_ID ||
      page.location_id !== locationId ||
      page.target_date_utc !== entry.target_date_utc ||
      page.record_count !== entry.record_count ||
      page.forecasts[0]?.target_time_utc !== entry.first_target_time_utc ||
      page.forecasts.at(-1)?.target_time_utc !== entry.last_target_time_utc
    )
      throw new LiveWeatherV2ReadError("INTEGRITY_FAILURE", 502);
    forecasts = page.forecasts;
  }
  const hasOlder = Boolean(entry && range?.first && entry.key > `${locationId}|${range.first}`);
  const nextCursor =
    hasOlder && entry
      ? encodeCursor({
          schema_version: "weather-live-timeline-cursor/v2",
          run_id: LIVE_WEATHER_RUN_ID,
          snapshot_id: bundle.pointer.snapshot_id,
          location_id: locationId,
          before_key: entry.key,
        })
      : null;
  return LiveWeatherV2TimelineResponseSchema.parse({
    schema_version: "weather-live-timeline-response/v2",
    run_id: LIVE_WEATHER_RUN_ID,
    snapshot_id: bundle.pointer.snapshot_id,
    delta_table_version: bundle.pointer.delta_table_version,
    location_id: locationId,
    historical_record_count: locationCount,
    delivered_record_count: forecasts.length,
    record_limit: 64,
    next_cursor: nextCursor,
    forecasts,
    integrity: {
      state: "PASS",
      manifest_sha256: bundle.pointer.manifest_sha256,
      index_root_sha256: bundle.manifest.timeline_index.root?.sha256 ?? null,
      page_sha256: pageSha,
    },
  });
}
