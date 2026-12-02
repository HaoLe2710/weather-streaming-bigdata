import "server-only";

import { createHash, randomUUID } from "node:crypto";
import type { Stats } from "node:fs";
import { lstat, readFile } from "node:fs/promises";
import path from "node:path";
import { GetObjectCommand, S3Client } from "@aws-sdk/client-s3";
import {
  LIVE_WEATHER_RUN_ID,
  type LiveWeatherEnvelope,
  LiveWeatherEnvelopeSchema,
  LiveWeatherManifestSchema,
  LiveWeatherPointerSchema,
  type LiveWeatherSnapshot,
  LiveWeatherSnapshotSchema,
} from "@/lib/live-weather-schema";

const MAX_POINTER_BYTES = 16_384;
const MAX_MANIFEST_BYTES = 32_768;
const MAX_SNAPSHOT_BYTES = 16_000_000;
const MAX_FUTURE_SKEW_SECONDS = 60;
const DEFAULT_LIVE_ROOT = path.resolve(
  /* turbopackIgnore: true */ process.cwd(),
  "../data/runtime/live-weather",
  LIVE_WEATHER_RUN_ID,
);

type SourceMode = "LOCAL" | "R2" | "UNKNOWN";
type UnavailableReason =
  | "SNAPSHOT_NOT_PUBLISHED"
  | "INTEGRITY_FAILURE"
  | "SOURCE_CONFIGURATION_INVALID"
  | "R2_CREDENTIALS_NOT_CONFIGURED"
  | "R2_CONFIGURATION_INVALID"
  | "R2_UNAUTHORIZED"
  | "R2_TIMEOUT"
  | "R2_UNAVAILABLE";
type RemoteReader = (key: string, maxBytes: number) => Promise<Buffer>;
type VerifiedR2Snapshot = {
  snapshot: LiveWeatherSnapshot;
  snapshotBytesLength: number;
  snapshotSha256: string;
  manifestSha256: string;
};
type VerifiedR2SnapshotCacheEntry = {
  key: string;
  expiresAtMonotonicMs: number;
  verified: VerifiedR2Snapshot;
};
type ResourceTimingContext = { operationId: string } | null;
type LoadOptions = {
  root?: string;
  now?: Date;
  source?: "local" | "r2";
  remoteReader?: RemoteReader;
};

class RemoteReadFailure extends Error {
  readonly reason: UnavailableReason;

  constructor(reason: UnavailableReason) {
    super(reason);
    this.reason = reason;
  }
}

const MAX_IN_FLIGHT_R2_SNAPSHOT_VERIFICATIONS = 8;
const VERIFIED_R2_SNAPSHOT_CACHE_TTL_MS = 15_000;
const MAX_CACHEABLE_R2_SNAPSHOT_BYTES = 5_000_000;
const inFlightR2SnapshotVerifications = new Map<string, Promise<VerifiedR2Snapshot>>();
let verifiedR2SnapshotCache: VerifiedR2SnapshotCacheEntry | undefined;
const remoteReaderIds = new WeakMap<RemoteReader, number>();
let nextRemoteReaderId = 1;

function beginResourceTiming(): ResourceTimingContext {
  return process.env.DASHBOARD_RESOURCE_DIAGNOSTICS === "1" ? { operationId: randomUUID() } : null;
}

function resourceTimingStart(context: ResourceTimingContext): number | null {
  return context ? performance.now() : null;
}

function resourceTimingEnd(
  context: ResourceTimingContext,
  stage: string,
  startedAt: number | null,
): void {
  if (!context || startedAt === null) return;
  console.info(
    JSON.stringify({
      event: "weatherstream_resource_stage",
      operation_id: context.operationId,
      component: "live_weather_r2_snapshot",
      stage,
      elapsed_ms: Math.round((performance.now() - startedAt) * 100) / 100,
    }),
  );
}

function remoteReaderIdentity(reader: RemoteReader | undefined): string {
  if (!reader) return "s3-client";
  const existing = remoteReaderIds.get(reader);
  if (existing !== undefined) return `injected-${existing}`;
  const identity = nextRemoteReaderId++;
  remoteReaderIds.set(reader, identity);
  return `injected-${identity}`;
}

function digest(buffer: Buffer): string {
  return createHash("sha256").update(buffer).digest("hex");
}

function unavailable(
  now: Date,
  sourceMode: SourceMode,
  reason: UnavailableReason,
): LiveWeatherEnvelope {
  return LiveWeatherEnvelopeSchema.parse({
    state: "UNAVAILABLE",
    source_mode: sourceMode,
    received_at_utc: now.toISOString(),
    reason,
  });
}

async function readRegularFile(
  root: string,
  relativePath: string,
  maxBytes: number,
): Promise<Buffer> {
  const target = path.resolve(root, relativePath);
  const relative = path.relative(root, target);
  if (relative.startsWith(`..${path.sep}`) || relative === ".." || path.isAbsolute(relative)) {
    throw new Error("snapshot path escaped run root");
  }
  const info = await lstat(target);
  if (!info.isFile() || info.isSymbolicLink() || info.size > maxBytes) {
    throw new Error("snapshot artifact is not a bounded regular file");
  }
  return readFile(target);
}

function rootDirectory(options: LoadOptions): string {
  const configured = options.root ?? process.env.DASHBOARD_LIVE_WEATHER_DIR;
  return configured
    ? path.resolve(/* turbopackIgnore: true */ process.cwd(), configured)
    : DEFAULT_LIVE_ROOT;
}

function availableEnvelope(
  now: Date,
  sourceMode: "LOCAL" | "R2",
  snapshot: LiveWeatherSnapshot,
  snapshotSha256: string,
  manifestSha256: string,
): LiveWeatherEnvelope {
  const receivedMs = now.getTime();
  const snapshotAge = (receivedMs - Date.parse(snapshot.snapshot_exported_at_utc)) / 1000;
  const sourceAge = snapshot.latest_source_timestamp_utc
    ? (receivedMs - Date.parse(snapshot.latest_source_timestamp_utc)) / 1000
    : null;
  const retrievalAge = snapshot.latest_source_retrieved_at_utc
    ? (receivedMs - Date.parse(snapshot.latest_source_retrieved_at_utc)) / 1000
    : null;
  if (
    snapshotAge < -MAX_FUTURE_SKEW_SECONDS ||
    (sourceAge !== null && sourceAge < -MAX_FUTURE_SKEW_SECONDS) ||
    (retrievalAge !== null && retrievalAge < -MAX_FUTURE_SKEW_SECONDS)
  ) {
    throw new Error("snapshot contains timestamps too far in the future");
  }
  const freshness = {
    max_age_seconds: 5_400 as const,
    snapshot_age_seconds: Math.max(0, snapshotAge),
    source_age_seconds: sourceAge === null ? null : Math.max(0, sourceAge),
    source_retrieval_age_seconds: retrievalAge === null ? null : Math.max(0, retrievalAge),
  };
  const isStale =
    freshness.snapshot_age_seconds > freshness.max_age_seconds ||
    (freshness.source_age_seconds ?? 0) > freshness.max_age_seconds ||
    (freshness.source_retrieval_age_seconds ?? 0) > freshness.max_age_seconds;
  return LiveWeatherEnvelopeSchema.parse({
    state: snapshot.record_count === 0 ? "EMPTY" : isStale ? "STALE" : "FRESH",
    source_mode: sourceMode,
    received_at_utc: now.toISOString(),
    freshness,
    integrity: { snapshot_sha256: snapshotSha256, manifest_sha256: manifestSha256 },
    snapshot,
  });
}

async function loadLocalSnapshot(options: LoadOptions, now: Date): Promise<LiveWeatherEnvelope> {
  const root = rootDirectory(options);
  const rootInfo: Stats | null = await lstat(root).catch(() => null);
  if (!rootInfo) return unavailable(now, "LOCAL", "SNAPSHOT_NOT_PUBLISHED");
  if (
    !rootInfo.isDirectory() ||
    rootInfo.isSymbolicLink() ||
    path.basename(root) !== LIVE_WEATHER_RUN_ID
  ) {
    return unavailable(now, "LOCAL", "INTEGRITY_FAILURE");
  }

  const pointerInfo = await lstat(path.join(root, "current.json")).catch(() => null);
  if (!pointerInfo) return unavailable(now, "LOCAL", "SNAPSHOT_NOT_PUBLISHED");
  if (
    !pointerInfo.isFile() ||
    pointerInfo.isSymbolicLink() ||
    pointerInfo.size > MAX_POINTER_BYTES
  ) {
    return unavailable(now, "LOCAL", "INTEGRITY_FAILURE");
  }

  try {
    const pointerBytes = await readRegularFile(root, "current.json", MAX_POINTER_BYTES);
    const pointer = LiveWeatherPointerSchema.parse(JSON.parse(pointerBytes.toString("utf8")));
    const snapshotsRoot = path.join(root, "snapshots");
    const snapshotsRootInfo = await lstat(snapshotsRoot);
    if (!snapshotsRootInfo.isDirectory() || snapshotsRootInfo.isSymbolicLink()) {
      throw new Error("snapshots directory is missing or unsafe");
    }
    const snapshotDir = path.join(snapshotsRoot, pointer.snapshot_id);
    const snapshotDirInfo = await lstat(snapshotDir);
    if (!snapshotDirInfo.isDirectory() || snapshotDirInfo.isSymbolicLink()) {
      throw new Error("snapshot directory is missing or unsafe");
    }
    const manifestBytes = await readRegularFile(
      root,
      path.join("snapshots", pointer.snapshot_id, "manifest.json"),
      MAX_MANIFEST_BYTES,
    );
    if (digest(manifestBytes) !== pointer.manifest_sha256) {
      throw new Error("manifest checksum does not match current pointer");
    }
    const manifest = LiveWeatherManifestSchema.parse(JSON.parse(manifestBytes.toString("utf8")));
    const snapshotBytes = await readRegularFile(
      root,
      path.join("snapshots", pointer.snapshot_id, "snapshot.json"),
      MAX_SNAPSHOT_BYTES,
    );
    const snapshotSha = digest(snapshotBytes);
    if (
      snapshotSha !== manifest.snapshot_sha256 ||
      snapshotBytes.byteLength !== manifest.snapshot_bytes
    ) {
      throw new Error("snapshot checksum or byte count does not match manifest");
    }
    const snapshot = LiveWeatherSnapshotSchema.parse(JSON.parse(snapshotBytes.toString("utf8")));
    validateArtifactIdentity(pointer, manifest, snapshot);
    return availableEnvelope(now, "LOCAL", snapshot, snapshotSha, digest(manifestBytes));
  } catch {
    return unavailable(now, "LOCAL", "INTEGRITY_FAILURE");
  }
}

function validateArtifactIdentity(
  pointer: ReturnType<typeof LiveWeatherPointerSchema.parse>,
  manifest: ReturnType<typeof LiveWeatherManifestSchema.parse>,
  snapshot: LiveWeatherSnapshot,
): void {
  const expectedSnapshotId = `delta-v${snapshot.delta_table_version}-${snapshot.snapshot_id.split("-").at(-1)}`;
  if (
    snapshot.snapshot_id !== pointer.snapshot_id ||
    snapshot.snapshot_id !== manifest.snapshot_id ||
    snapshot.snapshot_id !== expectedSnapshotId ||
    snapshot.run_id !== pointer.run_id ||
    snapshot.delta_table_version !== pointer.delta_table_version ||
    snapshot.delta_table_version !== manifest.delta_table_version ||
    snapshot.snapshot_exported_at_utc !== pointer.snapshot_exported_at_utc ||
    snapshot.snapshot_exported_at_utc !== manifest.snapshot_exported_at_utc ||
    snapshot.record_count !== manifest.record_count
  ) {
    throw new Error("pointer, manifest, and snapshot identities do not agree");
  }
}

function r2Configuration(): {
  endpoint: string;
  bucket: string;
  accessKeyId: string;
  secretAccessKey: string;
} {
  const endpoint = process.env.DASHBOARD_LIVE_WEATHER_R2_ENDPOINT ?? "";
  const bucket = process.env.DASHBOARD_LIVE_WEATHER_R2_BUCKET ?? "";
  const accessKeyId = process.env.DASHBOARD_LIVE_WEATHER_R2_ACCESS_KEY_ID ?? "";
  const secretAccessKey = process.env.DASHBOARD_LIVE_WEATHER_R2_SECRET_ACCESS_KEY ?? "";
  if (!endpoint || !bucket || !accessKeyId || !secretAccessKey) {
    throw new RemoteReadFailure("R2_CREDENTIALS_NOT_CONFIGURED");
  }
  let parsed: URL;
  try {
    parsed = new URL(endpoint);
  } catch {
    throw new RemoteReadFailure("R2_CONFIGURATION_INVALID");
  }
  if (
    parsed.protocol !== "https:" ||
    !/^[a-f0-9]{32}\.r2\.cloudflarestorage\.com$/iu.test(parsed.hostname) ||
    !["", "/"].includes(parsed.pathname) ||
    parsed.username ||
    parsed.password ||
    parsed.search ||
    parsed.hash ||
    !/^[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]$/u.test(bucket)
  ) {
    throw new RemoteReadFailure("R2_CONFIGURATION_INVALID");
  }
  return { endpoint, bucket, accessKeyId, secretAccessKey };
}

let cachedR2Client: S3Client | undefined;
function r2Client(): S3Client {
  if (cachedR2Client) return cachedR2Client;
  const settings = r2Configuration();
  cachedR2Client = new S3Client({
    endpoint: settings.endpoint,
    region: "auto",
    forcePathStyle: true,
    maxAttempts: 2,
    credentials: { accessKeyId: settings.accessKeyId, secretAccessKey: settings.secretAccessKey },
  });
  return cachedR2Client;
}

async function responseBodyToBuffer(body: unknown, maxBytes: number): Promise<Buffer> {
  if (Buffer.isBuffer(body) || body instanceof Uint8Array) {
    if (body.byteLength > maxBytes) throw new Error("object exceeds byte limit");
    return Buffer.from(body);
  }
  if (!body || typeof body !== "object") throw new Error("object response has no body");
  const transform = (body as { transformToByteArray?: () => Promise<Uint8Array> })
    .transformToByteArray;
  if (typeof transform === "function") {
    const bytes = await transform.call(body);
    if (bytes.byteLength > maxBytes) throw new Error("object exceeds byte limit");
    return Buffer.from(bytes);
  }
  const iterable = body as AsyncIterable<Uint8Array>;
  if (typeof iterable[Symbol.asyncIterator] !== "function")
    throw new Error("object response is not a readable stream");
  const chunks: Buffer[] = [];
  let length = 0;
  for await (const chunk of iterable) {
    const value = Buffer.from(chunk);
    length += value.length;
    if (length > maxBytes) throw new Error("object exceeds byte limit");
    chunks.push(value);
  }
  return Buffer.concat(chunks, length);
}

function remoteFailure(key: string, error: unknown): RemoteReadFailure {
  const value = error as { name?: string; $metadata?: { httpStatusCode?: number }; Code?: string };
  const status = value?.$metadata?.httpStatusCode;
  const code = String(value?.Code ?? value?.name ?? "").toLowerCase();
  if (status === 404 || code === "nosuchkey" || code === "notfound") {
    return new RemoteReadFailure(
      key.endsWith("/current.json") ? "SNAPSHOT_NOT_PUBLISHED" : "INTEGRITY_FAILURE",
    );
  }
  if (
    status === 401 ||
    status === 403 ||
    code.includes("accessdenied") ||
    code.includes("unauthorized")
  ) {
    return new RemoteReadFailure("R2_UNAUTHORIZED");
  }
  if (code.includes("timeout") || code.includes("abort") || code.includes("etimedout")) {
    return new RemoteReadFailure("R2_TIMEOUT");
  }
  return new RemoteReadFailure("R2_UNAVAILABLE");
}

async function verifyR2SnapshotForPointer(
  pointer: ReturnType<typeof LiveWeatherPointerSchema.parse>,
  prefix: string,
  safeRead: (key: string, maxBytes: number) => Promise<Buffer>,
  timing: ResourceTimingContext,
): Promise<VerifiedR2Snapshot> {
  const manifestKey = `${prefix}/snapshots/${pointer.snapshot_id}/manifest.json`;
  const snapshotKey = `${prefix}/snapshots/${pointer.snapshot_id}/snapshot.json`;
  let stageStartedAt = resourceTimingStart(timing);
  const manifestBytes = await safeRead(manifestKey, MAX_MANIFEST_BYTES).catch((error: unknown) => {
    if (error instanceof RemoteReadFailure) throw error;
    throw remoteFailure(manifestKey, error);
  });
  resourceTimingEnd(timing, "manifest_read", stageStartedAt);
  stageStartedAt = resourceTimingStart(timing);
  if (digest(manifestBytes) !== pointer.manifest_sha256) {
    throw new Error("manifest digest mismatch");
  }
  const manifest = LiveWeatherManifestSchema.parse(JSON.parse(manifestBytes.toString("utf8")));
  resourceTimingEnd(timing, "manifest_digest_parse_schema", stageStartedAt);
  stageStartedAt = resourceTimingStart(timing);
  const snapshotBytes = await safeRead(snapshotKey, MAX_SNAPSHOT_BYTES).catch((error: unknown) => {
    if (error instanceof RemoteReadFailure) throw error;
    throw remoteFailure(snapshotKey, error);
  });
  resourceTimingEnd(timing, "snapshot_read", stageStartedAt);
  stageStartedAt = resourceTimingStart(timing);
  const snapshotSha256 = digest(snapshotBytes);
  if (
    snapshotSha256 !== manifest.snapshot_sha256 ||
    snapshotBytes.byteLength !== manifest.snapshot_bytes
  ) {
    throw new Error("snapshot digest or byte count mismatch");
  }
  const snapshot = LiveWeatherSnapshotSchema.parse(JSON.parse(snapshotBytes.toString("utf8")));
  validateArtifactIdentity(pointer, manifest, snapshot);
  resourceTimingEnd(timing, "snapshot_digest_parse_schema_identity", stageStartedAt);
  return {
    snapshot,
    snapshotBytesLength: snapshotBytes.byteLength,
    snapshotSha256,
    manifestSha256: digest(manifestBytes),
  };
}

async function loadR2Snapshot(options: LoadOptions, now: Date): Promise<LiveWeatherEnvelope> {
  let settings: ReturnType<typeof r2Configuration> | undefined;
  try {
    settings = r2Configuration();
    const read = options.remoteReader
      ? options.remoteReader
      : async (key: string, maxBytes: number) => {
          const response = await r2Client().send(
            new GetObjectCommand({ Bucket: settings?.bucket, Key: key }),
            { abortSignal: AbortSignal.timeout(10_000) },
          );
          if (typeof response.ContentLength === "number" && response.ContentLength > maxBytes) {
            throw new Error("object exceeds byte limit");
          }
          const buffer = await responseBodyToBuffer(response.Body, maxBytes);
          if (
            typeof response.ContentLength === "number" &&
            response.ContentLength !== buffer.byteLength
          ) {
            throw new Error("object length does not match response metadata");
          }
          return buffer;
        };
    const safeRead = async (key: string, maxBytes: number) => {
      const bytes = await read(key, maxBytes);
      if (!Buffer.isBuffer(bytes) || bytes.byteLength > maxBytes) {
        throw new RemoteReadFailure("INTEGRITY_FAILURE");
      }
      return bytes;
    };
    const prefix = `weather/live/${LIVE_WEATHER_RUN_ID}`;
    const pointerKey = `${prefix}/current.json`;
    let pointerBytes: Buffer;
    const timing = beginResourceTiming();
    let stageStartedAt = resourceTimingStart(timing);
    try {
      pointerBytes = await safeRead(pointerKey, MAX_POINTER_BYTES);
    } catch (error) {
      if (error instanceof RemoteReadFailure) throw error;
      throw remoteFailure(pointerKey, error);
    }
    resourceTimingEnd(timing, "pointer_read", stageStartedAt);
    stageStartedAt = resourceTimingStart(timing);
    try {
      const pointer = LiveWeatherPointerSchema.parse(JSON.parse(pointerBytes.toString("utf8")));
      resourceTimingEnd(timing, "pointer_parse_schema", stageStartedAt);
      const verificationKey = JSON.stringify([
        settings.endpoint,
        settings.bucket,
        remoteReaderIdentity(options.remoteReader),
        pointer.run_id,
        pointer.snapshot_id,
        pointer.delta_table_version,
        pointer.snapshot_exported_at_utc,
        pointer.manifest_sha256,
      ]);
      const cacheNow = performance.now();
      const cached = verifiedR2SnapshotCache;
      if (cached && (cached.key !== verificationKey || cached.expiresAtMonotonicMs <= cacheNow)) {
        verifiedR2SnapshotCache = undefined;
      }
      let verified =
        verifiedR2SnapshotCache?.key === verificationKey &&
        verifiedR2SnapshotCache.expiresAtMonotonicMs > cacheNow
          ? verifiedR2SnapshotCache.verified
          : undefined;
      if (verified) {
        const cacheHitStartedAt = resourceTimingStart(timing);
        resourceTimingEnd(timing, "verified_snapshot_cache_hit", cacheHitStartedAt);
      } else {
        let verifiedPromise = inFlightR2SnapshotVerifications.get(verificationKey);
        if (!verifiedPromise) {
          if (inFlightR2SnapshotVerifications.size >= MAX_IN_FLIGHT_R2_SNAPSHOT_VERIFICATIONS) {
            return unavailable(now, "R2", "R2_UNAVAILABLE");
          }
          const candidate = verifyR2SnapshotForPointer(pointer, prefix, safeRead, timing);
          inFlightR2SnapshotVerifications.set(verificationKey, candidate);
          const clearIfCurrent = () => {
            if (inFlightR2SnapshotVerifications.get(verificationKey) === candidate) {
              inFlightR2SnapshotVerifications.delete(verificationKey);
            }
          };
          void candidate.then(clearIfCurrent, clearIfCurrent);
          verifiedPromise = candidate;
        }
        const verificationWaitStartedAt = resourceTimingStart(timing);
        verified = await verifiedPromise;
        resourceTimingEnd(timing, "verified_snapshot_wait", verificationWaitStartedAt);
        if (verified.snapshotBytesLength <= MAX_CACHEABLE_R2_SNAPSHOT_BYTES) {
          verifiedR2SnapshotCache = {
            key: verificationKey,
            verified,
            expiresAtMonotonicMs: performance.now() + VERIFIED_R2_SNAPSHOT_CACHE_TTL_MS,
          };
        }
      }
      const freshnessStartedAt = resourceTimingStart(timing);
      const envelope = availableEnvelope(
        now,
        "R2",
        verified.snapshot,
        verified.snapshotSha256,
        verified.manifestSha256,
      );
      resourceTimingEnd(timing, "envelope_freshness", freshnessStartedAt);
      return envelope;
    } catch (error) {
      if (error instanceof RemoteReadFailure) throw error;
      return unavailable(now, "R2", "INTEGRITY_FAILURE");
    }
  } catch (error) {
    if (error instanceof RemoteReadFailure) return unavailable(now, "R2", error.reason);
    return unavailable(now, "R2", "R2_UNAVAILABLE");
  }
}

/** Read a bounded private R2 object using the same server-only least-privilege client. */
export async function readLiveWeatherR2Object(key: string, maxBytes: number): Promise<Buffer> {
  const settings = r2Configuration();
  const response = await r2Client().send(
    new GetObjectCommand({ Bucket: settings.bucket, Key: key }),
    { abortSignal: AbortSignal.timeout(10_000) },
  );
  if (typeof response.ContentLength === "number" && response.ContentLength > maxBytes) {
    throw new Error("object exceeds byte limit");
  }
  const buffer = await responseBodyToBuffer(response.Body, maxBytes);
  if (typeof response.ContentLength === "number" && response.ContentLength !== buffer.byteLength) {
    throw new Error("object length does not match response metadata");
  }
  return buffer;
}

export async function loadLiveWeatherSnapshot(
  options: LoadOptions = {},
): Promise<LiveWeatherEnvelope> {
  const now = options.now ?? new Date();
  const configuredSource = options.source ?? process.env.DASHBOARD_LIVE_WEATHER_SOURCE ?? "local";
  if (configuredSource === "local") return loadLocalSnapshot(options, now);
  if (configuredSource === "r2") return loadR2Snapshot(options, now);
  return unavailable(now, "UNKNOWN", "SOURCE_CONFIGURATION_INVALID");
}
