import "server-only";

import { readAnalyticsR2Object } from "@/lib/analytics-r2-reader.server";
import {
  type AnalyticsBootstrap,
  AnalyticsBootstrapSchema,
  type AnalyticsManifest,
  AnalyticsManifestSchema,
} from "@/lib/analytics-schema";

const EXPECTED_ARCHIVE_SHA256 = "5162d960c89f9b944dc09c3e5ee46626ae766c5da8e26fe850f64d781eed0768";
const EXPECTED_MANIFEST_SHA256 = "c623b2bbff462780506e8605d2518c3f8fcd0245a94fb22c46d753a0f8b8b4fe";
const EXPECTED_COHORT_ID = "prospective-t2h-20261010T120000Z";
const EXPECTED_RUN_ID = "20261010T111433Z-prospective-live-t2h-v1";
const EXPECTED_PACKAGE_ID = "b4c8e5e2f7ed6ca8b07b";
const PACKAGE_PREFIX = `dashboard-analytics/${EXPECTED_PACKAGE_ID}`;
const MAX_MANIFEST_BYTES = 32_768;
const MAX_ARTIFACT_BYTES = 4_000_000;
const PARTITION_DATES = [
  "2026-10-10",
  "2026-10-11",
  "2026-10-12",
  "2026-10-13",
  "2026-10-14",
  "2026-10-15",
  "2026-10-16",
  "2026-10-17",
] as const;
const ALLOWED_ARTIFACTS = new Set([
  "checksums.json",
  "error-distributions.json",
  "hourly.json",
  "integrity.json",
  "locations.json",
  "summary.json",
  ...PARTITION_DATES.map((date) => `partitions/${date}.json`),
]);

export class AnalyticsIntegrityError extends Error {
  constructor(message: string) {
    super(message);
    this.name = "AnalyticsIntegrityError";
  }
}

export class AnalyticsSourceUnavailableError extends Error {
  constructor(message: string) {
    super(message);
    this.name = "AnalyticsSourceUnavailableError";
  }
}

export type VerifiedAnalyticsPackage = {
  manifest: AnalyticsManifest;
  manifestBytes: Uint8Array;
};
export type AnalyticsObjectReader = (key: string, maxBytes: number) => Promise<Uint8Array>;

function defaultReader(): AnalyticsObjectReader {
  return readAnalyticsR2Object;
}

function text(bytes: Uint8Array): string {
  return new TextDecoder("utf-8", { fatal: true }).decode(bytes);
}

async function sha256(bytes: Uint8Array): Promise<string> {
  const digest = await crypto.subtle.digest("SHA-256", bytes.slice().buffer as ArrayBuffer);
  return [...new Uint8Array(digest)].map((value) => value.toString(16).padStart(2, "0")).join("");
}

function isMissingObject(error: unknown): boolean {
  const candidate = error as {
    name?: string;
    Code?: string;
    $metadata?: { httpStatusCode?: number };
  };
  return (
    candidate?.$metadata?.httpStatusCode === 404 ||
    candidate?.name === "NoSuchKey" ||
    candidate?.Code === "NoSuchKey"
  );
}

function validateManifest(value: unknown, packageId: string): AnalyticsManifest {
  const manifest = AnalyticsManifestSchema.parse(value);
  const names = Object.keys(manifest.artifacts).sort();
  const expectedNames = [...ALLOWED_ARTIFACTS].sort();
  if (
    packageId !== EXPECTED_PACKAGE_ID ||
    manifest.package_id !== packageId ||
    manifest.cohort_id !== EXPECTED_COHORT_ID ||
    manifest.run_id !== EXPECTED_RUN_ID ||
    manifest.source.archive_sha256 !== EXPECTED_ARCHIVE_SHA256 ||
    manifest.dimensions.target_hours !== 168 ||
    manifest.dimensions.locations !== 63 ||
    manifest.dimensions.expected_slots !== 10_584 ||
    manifest.dimensions.evaluated_slots !== 10_584 ||
    names.length !== expectedNames.length ||
    names.some((name, index) => name !== expectedNames[index]) ||
    Object.values(manifest.artifacts).some(
      (artifact) => artifact.bytes <= 0 || artifact.bytes > MAX_ARTIFACT_BYTES,
    )
  ) {
    throw new AnalyticsIntegrityError(
      "Analytics manifest does not match the frozen cohort package.",
    );
  }
  return manifest;
}

export async function findVerifiedAnalyticsPackage(
  reader: AnalyticsObjectReader = defaultReader(),
): Promise<VerifiedAnalyticsPackage | null> {
  let manifestBytes: Uint8Array;
  try {
    manifestBytes = await reader(`${PACKAGE_PREFIX}/manifest.json`, MAX_MANIFEST_BYTES);
  } catch (error) {
    if (isMissingObject(error)) return null;
    throw new AnalyticsSourceUnavailableError("Analytics manifest could not be read.");
  }
  if (manifestBytes.byteLength === 0 || manifestBytes.byteLength > MAX_MANIFEST_BYTES) {
    throw new AnalyticsIntegrityError("Analytics manifest exceeds the allowed size.");
  }
  if ((await sha256(manifestBytes)) !== EXPECTED_MANIFEST_SHA256) {
    throw new AnalyticsIntegrityError(
      "Analytics manifest checksum does not match the verified package.",
    );
  }
  try {
    const manifest = validateManifest(JSON.parse(text(manifestBytes)), EXPECTED_PACKAGE_ID);
    return { manifest, manifestBytes: manifestBytes.slice() };
  } catch (error) {
    if (error instanceof AnalyticsIntegrityError) throw error;
    throw new AnalyticsIntegrityError("Analytics manifest failed schema validation.");
  }
}

export async function readVerifiedArtifact(
  pkg: VerifiedAnalyticsPackage,
  artifactName: string,
  reader: AnalyticsObjectReader = defaultReader(),
): Promise<Uint8Array> {
  if (!ALLOWED_ARTIFACTS.has(artifactName)) {
    throw new AnalyticsIntegrityError("Artifact is not in the verified package allowlist.");
  }
  const expected = pkg.manifest.artifacts[artifactName];
  if (!expected || expected.bytes > MAX_ARTIFACT_BYTES) {
    throw new AnalyticsIntegrityError("Artifact is not declared by the verified package.");
  }
  let raw: Uint8Array;
  try {
    raw = await reader(`${PACKAGE_PREFIX}/${artifactName}`, expected.bytes);
  } catch (error) {
    if (isMissingObject(error)) {
      throw new AnalyticsIntegrityError("A declared analytics artifact is missing.");
    }
    throw new AnalyticsSourceUnavailableError("A verified analytics artifact could not be read.");
  }
  if (raw.byteLength !== expected.bytes || (await sha256(raw)) !== expected.sha256) {
    throw new AnalyticsIntegrityError("A verified analytics artifact failed integrity validation.");
  }
  return raw;
}

export async function loadAnalyticsBootstrap(
  reader: AnalyticsObjectReader = defaultReader(),
): Promise<AnalyticsBootstrap | null> {
  const pkg = await findVerifiedAnalyticsPackage(reader);
  if (!pkg) return null;
  const [summary, hourly, locations, integrity, errorDistributions] = await Promise.all([
    readVerifiedArtifact(pkg, "summary.json", reader),
    readVerifiedArtifact(pkg, "hourly.json", reader),
    readVerifiedArtifact(pkg, "locations.json", reader),
    readVerifiedArtifact(pkg, "integrity.json", reader),
    readVerifiedArtifact(pkg, "error-distributions.json", reader),
  ]);
  try {
    return AnalyticsBootstrapSchema.parse({
      manifest: pkg.manifest,
      summary: JSON.parse(text(summary)),
      hourly: JSON.parse(text(hourly)),
      locations: JSON.parse(text(locations)),
      integrity: JSON.parse(text(integrity)),
      errorDistributions: JSON.parse(text(errorDistributions)),
    });
  } catch {
    throw new AnalyticsIntegrityError("Verified analytics artifacts failed schema validation.");
  }
}

export async function readAnalyticsArtifactById(
  packageId: string,
  artifactName: string,
  reader: AnalyticsObjectReader = defaultReader(),
): Promise<Uint8Array> {
  if (packageId !== EXPECTED_PACKAGE_ID) {
    throw new AnalyticsIntegrityError("Requested package ID is not the frozen official cohort.");
  }
  const pkg = await findVerifiedAnalyticsPackage(reader);
  if (!pkg) {
    throw new AnalyticsSourceUnavailableError("No verified official cohort package is available.");
  }
  // The manifest is verified against a frozen package checksum rather than
  // self-declared in its own artifacts map. Return the exact bytes that passed
  // checksum and schema validation instead of treating it as a regular artifact.
  if (artifactName === "manifest.json") return pkg.manifestBytes.slice();
  return readVerifiedArtifact(pkg, artifactName, reader);
}
