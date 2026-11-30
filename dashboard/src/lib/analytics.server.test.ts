import { readFile } from "node:fs/promises";
import path from "node:path";
import { beforeAll, beforeEach, describe, expect, it, vi } from "vitest";

const { readObjectMock } = vi.hoisted(() => ({ readObjectMock: vi.fn() }));

import {
  AnalyticsIntegrityError,
  AnalyticsSourceUnavailableError,
  loadAnalyticsBootstrap,
  readAnalyticsArtifactById,
} from "@/lib/analytics.server";

const PACKAGE_ID = "b4c8e5e2f7ed6ca8b07b";
const PREFIX = `dashboard-analytics/${PACKAGE_ID}`;
const packageDirectory = path.resolve(
  process.cwd(),
  "../data/runtime/dashboard-export",
  PACKAGE_ID,
);
let fixtureObjects: Map<string, Uint8Array>;

beforeAll(async () => {
  const manifestBytes = new Uint8Array(
    await readFile(path.join(packageDirectory, "manifest.json")),
  );
  const manifest = JSON.parse(new TextDecoder().decode(manifestBytes)) as {
    artifacts: Record<string, unknown>;
  };
  fixtureObjects = new Map([[`${PREFIX}/manifest.json`, manifestBytes]]);
  for (const artifactName of Object.keys(manifest.artifacts)) {
    fixtureObjects.set(
      `${PREFIX}/${artifactName}`,
      new Uint8Array(await readFile(path.join(packageDirectory, artifactName))),
    );
  }
});

beforeEach(() => {
  readObjectMock.mockImplementation(async (key: string) => {
    const value = fixtureObjects.get(key);
    if (!value) {
      throw Object.assign(new Error("missing object"), {
        name: "NoSuchKey",
        $metadata: { httpStatusCode: 404 },
      });
    }
    return value.slice();
  });
});

describe("Worker analytics R2 adapter", () => {
  it("loads the verified frozen cohort package from its fixed private prefix", async () => {
    const result = await loadAnalyticsBootstrap(readObjectMock);

    expect(result?.manifest).toMatchObject({
      package_id: PACKAGE_ID,
      cohort_id: "prospective-t2h-20261010T120000Z",
      run_id: "20261010T111433Z-prospective-live-t2h-v1",
      dimensions: { evaluated_slots: 10_584, expected_slots: 10_584 },
    });
    expect(result?.summary.population.n).toBe(10_584);
    expect(result?.locations.locations).toHaveLength(63);
    expect(result?.hourly.hours).toHaveLength(168);
    expect(readObjectMock.mock.calls[0][0]).toBe(`${PREFIX}/manifest.json`);
    expect(readObjectMock.mock.calls.every(([key]) => String(key).startsWith(`${PREFIX}/`))).toBe(
      true,
    );
  });

  it("serves the exact manifest bytes only after frozen checksum and schema validation", async () => {
    const expectedBytes = fixtureObjects.get(`${PREFIX}/manifest.json`);
    if (!expectedBytes) throw new Error("official manifest fixture missing");

    const bytes = await readAnalyticsArtifactById(PACKAGE_ID, "manifest.json", readObjectMock);

    expect(bytes).toEqual(expectedBytes);
    expect(JSON.parse(new TextDecoder().decode(bytes))).toMatchObject({ package_id: PACKAGE_ID });
    expect(readObjectMock).toHaveBeenCalledTimes(1);
    expect(readObjectMock).toHaveBeenCalledWith(`${PREFIX}/manifest.json`, 32_768);
  });

  it("serves only allowlisted, integrity-checked artifacts from the frozen package", async () => {
    const bytes = await readAnalyticsArtifactById(
      PACKAGE_ID,
      "partitions/2026-10-17.json",
      readObjectMock,
    );
    const partition = JSON.parse(new TextDecoder().decode(bytes)) as {
      target_date_utc: string;
      rows: unknown[];
    };
    expect(partition.target_date_utc).toBe("2026-10-17");
    expect(partition.rows).toHaveLength(756);
    expect(readObjectMock.mock.calls.at(-1)?.[0]).toBe(`${PREFIX}/partitions/2026-10-17.json`);

    await expect(
      readAnalyticsArtifactById(PACKAGE_ID, "../manifest.json", readObjectMock),
    ).rejects.toBeInstanceOf(AnalyticsIntegrityError);
    await expect(
      readAnalyticsArtifactById("ffffffffffffffffffff", "summary.json", readObjectMock),
    ).rejects.toBeInstanceOf(AnalyticsIntegrityError);
  });

  it("fails closed on a modified manifest or artifact checksum", async () => {
    const originalManifest = fixtureObjects.get(`${PREFIX}/manifest.json`);
    if (!originalManifest) throw new Error("official manifest fixture missing");
    readObjectMock.mockImplementation(async (key: string) => {
      if (key === `${PREFIX}/manifest.json`) {
        const modified = originalManifest.slice();
        modified[0] ^= 1;
        return modified;
      }
      return fixtureObjects.get(key)?.slice() ?? new Uint8Array();
    });
    await expect(loadAnalyticsBootstrap(readObjectMock)).rejects.toBeInstanceOf(
      AnalyticsIntegrityError,
    );
    await expect(
      readAnalyticsArtifactById(PACKAGE_ID, "manifest.json", readObjectMock),
    ).rejects.toBeInstanceOf(AnalyticsIntegrityError);

    readObjectMock.mockImplementation(async (key: string) => {
      const value = fixtureObjects.get(key)?.slice();
      if (!value) throw new Error("missing");
      if (key === `${PREFIX}/summary.json`) value[0] ^= 1;
      return value;
    });
    await expect(loadAnalyticsBootstrap(readObjectMock)).rejects.toBeInstanceOf(
      AnalyticsIntegrityError,
    );
  });

  it("reports a missing private package without falling back to local files", async () => {
    readObjectMock.mockRejectedValue(
      Object.assign(new Error("private object not found"), {
        name: "NoSuchKey",
        $metadata: { httpStatusCode: 404 },
      }),
    );
    await expect(loadAnalyticsBootstrap(readObjectMock)).resolves.toBeNull();
    expect(readObjectMock).toHaveBeenCalledTimes(1);
    expect(readObjectMock).toHaveBeenCalledWith(`${PREFIX}/manifest.json`, 32_768);
  });

  it("classifies denied R2 reads as source unavailable, not integrity failure", async () => {
    readObjectMock.mockRejectedValue(
      Object.assign(new Error("private object access denied"), {
        $metadata: { httpStatusCode: 403 },
      }),
    );

    await expect(loadAnalyticsBootstrap(readObjectMock)).rejects.toBeInstanceOf(
      AnalyticsSourceUnavailableError,
    );
    await expect(
      readAnalyticsArtifactById(PACKAGE_ID, "summary.json", readObjectMock),
    ).rejects.toBeInstanceOf(AnalyticsSourceUnavailableError);
  });

  it("keeps a missing manifest-declared artifact classified as an integrity failure", async () => {
    readObjectMock.mockImplementation(async (key: string) => {
      if (key === `${PREFIX}/manifest.json`) {
        const manifest = fixtureObjects.get(key);
        if (manifest) return manifest.slice();
      }
      throw Object.assign(new Error("declared artifact missing"), {
        name: "NoSuchKey",
        $metadata: { httpStatusCode: 404 },
      });
    });

    await expect(
      readAnalyticsArtifactById(PACKAGE_ID, "summary.json", readObjectMock),
    ).rejects.toBeInstanceOf(AnalyticsIntegrityError);
  });
});
