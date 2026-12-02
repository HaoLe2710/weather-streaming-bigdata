import { createHash } from "node:crypto";
import { existsSync } from "node:fs";
import { mkdir, mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { afterEach, describe, expect, test, vi } from "vitest";

vi.mock("server-only", () => ({}));

import { loadLiveWeatherSnapshot } from "@/lib/live-weather.server";
import { LIVE_WEATHER_RUN_ID, LIVE_WEATHER_TOPIC } from "@/lib/live-weather-schema";

const tempDirs: string[] = [];
const now = new Date("2026-11-28T17:30:00.000Z");
const suppliedSnapshotRoot = path.resolve(
  process.cwd(),
  "../results/dashboard-live-weather/20261128T184335Z-dashboard-live-t2h",
);

function sha256(value: Buffer): string {
  return createHash("sha256").update(value).digest("hex");
}

function fixtureSnapshot(empty = false) {
  const forecast = {
    forecast_id: "a".repeat(64),
    run_id: LIVE_WEATHER_RUN_ID,
    location_id: "loc-01",
    feature_time_utc: "2026-11-28T16:00:00.000000Z",
    target_time_utc: "2026-11-28T18:00:00.000000Z",
    inference_time_utc: "2026-11-28T16:04:00.000000Z",
    forecast_persisted_at_utc: "2026-11-28T16:04:01.000000Z",
    source_timestamp_utc: "2026-11-28T16:00:00.000000Z",
    source_retrieved_at_utc: "2026-11-28T16:01:00.000000Z",
    prediction_temperature_c: 28.75,
    forecast_horizon_hours: 2,
    forecast_horizon_seconds: 7200,
    forecast_lead_seconds: 6960,
    model_id: "WEATHER_XGBOOST_GLOBAL_T2H_V1_1",
    model_sha256: "bd5ee153b2709ac661557bdd11f8322b80de1264c65a27d1d6c79fbcf63ee66a",
    feature_set_id: "WEATHER_FORECAST_FE_T2H_V1_1",
    feature_list_sha256: "20a5d2fb56d9b7231f4c43b39ad7a833298d76b1bfd0f127b2b251c57e5d7fd2",
    feature_count: 73,
    provider: "Open-Meteo",
    provider_endpoint: "https://api.open-meteo.com/v1/forecast",
    provider_model: "ecmwf_ifs",
    source: "OPEN_METEO_LIVE_HOURLY",
    source_event_id: "event-loc-01-16",
    persistence_receipt_kind: "NEW_DELTA_WRITE",
    persistence_record_sha256: "b".repeat(64),
    minimum_useful_lead_seconds: 3600,
    minimum_useful_lead_met: true,
  };
  return {
    schema_version: "weather-live-forecast-snapshot/v1",
    snapshot_id: `delta-v3-${"c".repeat(20)}`,
    run_id: LIVE_WEATHER_RUN_ID,
    snapshot_exported_at_utc: "2026-11-28T17:00:00.000000Z",
    delta_table_version: 3,
    delta_commit_at_utc: "2026-11-28T16:10:00.000000Z",
    record_count: empty ? 0 : 1,
    latest_source_timestamp_utc: empty ? null : "2026-11-28T16:00:00.000000Z",
    latest_source_retrieved_at_utc: empty ? null : "2026-11-28T16:01:00.000000Z",
    freshness: {
      max_age_seconds: 5400,
      source_age_seconds_at_export: empty ? null : 3600,
      source_retrieval_age_seconds_at_export: empty ? null : 3540,
      state_at_export: empty ? "UNKNOWN" : "FRESH",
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
    forecasts: empty ? [] : [forecast],
  };
}

async function createPublishedFixture(snapshot = fixtureSnapshot()) {
  const base = await mkdtemp(path.join(os.tmpdir(), "live-weather-dashboard-"));
  tempDirs.push(base);
  const root = path.join(base, LIVE_WEATHER_RUN_ID);
  const snapshotDir = path.join(root, "snapshots", snapshot.snapshot_id);
  await mkdir(snapshotDir, { recursive: true });
  const snapshotBytes = Buffer.from(JSON.stringify(snapshot));
  const manifest = {
    schema_version: "weather-live-forecast-manifest/v1",
    run_id: LIVE_WEATHER_RUN_ID,
    snapshot_id: snapshot.snapshot_id,
    delta_table_version: snapshot.delta_table_version,
    snapshot_exported_at_utc: snapshot.snapshot_exported_at_utc,
    record_count: snapshot.record_count,
    snapshot_bytes: snapshotBytes.byteLength,
    snapshot_sha256: sha256(snapshotBytes),
  };
  const manifestBytes = Buffer.from(JSON.stringify(manifest));
  await writeFile(path.join(snapshotDir, "snapshot.json"), snapshotBytes);
  await writeFile(path.join(snapshotDir, "manifest.json"), manifestBytes);
  await writeFile(
    path.join(root, "current.json"),
    JSON.stringify({
      schema_version: "weather-live-forecast-pointer/v1",
      run_id: LIVE_WEATHER_RUN_ID,
      snapshot_id: snapshot.snapshot_id,
      delta_table_version: snapshot.delta_table_version,
      snapshot_exported_at_utc: snapshot.snapshot_exported_at_utc,
      manifest_sha256: sha256(manifestBytes),
    }),
  );
  return { base, root, snapshotDir };
}

afterEach(async () => {
  await Promise.all(tempDirs.splice(0).map((dir) => rm(dir, { recursive: true, force: true })));
  vi.unstubAllEnvs();
  vi.restoreAllMocks();
});

describe("loadLiveWeatherSnapshot", () => {
  test.skipIf(!existsSync(path.join(suppliedSnapshotRoot, "current.json")))(
    "verifies the supplied real snapshot without changing its evidence bytes",
    async () => {
      const result = await loadLiveWeatherSnapshot({ root: suppliedSnapshotRoot, now: new Date() });
      expect(["FRESH", "STALE"]).toContain(result.state);
      expect(result.source_mode).toBe("LOCAL");
      if (result.state === "FRESH" || result.state === "STALE") {
        expect(result.snapshot.delta_table_version).toBe(12);
        expect(result.snapshot.record_count).toBe(756);
        expect(result.integrity.snapshot_sha256).toBe(
          "fcf25e14633e42c5266fd76f96d19a8622e215fb249de67d71f6e8a0d254518f",
        );
      }
    },
  );

  test("verifies pointer, manifest, snapshot checksum and pinned Delta identity", async () => {
    const { root } = await createPublishedFixture();
    const result = await loadLiveWeatherSnapshot({ root, now });
    expect(result.state).toBe("FRESH");
    expect(result.source_mode).toBe("LOCAL");
    if (result.state !== "UNAVAILABLE") {
      expect(result.snapshot.delta_table_version).toBe(3);
      expect(result.snapshot.record_count).toBe(1);
      expect(result.integrity.snapshot_sha256).toHaveLength(64);
    }
  });

  test("marks source at exactly 90 minutes fresh and older source stale", async () => {
    const { root } = await createPublishedFixture();
    const boundary = await loadLiveWeatherSnapshot({ root, now });
    expect(boundary.state).toBe("FRESH");
    const stale = await loadLiveWeatherSnapshot({
      root,
      now: new Date("2026-11-28T17:30:01.000Z"),
    });
    expect(stale.state).toBe("STALE");
  });

  test("marks an empty verified Delta snapshot EMPTY", async () => {
    const { root } = await createPublishedFixture(fixtureSnapshot(true));
    const result = await loadLiveWeatherSnapshot({
      root,
      now: new Date("2026-11-28T17:00:00.000Z"),
    });
    expect(result.state).toBe("EMPTY");
    if (result.state !== "UNAVAILABLE") expect(result.snapshot.forecasts).toHaveLength(0);
  });

  test("returns UNAVAILABLE when snapshot bytes fail integrity verification", async () => {
    const { root, snapshotDir } = await createPublishedFixture();
    await writeFile(path.join(snapshotDir, "snapshot.json"), "{}");
    const result = await loadLiveWeatherSnapshot({ root, now });
    expect(result).toMatchObject({ state: "UNAVAILABLE", reason: "INTEGRITY_FAILURE" });
  });

  test("isolates the approved run and reports a missing local export as UNAVAILABLE", async () => {
    const { base, root } = await createPublishedFixture();
    const wrongRunRoot = path.join(base, "another-run");
    await mkdir(wrongRunRoot);
    const wrongRun = await loadLiveWeatherSnapshot({ root: wrongRunRoot, now });
    expect(wrongRun).toMatchObject({ state: "UNAVAILABLE", reason: "INTEGRITY_FAILURE" });
    const missing = await loadLiveWeatherSnapshot({
      root: path.join(base, "unpublished", LIVE_WEATHER_RUN_ID),
      now,
    });
    expect(missing).toMatchObject({ state: "UNAVAILABLE", reason: "SNAPSHOT_NOT_PUBLISHED" });
    expect(root).toBe(path.join(base, LIVE_WEATHER_RUN_ID));
  });

  test("fails closed when pointer and snapshot versions disagree", async () => {
    const { root } = await createPublishedFixture();
    const pointerPath = path.join(root, "current.json");
    const pointer = JSON.parse(await readFile(pointerPath, "utf8"));
    pointer.delta_table_version = 2;
    await writeFile(pointerPath, JSON.stringify(pointer));
    const result = await loadLiveWeatherSnapshot({ root, now });
    expect(result).toMatchObject({ state: "UNAVAILABLE", reason: "INTEGRITY_FAILURE" });
  });

  test("reads R2 through fixed server-side keys and recomputes freshness at request time", async () => {
    vi.stubEnv(
      "DASHBOARD_LIVE_WEATHER_R2_ENDPOINT",
      "https://0123456789abcdef0123456789abcdef.r2.cloudflarestorage.com",
    );
    vi.stubEnv("DASHBOARD_LIVE_WEATHER_R2_BUCKET", "private-weather-live");
    vi.stubEnv("DASHBOARD_LIVE_WEATHER_R2_ACCESS_KEY_ID", "test-access-key");
    vi.stubEnv("DASHBOARD_LIVE_WEATHER_R2_SECRET_ACCESS_KEY", "test-secret");
    const { root } = await createPublishedFixture();
    const pointer = JSON.parse(await readFile(path.join(root, "current.json"), "utf8"));
    const snapshotRoot = path.join(root, "snapshots", pointer.snapshot_id);
    const objects = new Map<string, Buffer>([
      [
        `weather/live/${LIVE_WEATHER_RUN_ID}/current.json`,
        await readFile(path.join(root, "current.json")),
      ],
      [
        `weather/live/${LIVE_WEATHER_RUN_ID}/snapshots/${pointer.snapshot_id}/manifest.json`,
        await readFile(path.join(snapshotRoot, "manifest.json")),
      ],
      [
        `weather/live/${LIVE_WEATHER_RUN_ID}/snapshots/${pointer.snapshot_id}/snapshot.json`,
        await readFile(path.join(snapshotRoot, "snapshot.json")),
      ],
    ]);
    const requested: string[] = [];
    const result = await loadLiveWeatherSnapshot({
      source: "r2",
      now,
      remoteReader: async (key) => {
        requested.push(key);
        const body = objects.get(key);
        if (!body)
          throw Object.assign(new Error("missing object"), { $metadata: { httpStatusCode: 404 } });
        return body;
      },
    });

    expect(result.state).toBe("FRESH");
    expect(result.source_mode).toBe("R2");
    expect(requested).toEqual([
      `weather/live/${LIVE_WEATHER_RUN_ID}/current.json`,
      `weather/live/${LIVE_WEATHER_RUN_ID}/snapshots/${pointer.snapshot_id}/manifest.json`,
      `weather/live/${LIVE_WEATHER_RUN_ID}/snapshots/${pointer.snapshot_id}/snapshot.json`,
    ]);
    const stale = await loadLiveWeatherSnapshot({
      source: "r2",
      now: new Date("2026-11-28T17:30:01.000Z"),
      remoteReader: async (key) => {
        const body = objects.get(key);
        if (!body) throw new Error("missing fixture object");
        return body;
      },
    });
    expect(stale.state).toBe("STALE");
  });

  test("coalesces overlapping verification and briefly reuses the same verified R2 pointer", async () => {
    vi.stubEnv(
      "DASHBOARD_LIVE_WEATHER_R2_ENDPOINT",
      "https://0123456789abcdef0123456789abcdef.r2.cloudflarestorage.com",
    );
    vi.stubEnv("DASHBOARD_LIVE_WEATHER_R2_BUCKET", "private-weather-live");
    vi.stubEnv("DASHBOARD_LIVE_WEATHER_R2_ACCESS_KEY_ID", "test-access-key");
    vi.stubEnv("DASHBOARD_LIVE_WEATHER_R2_SECRET_ACCESS_KEY", "test-secret");
    const { root } = await createPublishedFixture();
    const pointerBytes = await readFile(path.join(root, "current.json"));
    const pointer = JSON.parse(pointerBytes.toString("utf8"));
    const snapshotRoot = path.join(root, "snapshots", pointer.snapshot_id);
    const pointerKey = `weather/live/${LIVE_WEATHER_RUN_ID}/current.json`;
    const manifestKey = `weather/live/${LIVE_WEATHER_RUN_ID}/snapshots/${pointer.snapshot_id}/manifest.json`;
    const snapshotKey = `weather/live/${LIVE_WEATHER_RUN_ID}/snapshots/${pointer.snapshot_id}/snapshot.json`;
    const objects = new Map<string, Buffer>([
      [pointerKey, pointerBytes],
      [manifestKey, await readFile(path.join(snapshotRoot, "manifest.json"))],
      [snapshotKey, await readFile(path.join(snapshotRoot, "snapshot.json"))],
    ]);
    const requested: string[] = [];
    const remoteReader = async (key: string) => {
      requested.push(key);
      if (key === snapshotKey) await new Promise((resolve) => setTimeout(resolve, 20));
      const body = objects.get(key);
      if (!body) throw new Error("missing fixture object");
      return body;
    };

    const concurrent = await Promise.all(
      Array.from({ length: 4 }, () => loadLiveWeatherSnapshot({ source: "r2", now, remoteReader })),
    );
    expect(concurrent.map((result) => result.state)).toEqual(["FRESH", "FRESH", "FRESH", "FRESH"]);
    expect(requested.filter((key) => key === pointerKey)).toHaveLength(4);
    expect(requested.filter((key) => key === manifestKey)).toHaveLength(1);
    expect(requested.filter((key) => key === snapshotKey)).toHaveLength(1);

    const stale = await loadLiveWeatherSnapshot({
      source: "r2",
      now: new Date("2026-11-28T17:30:01.000Z"),
      remoteReader,
    });
    expect(stale.state).toBe("STALE");
    expect(requested.filter((key) => key === pointerKey)).toHaveLength(5);
    expect(requested.filter((key) => key === manifestKey)).toHaveLength(1);
    expect(requested.filter((key) => key === snapshotKey)).toHaveLength(1);
  });

  test("expires the verified R2 snapshot cache and fully revalidates it", async () => {
    vi.stubEnv(
      "DASHBOARD_LIVE_WEATHER_R2_ENDPOINT",
      "https://0123456789abcdef0123456789abcdef.r2.cloudflarestorage.com",
    );
    vi.stubEnv("DASHBOARD_LIVE_WEATHER_R2_BUCKET", "private-weather-live");
    vi.stubEnv("DASHBOARD_LIVE_WEATHER_R2_ACCESS_KEY_ID", "test-access-key");
    vi.stubEnv("DASHBOARD_LIVE_WEATHER_R2_SECRET_ACCESS_KEY", "test-secret");
    const { root } = await createPublishedFixture();
    const pointerBytes = await readFile(path.join(root, "current.json"));
    const pointer = JSON.parse(pointerBytes.toString("utf8"));
    const snapshotRoot = path.join(root, "snapshots", pointer.snapshot_id);
    const pointerKey = `weather/live/${LIVE_WEATHER_RUN_ID}/current.json`;
    const manifestKey = `weather/live/${LIVE_WEATHER_RUN_ID}/snapshots/${pointer.snapshot_id}/manifest.json`;
    const snapshotKey = `weather/live/${LIVE_WEATHER_RUN_ID}/snapshots/${pointer.snapshot_id}/snapshot.json`;
    const objects = new Map<string, Buffer>([
      [pointerKey, pointerBytes],
      [manifestKey, await readFile(path.join(snapshotRoot, "manifest.json"))],
      [snapshotKey, await readFile(path.join(snapshotRoot, "snapshot.json"))],
    ]);
    const requested: string[] = [];
    const remoteReader = async (key: string) => {
      requested.push(key);
      const body = objects.get(key);
      if (!body) throw new Error("missing fixture object");
      return body;
    };
    vi.spyOn(performance, "now")
      .mockReturnValueOnce(100)
      .mockReturnValueOnce(101)
      .mockReturnValueOnce(102)
      .mockReturnValueOnce(20_000);

    const first = await loadLiveWeatherSnapshot({ source: "r2", now, remoteReader });
    const cached = await loadLiveWeatherSnapshot({ source: "r2", now, remoteReader });
    const expired = await loadLiveWeatherSnapshot({ source: "r2", now, remoteReader });

    expect([first.state, cached.state, expired.state]).toEqual(["FRESH", "FRESH", "FRESH"]);
    expect(requested.filter((key) => key === pointerKey)).toHaveLength(3);
    expect(requested.filter((key) => key === manifestKey)).toHaveLength(2);
    expect(requested.filter((key) => key === snapshotKey)).toHaveLength(2);
  });

  test("does not share in-flight R2 verification across different pointer identities", async () => {
    vi.stubEnv(
      "DASHBOARD_LIVE_WEATHER_R2_ENDPOINT",
      "https://0123456789abcdef0123456789abcdef.r2.cloudflarestorage.com",
    );
    vi.stubEnv("DASHBOARD_LIVE_WEATHER_R2_BUCKET", "private-weather-live");
    vi.stubEnv("DASHBOARD_LIVE_WEATHER_R2_ACCESS_KEY_ID", "test-access-key");
    vi.stubEnv("DASHBOARD_LIVE_WEATHER_R2_SECRET_ACCESS_KEY", "test-secret");
    const firstFixture = await createPublishedFixture();
    const secondSnapshot = fixtureSnapshot();
    secondSnapshot.delta_table_version = 4;
    secondSnapshot.snapshot_id = `delta-v4-${"d".repeat(20)}`;
    const secondFixture = await createPublishedFixture(secondSnapshot);
    const fixtures = [firstFixture, secondFixture].map(async ({ root }) => {
      const pointerBytes = await readFile(path.join(root, "current.json"));
      const pointer = JSON.parse(pointerBytes.toString("utf8"));
      const snapshotRoot = path.join(root, "snapshots", pointer.snapshot_id);
      return {
        pointerBytes,
        objects: new Map<string, Buffer>([
          [
            `weather/live/${LIVE_WEATHER_RUN_ID}/snapshots/${pointer.snapshot_id}/manifest.json`,
            await readFile(path.join(snapshotRoot, "manifest.json")),
          ],
          [
            `weather/live/${LIVE_WEATHER_RUN_ID}/snapshots/${pointer.snapshot_id}/snapshot.json`,
            await readFile(path.join(snapshotRoot, "snapshot.json")),
          ],
        ]),
      };
    });
    const [first, second] = await Promise.all(fixtures);
    const pointerKey = `weather/live/${LIVE_WEATHER_RUN_ID}/current.json`;
    const requested: string[] = [];
    let pointerReads = 0;
    const remoteReader = async (key: string) => {
      requested.push(key);
      if (key === pointerKey) return pointerReads++ < 2 ? first.pointerBytes : second.pointerBytes;
      if (key.endsWith("/snapshot.json")) await new Promise((resolve) => setTimeout(resolve, 20));
      const body = first.objects.get(key) ?? second.objects.get(key);
      if (!body) throw new Error("missing fixture object");
      return body;
    };
    const results = await Promise.all(
      Array.from({ length: 4 }, () => loadLiveWeatherSnapshot({ source: "r2", now, remoteReader })),
    );

    expect(pointerReads).toBe(4);
    expect(requested.filter((key) => key.endsWith("/manifest.json"))).toHaveLength(2);
    expect(requested.filter((key) => key.endsWith("/snapshot.json"))).toHaveLength(2);
    expect(
      results.map((result) =>
        result.state === "FRESH" ? result.snapshot.delta_table_version : null,
      ),
    ).toEqual([3, 3, 4, 4]);
  });

  test("fails closed when the in-flight R2 verification limit is reached", async () => {
    vi.stubEnv(
      "DASHBOARD_LIVE_WEATHER_R2_ENDPOINT",
      "https://0123456789abcdef0123456789abcdef.r2.cloudflarestorage.com",
    );
    vi.stubEnv("DASHBOARD_LIVE_WEATHER_R2_BUCKET", "private-weather-live");
    vi.stubEnv("DASHBOARD_LIVE_WEATHER_R2_ACCESS_KEY_ID", "test-access-key");
    vi.stubEnv("DASHBOARD_LIVE_WEATHER_R2_SECRET_ACCESS_KEY", "test-secret");

    const fixtures = await Promise.all(
      Array.from({ length: 9 }, (_, index) => {
        const snapshot = fixtureSnapshot();
        snapshot.delta_table_version = index + 10;
        snapshot.snapshot_id = `delta-v${index + 10}-${String(index + 1).repeat(20)}`;
        return createPublishedFixture(snapshot);
      }),
    );
    const pointerStates = await Promise.all(
      fixtures.map(async ({ root }) => {
        const pointerBytes = await readFile(path.join(root, "current.json"));
        const pointer = JSON.parse(pointerBytes.toString("utf8"));
        const snapshotRoot = path.join(root, "snapshots", pointer.snapshot_id);
        const prefix = `weather/live/${LIVE_WEATHER_RUN_ID}/snapshots/${pointer.snapshot_id}`;
        return {
          pointerBytes,
          objects: new Map<string, Buffer>([
            [`${prefix}/manifest.json`, await readFile(path.join(snapshotRoot, "manifest.json"))],
            [`${prefix}/snapshot.json`, await readFile(path.join(snapshotRoot, "snapshot.json"))],
          ]),
        };
      }),
    );
    const pointerKey = `weather/live/${LIVE_WEATHER_RUN_ID}/current.json`;
    let pointerReads = 0;
    let snapshotReads = 0;
    let activeSnapshotReads = 0;
    let maxActiveSnapshotReads = 0;
    const remoteReader = async (key: string) => {
      if (key === pointerKey) return pointerStates[pointerReads++].pointerBytes;
      const body = pointerStates
        .map((state) => state.objects.get(key))
        .find((candidate) => candidate !== undefined);
      if (!body) throw new Error("missing fixture object");
      if (key.endsWith("/snapshot.json")) {
        snapshotReads += 1;
        activeSnapshotReads += 1;
        maxActiveSnapshotReads = Math.max(maxActiveSnapshotReads, activeSnapshotReads);
        await new Promise((resolve) => setTimeout(resolve, 25));
        activeSnapshotReads -= 1;
      }
      return body;
    };

    const results = await Promise.all(
      pointerStates.map(() => loadLiveWeatherSnapshot({ source: "r2", now, remoteReader })),
    );

    expect(pointerReads).toBe(9);
    expect(results.filter((result) => result.state === "FRESH")).toHaveLength(8);
    expect(
      results.filter(
        (result) => result.state === "UNAVAILABLE" && result.reason === "R2_UNAVAILABLE",
      ),
    ).toHaveLength(1);
    expect(snapshotReads).toBe(8);
    expect(maxActiveSnapshotReads).toBeLessThanOrEqual(8);
  });

  test("invalidates a completed R2 cache entry when the current pointer changes", async () => {
    vi.stubEnv(
      "DASHBOARD_LIVE_WEATHER_R2_ENDPOINT",
      "https://0123456789abcdef0123456789abcdef.r2.cloudflarestorage.com",
    );
    vi.stubEnv("DASHBOARD_LIVE_WEATHER_R2_BUCKET", "private-weather-live");
    vi.stubEnv("DASHBOARD_LIVE_WEATHER_R2_ACCESS_KEY_ID", "test-access-key");
    vi.stubEnv("DASHBOARD_LIVE_WEATHER_R2_SECRET_ACCESS_KEY", "test-secret");
    const firstFixture = await createPublishedFixture();
    const secondSnapshot = fixtureSnapshot();
    secondSnapshot.delta_table_version = 4;
    secondSnapshot.snapshot_id = `delta-v4-${"e".repeat(20)}`;
    const secondFixture = await createPublishedFixture(secondSnapshot);
    const loadFixture = async (root: string) => {
      const pointerBytes = await readFile(path.join(root, "current.json"));
      const pointer = JSON.parse(pointerBytes.toString("utf8"));
      const snapshotRoot = path.join(root, "snapshots", pointer.snapshot_id);
      return {
        pointerBytes,
        objects: new Map<string, Buffer>([
          [
            `weather/live/${LIVE_WEATHER_RUN_ID}/snapshots/${pointer.snapshot_id}/manifest.json`,
            await readFile(path.join(snapshotRoot, "manifest.json")),
          ],
          [
            `weather/live/${LIVE_WEATHER_RUN_ID}/snapshots/${pointer.snapshot_id}/snapshot.json`,
            await readFile(path.join(snapshotRoot, "snapshot.json")),
          ],
        ]),
      };
    };
    const [first, second] = await Promise.all([
      loadFixture(firstFixture.root),
      loadFixture(secondFixture.root),
    ]);
    const pointerKey = `weather/live/${LIVE_WEATHER_RUN_ID}/current.json`;
    const requested: string[] = [];
    let current = first;
    const remoteReader = async (key: string) => {
      requested.push(key);
      if (key === pointerKey) return current.pointerBytes;
      const body = current.objects.get(key);
      if (!body) throw new Error("missing fixture object");
      return body;
    };

    const initial = await loadLiveWeatherSnapshot({ source: "r2", now, remoteReader });
    current = second;
    const updated = await loadLiveWeatherSnapshot({ source: "r2", now, remoteReader });

    expect(initial.state).toBe("FRESH");
    expect(updated.state).toBe("FRESH");
    if (updated.state === "FRESH") expect(updated.snapshot.delta_table_version).toBe(4);
    expect(requested.filter((key) => key === pointerKey)).toHaveLength(2);
    expect(requested.filter((key) => key.endsWith("/manifest.json"))).toHaveLength(2);
    expect(requested.filter((key) => key.endsWith("/snapshot.json"))).toHaveLength(2);
  });

  test("clears failed in-flight R2 verification so later requests can retry", async () => {
    vi.stubEnv(
      "DASHBOARD_LIVE_WEATHER_R2_ENDPOINT",
      "https://0123456789abcdef0123456789abcdef.r2.cloudflarestorage.com",
    );
    vi.stubEnv("DASHBOARD_LIVE_WEATHER_R2_BUCKET", "private-weather-live");
    vi.stubEnv("DASHBOARD_LIVE_WEATHER_R2_ACCESS_KEY_ID", "test-access-key");
    vi.stubEnv("DASHBOARD_LIVE_WEATHER_R2_SECRET_ACCESS_KEY", "test-secret");
    const { root } = await createPublishedFixture();
    const pointerBytes = await readFile(path.join(root, "current.json"));
    const pointer = JSON.parse(pointerBytes.toString("utf8"));
    const snapshotRoot = path.join(root, "snapshots", pointer.snapshot_id);
    const pointerKey = `weather/live/${LIVE_WEATHER_RUN_ID}/current.json`;
    const snapshotKey = `weather/live/${LIVE_WEATHER_RUN_ID}/snapshots/${pointer.snapshot_id}/snapshot.json`;
    const objects = new Map<string, Buffer>([
      [pointerKey, pointerBytes],
      [
        `weather/live/${LIVE_WEATHER_RUN_ID}/snapshots/${pointer.snapshot_id}/manifest.json`,
        await readFile(path.join(snapshotRoot, "manifest.json")),
      ],
      [snapshotKey, await readFile(path.join(snapshotRoot, "snapshot.json"))],
    ]);
    let failSnapshotReads = true;
    let snapshotReadCount = 0;
    const remoteReader = async (key: string) => {
      if (key === snapshotKey) {
        snapshotReadCount += 1;
        await new Promise((resolve) => setTimeout(resolve, 20));
        if (failSnapshotReads) throw new Error("temporary fixture read failure");
      }
      const body = objects.get(key);
      if (!body) throw new Error("missing fixture object");
      return body;
    };
    const failed = await Promise.all(
      Array.from({ length: 4 }, () => loadLiveWeatherSnapshot({ source: "r2", now, remoteReader })),
    );
    expect(failed.map((result) => (result.state === "UNAVAILABLE" ? result.reason : null))).toEqual(
      Array.from({ length: 4 }, () => "R2_UNAVAILABLE"),
    );
    expect(snapshotReadCount).toBe(1);

    failSnapshotReads = false;
    const retried = await loadLiveWeatherSnapshot({ source: "r2", now, remoteReader });
    expect(retried.state).toBe("FRESH");
    expect(snapshotReadCount).toBe(2);
  });

  test("maps missing R2 credentials and remote authorization without exposing details", async () => {
    vi.stubEnv("DASHBOARD_LIVE_WEATHER_R2_ENDPOINT", "");
    vi.stubEnv("DASHBOARD_LIVE_WEATHER_R2_BUCKET", "");
    vi.stubEnv("DASHBOARD_LIVE_WEATHER_R2_ACCESS_KEY_ID", "");
    vi.stubEnv("DASHBOARD_LIVE_WEATHER_R2_SECRET_ACCESS_KEY", "");
    const missing = await loadLiveWeatherSnapshot({ source: "r2", now });
    expect(missing).toMatchObject({
      state: "UNAVAILABLE",
      source_mode: "R2",
      reason: "R2_CREDENTIALS_NOT_CONFIGURED",
    });

    vi.stubEnv(
      "DASHBOARD_LIVE_WEATHER_R2_ENDPOINT",
      "https://0123456789abcdef0123456789abcdef.r2.cloudflarestorage.com",
    );
    vi.stubEnv("DASHBOARD_LIVE_WEATHER_R2_BUCKET", "private-weather-live");
    vi.stubEnv("DASHBOARD_LIVE_WEATHER_R2_ACCESS_KEY_ID", "test-access-key");
    vi.stubEnv("DASHBOARD_LIVE_WEATHER_R2_SECRET_ACCESS_KEY", "sensitive-canary");
    const denied = await loadLiveWeatherSnapshot({
      source: "r2",
      now,
      remoteReader: async () => {
        throw Object.assign(new Error("sensitive-canary access denied"), {
          $metadata: { httpStatusCode: 403 },
        });
      },
    });
    expect(denied).toMatchObject({ state: "UNAVAILABLE", reason: "R2_UNAUTHORIZED" });
    expect(JSON.stringify(denied)).not.toContain("sensitive-canary");
  });

  test("rejects tampered R2 artifacts and keeps missing pointer distinct", async () => {
    vi.stubEnv(
      "DASHBOARD_LIVE_WEATHER_R2_ENDPOINT",
      "https://0123456789abcdef0123456789abcdef.r2.cloudflarestorage.com",
    );
    vi.stubEnv("DASHBOARD_LIVE_WEATHER_R2_BUCKET", "private-weather-live");
    vi.stubEnv("DASHBOARD_LIVE_WEATHER_R2_ACCESS_KEY_ID", "test-access-key");
    vi.stubEnv("DASHBOARD_LIVE_WEATHER_R2_SECRET_ACCESS_KEY", "test-secret");
    const { root } = await createPublishedFixture();
    const pointerBytes = await readFile(path.join(root, "current.json"));
    const pointer = JSON.parse(pointerBytes.toString("utf8"));
    const snapshotRoot = path.join(root, "snapshots", pointer.snapshot_id);
    const manifestBytes = await readFile(path.join(snapshotRoot, "manifest.json"));
    const snapshotBytes = await readFile(path.join(snapshotRoot, "snapshot.json"));
    const keys = new Map([
      [`weather/live/${LIVE_WEATHER_RUN_ID}/current.json`, pointerBytes],
      [
        `weather/live/${LIVE_WEATHER_RUN_ID}/snapshots/${pointer.snapshot_id}/manifest.json`,
        manifestBytes,
      ],
      [
        `weather/live/${LIVE_WEATHER_RUN_ID}/snapshots/${pointer.snapshot_id}/snapshot.json`,
        Buffer.concat([snapshotBytes, Buffer.from(" ")]),
      ],
    ]);
    const tampered = await loadLiveWeatherSnapshot({
      source: "r2",
      now,
      remoteReader: async (key) => {
        const body = keys.get(key);
        if (!body) throw new Error("missing fixture object");
        return body;
      },
    });
    expect(tampered).toMatchObject({
      state: "UNAVAILABLE",
      source_mode: "R2",
      reason: "INTEGRITY_FAILURE",
    });
    const absent = await loadLiveWeatherSnapshot({
      source: "r2",
      now,
      remoteReader: async () => {
        throw Object.assign(new Error("not found"), {
          name: "NoSuchKey",
          $metadata: { httpStatusCode: 404 },
        });
      },
    });
    expect(absent).toMatchObject({ state: "UNAVAILABLE", reason: "SNAPSHOT_NOT_PUBLISHED" });
  });
});
