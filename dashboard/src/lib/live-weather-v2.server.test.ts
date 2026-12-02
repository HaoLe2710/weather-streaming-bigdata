import { createHash } from "node:crypto";
import { describe, expect, test, vi } from "vitest";

vi.mock("server-only", () => ({}));
vi.mock("@/lib/live-weather.server", () => ({
  loadLiveWeatherSnapshot: vi.fn(),
  readLiveWeatherR2Object: vi.fn(),
}));

import {
  LIVE_WEATHER_FEATURE_SET_ID,
  LIVE_WEATHER_FEATURE_SHA256,
  LIVE_WEATHER_MODEL_ID,
  LIVE_WEATHER_MODEL_SHA256,
  LIVE_WEATHER_PROVIDER_ENDPOINT,
  LIVE_WEATHER_RUN_ID,
  LIVE_WEATHER_TOPIC,
  LiveWeatherSnapshotSchema,
} from "@/lib/live-weather-schema";
import { loadLiveWeatherV2Summary, loadLiveWeatherV2Timeline } from "@/lib/live-weather-v2.server";

const now = new Date("2026-11-28T17:02:00.000Z");
const prefix = `weather/live/${LIVE_WEATHER_RUN_ID}/v2`;
const locations = Array.from(
  { length: 63 },
  (_, index) => `VN_${String(index + 1).padStart(2, "0")}`,
);
type ArtifactRef = { object_key: string; sha256: string; bytes: number };

function requirePresent<T>(value: T | null | undefined, label: string): T {
  if (value === null || value === undefined) throw new Error(`Missing fixture value: ${label}`);
  return value;
}

function sha(bytes: Buffer): string {
  return createHash("sha256").update(bytes).digest("hex");
}

function canonical(value: unknown): string {
  if (Array.isArray(value)) return `[${value.map(canonical).join(",")}]`;
  if (value && typeof value === "object") {
    const record = value as Record<string, unknown>;
    return `{${Object.keys(record)
      .sort()
      .map((key) => `${JSON.stringify(key)}:${canonical(record[key])}`)
      .join(",")}}`;
  }
  return JSON.stringify(value);
}

function artifact(value: unknown): { ref: ArtifactRef; bytes: Buffer } {
  const bytes = Buffer.from(canonical(value), "utf8");
  const digest = sha(bytes);
  return {
    ref: {
      object_key: `${prefix}/objects/sha256/${digest}.json`,
      sha256: digest,
      bytes: bytes.byteLength,
    },
    bytes,
  };
}

function forecast(locationId: string, targetAt: Date) {
  const feature = new Date(targetAt.getTime() - 7_200_000);
  const iso = (value: Date) => value.toISOString().replace(".000Z", ".000000Z");
  const target = iso(targetAt);
  const featureTime = iso(feature);
  return {
    forecast_id: sha(Buffer.from(`${locationId}:${target}`)),
    run_id: LIVE_WEATHER_RUN_ID,
    location_id: locationId,
    feature_time_utc: featureTime,
    target_time_utc: target,
    inference_time_utc: iso(new Date(feature.getTime() + 240_000)),
    forecast_persisted_at_utc: iso(new Date(feature.getTime() + 241_000)),
    source_timestamp_utc: featureTime,
    source_retrieved_at_utc: iso(new Date(feature.getTime() + 60_000)),
    prediction_temperature_c: 27.4,
    forecast_horizon_hours: 2,
    forecast_horizon_seconds: 7_200,
    forecast_lead_seconds: 6_960,
    model_id: LIVE_WEATHER_MODEL_ID,
    model_sha256: LIVE_WEATHER_MODEL_SHA256,
    feature_set_id: LIVE_WEATHER_FEATURE_SET_ID,
    feature_list_sha256: LIVE_WEATHER_FEATURE_SHA256,
    feature_count: 73,
    provider: "Open-Meteo",
    provider_endpoint: LIVE_WEATHER_PROVIDER_ENDPOINT,
    provider_model: "ecmwf_ifs",
    source: "OPEN_METEO_LIVE_HOURLY",
    source_event_id: `event-${locationId}-${target}`,
    persistence_receipt_kind: "NEW_DELTA_WRITE",
    persistence_record_sha256: "b".repeat(64),
    minimum_useful_lead_seconds: 3_600,
    minimum_useful_lead_met: true,
  };
}

function makeArtifacts(historyCycles = 3) {
  const historyByLocation = new Map<string, ReturnType<typeof forecast>[]>();
  const allForecasts: ReturnType<typeof forecast>[] = [];
  const latestTarget = Date.UTC(2026, 10, 28, 18);
  for (const location of locations) {
    const targets =
      historyCycles === 3
        ? location === locations[0]
          ? [26, 27, 28].map((day) => new Date(Date.UTC(2026, 10, day, 18)))
          : [new Date(latestTarget)]
        : Array.from(
            { length: historyCycles },
            (_, index) => new Date(latestTarget - (historyCycles - index - 1) * 3_600_000),
          );
    const rows = targets.map((target) => forecast(location, target));
    historyByLocation.set(location, rows);
    allForecasts.push(...rows);
  }
  const latest = locations.map((location) =>
    requirePresent(
      requirePresent(historyByLocation.get(location), `history for ${location}`).at(-1),
      `latest forecast for ${location}`,
    ),
  );
  const pages: { key: string; descriptor: Record<string, unknown> }[] = [];
  const objects = new Map<string, Buffer>();
  for (const [location, records] of historyByLocation) {
    const rowsByDate = new Map<string, ReturnType<typeof forecast>[]>();
    for (const row of records) {
      const date = row.target_time_utc.slice(0, 10);
      rowsByDate.set(date, [...(rowsByDate.get(date) ?? []), row]);
    }
    for (const [date, pageRows] of rowsByDate) {
      const page = {
        schema_version: "weather-live-timeline-page/v2",
        run_id: LIVE_WEATHER_RUN_ID,
        location_id: location,
        target_date_utc: date,
        record_count: pageRows.length,
        ordering: "target_time_utc_asc_then_forecast_id_asc",
        forecasts: pageRows,
      };
      const saved = artifact(page);
      objects.set(saved.ref.object_key, saved.bytes);
      const key = `${location}|${date}`;
      pages.push({
        key,
        descriptor: {
          key,
          location_id: location,
          target_date_utc: date,
          ...saved.ref,
          record_count: pageRows.length,
          first_target_time_utc: requirePresent(pageRows[0], "first page forecast").target_time_utc,
          last_target_time_utc: requirePresent(pageRows.at(-1), "last page forecast")
            .target_time_utc,
        },
      });
    }
  }
  pages.sort((a, b) => a.key.localeCompare(b.key));
  let level: { min_key: string; max_key: string; ref: ArtifactRef }[] = [];
  for (let offset = 0; offset < pages.length; offset += 16) {
    const entries = pages.slice(offset, offset + 16).map((page) => page.descriptor);
    const saved = artifact({
      schema_version: "weather-live-timeline-index-node/v2",
      node_type: "LEAF",
      entries,
    });
    objects.set(saved.ref.object_key, saved.bytes);
    level.push({
      min_key: String(requirePresent(entries[0], "first leaf entry").key),
      max_key: String(requirePresent(entries.at(-1), "last leaf entry").key),
      ref: saved.ref,
    });
  }
  let height = 1;
  while (level.length > 1) {
    const parentLevel: { min_key: string; max_key: string; ref: ArtifactRef }[] = [];
    for (let offset = 0; offset < level.length; offset += 16) {
      const children = level.slice(offset, offset + 16);
      const entries = children.map(({ min_key, max_key, ref }) => ({ min_key, max_key, ...ref }));
      const saved = artifact({
        schema_version: "weather-live-timeline-index-node/v2",
        node_type: "BRANCH",
        entries,
      });
      objects.set(saved.ref.object_key, saved.bytes);
      parentLevel.push({
        min_key: requirePresent(children[0], "first child").min_key,
        max_key: requirePresent(children.at(-1), "last child").max_key,
        ref: saved.ref,
      });
    }
    level = parentLevel;
    height += 1;
  }
  const rootFirst = requirePresent(level[0], "root first entry");
  const rootLast = requirePresent(level.at(-1), "root last entry");
  const root = { min_key: rootFirst.min_key, max_key: rootLast.max_key, ...rootFirst.ref };

  const latestRepresentative = requirePresent(latest[0], "latest representative forecast");
  const sourceTimestamp = latestRepresentative.source_timestamp_utc;
  const sourceRetrieved = latestRepresentative.source_retrieved_at_utc;
  const summary = {
    schema_version: "weather-live-forecast-summary/v2",
    run_id: LIVE_WEATHER_RUN_ID,
    source_delta_table_version: 58,
    delta_commit_at_utc: "2026-11-28T16:59:00.000000Z",
    exported_at_utc: "2026-11-28T17:00:00.000000Z",
    total_historical_forecast_count: allForecasts.length,
    location_ids: locations,
    latest_cycle: {
      feature_time_utc: latestRepresentative.feature_time_utc,
      target_time_utc: latestRepresentative.target_time_utc,
      state: "COMPLETE",
      expected_location_count: 63,
      observed_location_count: latest.length,
      forecasts: latest,
    },
    source: {
      topic: LIVE_WEATHER_TOPIC,
      provider: "Open-Meteo",
      provider_model: "ecmwf_ifs",
      provider_endpoint: LIVE_WEATHER_PROVIDER_ENDPOINT,
      reference_semantics: "modeled provider forecast; not station observations",
      execution_origin: "LIVE_PROSPECTIVE",
    },
    model_contract: {
      model_id: LIVE_WEATHER_MODEL_ID,
      model_sha256: LIVE_WEATHER_MODEL_SHA256,
      feature_set_id: LIVE_WEATHER_FEATURE_SET_ID,
      feature_list_sha256: LIVE_WEATHER_FEATURE_SHA256,
      feature_count: 73,
      forecast_horizon_hours: 2,
    },
    freshness: {
      max_age_seconds: 5_400,
      latest_source_timestamp_utc: sourceTimestamp,
      latest_source_retrieved_at_utc: sourceRetrieved,
      source_age_seconds_at_export: 3_600,
      source_retrieval_age_seconds_at_export: 3_540,
      state_at_export: "FRESH",
    },
  };
  const summarySaved = artifact(summary);
  objects.set(summarySaved.ref.object_key, summarySaved.bytes);
  const locationCounts = Object.fromEntries(
    locations.map((location) => [
      location,
      requirePresent(historyByLocation.get(location), `history count for ${location}`).length,
    ]),
  );
  const locationRanges = Object.fromEntries(
    locations.map((location) => {
      const dates = requirePresent(
        historyByLocation.get(location),
        `history dates for ${location}`,
      ).map((row) => row.target_time_utc.slice(0, 10));
      return [location, { first: dates[0], last: dates.at(-1) }];
    }),
  );
  const parent = null;
  const identity = {
    run_id: LIVE_WEATHER_RUN_ID,
    delta_table_version: 58,
    delta_commit_at_utc: summary.delta_commit_at_utc,
    summary_sha256: summarySaved.ref.sha256,
    index_root_sha256: root.sha256,
    total_historical_forecast_count: allForecasts.length,
  };
  const snapshotId = `delta-v58-${sha(Buffer.from(canonical(identity))).slice(0, 20)}`;
  const manifest = {
    schema_version: "weather-live-forecast-manifest/v2",
    contract_version: "weather-live-forecast-v2",
    run_id: LIVE_WEATHER_RUN_ID,
    snapshot_id: snapshotId,
    parent_snapshot_id: parent,
    delta_table_version: 58,
    delta_commit_at_utc: summary.delta_commit_at_utc,
    snapshot_exported_at_utc: summary.exported_at_utc,
    total_historical_forecast_count: allForecasts.length,
    latest_cycle: {
      feature_time_utc: summary.latest_cycle.feature_time_utc,
      target_time_utc: summary.latest_cycle.target_time_utc,
      state: "COMPLETE",
      expected_location_count: 63,
      observed_location_count: 63,
    },
    location_ids: locations,
    location_history_counts: locationCounts,
    location_target_date_ranges: locationRanges,
    freshness: summary.freshness,
    source: summary.source,
    model_contract: summary.model_contract,
    summary: { ...summarySaved.ref, record_count: 63 },
    timeline_index: {
      root,
      height,
      page_count: pages.length,
      max_records_per_page: 64,
      max_bytes_per_page: 256_000,
      index_fanout: 16,
    },
  };
  const manifestSaved = artifact(manifest);
  objects.set(manifestSaved.ref.object_key, manifestSaved.bytes);
  const pointer = {
    schema_version: "weather-live-forecast-pointer/v2",
    run_id: LIVE_WEATHER_RUN_ID,
    snapshot_id: snapshotId,
    delta_table_version: 58,
    manifest_key: manifestSaved.ref.object_key,
    manifest_sha256: manifestSaved.ref.sha256,
    manifest_bytes: manifestSaved.ref.bytes,
    published_at_utc: "2026-11-28T17:01:00.000Z",
    parent_snapshot_id: parent,
  };
  const pointerBytes = Buffer.from(canonical(pointer), "utf8");
  objects.set(`${prefix}/current.json`, pointerBytes);
  return {
    objects,
    pointer,
    summary,
    manifest,
    snapshotId,
    allForecasts,
    historyCount: allForecasts.length,
  };
}

function v1SnapshotFixture(fixture: ReturnType<typeof makeArtifacts>) {
  return {
    schema_version: "weather-live-forecast-snapshot/v1",
    snapshot_id: `delta-v58-${"c".repeat(20)}`,
    run_id: LIVE_WEATHER_RUN_ID,
    snapshot_exported_at_utc: "2026-11-28T17:00:00.000000Z",
    delta_table_version: 58,
    delta_commit_at_utc: "2026-11-28T16:59:00.000000Z",
    record_count: fixture.historyCount,
    latest_source_timestamp_utc: fixture.summary.freshness.latest_source_timestamp_utc,
    latest_source_retrieved_at_utc: fixture.summary.freshness.latest_source_retrieved_at_utc,
    freshness: {
      max_age_seconds: 5_400,
      source_age_seconds_at_export: 3_600,
      source_retrieval_age_seconds_at_export: 3_540,
      state_at_export: "FRESH",
    },
    source: {
      snapshot_origin: "AZURE_READ_ONLY_DELTA_EXPORT",
      execution_origin: "LIVE_PROSPECTIVE",
      topic: LIVE_WEATHER_TOPIC,
      provider: "Open-Meteo",
      provider_endpoint: LIVE_WEATHER_PROVIDER_ENDPOINT,
      provider_model: "ecmwf_ifs",
      reference_semantics: "modeled provider forecast; not station observations",
    },
    model_contract: {
      model_id: LIVE_WEATHER_MODEL_ID,
      model_sha256: LIVE_WEATHER_MODEL_SHA256,
      feature_set_id: LIVE_WEATHER_FEATURE_SET_ID,
      feature_list_sha256: LIVE_WEATHER_FEATURE_SHA256,
      feature_count: 73,
      forecast_horizon_hours: 2,
    },
    forecasts: fixture.allForecasts,
  };
}

describe("independent Live Weather V2 reader", () => {
  test("reads only pointer, manifest and the bounded summary; verifies the 63-location cycle", async () => {
    const fixture = makeArtifacts();
    const readKeys: string[] = [];
    const result = await loadLiveWeatherV2Summary({
      source: "r2",
      now,
      remoteReader: async (key, maxBytes) => {
        readKeys.push(key);
        const bytes = fixture.objects.get(key);
        if (!bytes)
          throw Object.assign(new Error("missing"), {
            name: "NoSuchKey",
            $metadata: { httpStatusCode: 404 },
          });
        if (bytes.byteLength > maxBytes) throw new Error("object exceeds byte limit");
        return bytes;
      },
    });

    expect(result.state).toBe("FRESH");
    expect(result.integrity.state).toBe("PASS");
    expect(result.snapshot?.historical_forecast_count).toBe(fixture.historyCount);
    expect(result.summary?.latest_cycle.forecasts).toHaveLength(63);
    expect(readKeys).toEqual([
      `${prefix}/current.json`,
      fixture.pointer.manifest_key,
      fixture.manifest.summary.object_key,
    ]);
    expect(
      readKeys.some((key) => key.includes("/snapshots/") || key.endsWith("snapshot.json")),
    ).toBe(false);
  });

  test("serves the newest selected-location day and walks older pages by version-bound cursor", async () => {
    const fixture = makeArtifacts();
    const reader = async (key: string, maxBytes: number) => {
      const bytes = fixture.objects.get(key);
      if (!bytes)
        throw Object.assign(new Error("missing"), {
          name: "NoSuchKey",
          $metadata: { httpStatusCode: 404 },
        });
      if (bytes.byteLength > maxBytes) throw new Error("object exceeds byte limit");
      return bytes;
    };
    const firstLocation = requirePresent(locations[0], "first location");
    const newest = await loadLiveWeatherV2Timeline(firstLocation, null, {
      source: "r2",
      remoteReader: reader,
    });
    expect(newest.forecasts).toHaveLength(1);
    expect(newest.forecasts[0]?.target_time_utc.startsWith("2026-11-28")).toBe(true);
    expect(newest.historical_record_count).toBe(3);
    expect(newest.next_cursor).toBeTruthy();

    const previous = await loadLiveWeatherV2Timeline(firstLocation, newest.next_cursor, {
      source: "r2",
      remoteReader: reader,
    });
    expect(previous.forecasts[0]?.target_time_utc.startsWith("2026-11-27")).toBe(true);
    expect(previous.next_cursor).toBeTruthy();

    const oldest = await loadLiveWeatherV2Timeline(firstLocation, previous.next_cursor, {
      source: "r2",
      remoteReader: reader,
    });
    expect(oldest.forecasts[0]?.target_time_utc.startsWith("2026-11-26")).toBe(true);
    expect(oldest.next_cursor).toBeNull();
    expect(oldest.delivered_record_count).toBeLessThanOrEqual(64);
  });

  test("rejects a cursor from a different snapshot and malformed location", async () => {
    const fixture = makeArtifacts();
    const reader = async (key: string) =>
      requirePresent(fixture.objects.get(key), `fixture object ${key}`);
    const first = await loadLiveWeatherV2Timeline(
      requirePresent(locations[0], "first location"),
      null,
      {
        source: "r2",
        remoteReader: reader,
      },
    );
    const cursor = JSON.parse(
      Buffer.from(requirePresent(first.next_cursor, "first timeline cursor"), "base64url").toString(
        "utf8",
      ),
    );
    cursor.snapshot_id = `delta-v57-${"a".repeat(20)}`;
    const staleCursor = Buffer.from(canonical(cursor)).toString("base64url");
    await expect(
      loadLiveWeatherV2Timeline(requirePresent(locations[0], "first location"), staleCursor, {
        source: "r2",
        remoteReader: reader,
      }),
    ).rejects.toMatchObject({ code: "TIMELINE_SNAPSHOT_CHANGED", status: 409 });
    await expect(
      loadLiveWeatherV2Timeline("../../current.json", null, { source: "r2", remoteReader: reader }),
    ).rejects.toMatchObject({ code: "LOCATION_ID_INVALID", status: 400 });
  });

  test("reports checksum, missing-object and oversized-pointer failures without V1 fallback", async () => {
    const fixture = makeArtifacts();
    const badSummary = new Map(fixture.objects);
    const summaryBytes = requirePresent(
      badSummary.get(fixture.manifest.summary.object_key),
      "summary object bytes",
    );
    badSummary.set(
      fixture.manifest.summary.object_key,
      Buffer.from(`${summaryBytes.toString("utf8")} `),
    );
    const checksumFailure = await loadLiveWeatherV2Summary({
      source: "r2",
      now,
      remoteReader: async (key) => requirePresent(badSummary.get(key), `bad fixture object ${key}`),
    });
    expect(checksumFailure.state).toBe("UNAVAILABLE");
    expect(checksumFailure.reason).toBe("INTEGRITY_FAILURE");
    expect(checksumFailure.integrity.state).toBe("INTEGRITY_ERROR");

    const missing = await loadLiveWeatherV2Summary({
      source: "r2",
      now,
      remoteReader: async () => {
        throw Object.assign(new Error("missing"), {
          name: "NoSuchKey",
          $metadata: { httpStatusCode: 404 },
        });
      },
    });
    expect(missing.reason).toBe("SNAPSHOT_NOT_PUBLISHED");

    const oversized = await loadLiveWeatherV2Summary({
      source: "r2",
      now,
      remoteReader: async () => Buffer.alloc(4_097),
    });
    expect(oversized.reason).toBe("INTEGRITY_FAILURE");
    const { loadLiveWeatherSnapshot } = await import("@/lib/live-weather.server");
    expect(loadLiveWeatherSnapshot).not.toHaveBeenCalled();
  });

  test("keeps read, validation and response costs bounded at 4,032 and 16,128 engineering records", async () => {
    const measurements: Record<string, unknown>[] = [];
    for (const cycles of [64, 256]) {
      const fixture = makeArtifacts(cycles);
      const v1Snapshot = v1SnapshotFixture(fixture);
      const v1SerializeStart = performance.now();
      const v1Bytes = Buffer.from(JSON.stringify(v1Snapshot), "utf8");
      const v1SerializeMs = performance.now() - v1SerializeStart;
      const v1HashStart = performance.now();
      const v1Digest = sha(v1Bytes);
      const v1HashMs = performance.now() - v1HashStart;
      const v1ValidateStart = performance.now();
      const v1Validated = LiveWeatherSnapshotSchema.parse(JSON.parse(v1Bytes.toString("utf8")));
      const v1ValidateMs = performance.now() - v1ValidateStart;
      const v1Envelope = {
        state: "FRESH",
        source_mode: "LOCAL",
        received_at_utc: "2026-11-28T17:02:00.000Z",
        freshness: {
          max_age_seconds: 5_400,
          source_age_seconds: 3_600,
          source_retrieval_age_seconds: 3_540,
          snapshot_age_seconds: 120,
        },
        integrity: { snapshot_sha256: v1Digest, manifest_sha256: "d".repeat(64) },
        snapshot: v1Validated,
      };
      const v1ResponseSerializeStart = performance.now();
      const v1ResponseBytes = Buffer.byteLength(JSON.stringify(v1Envelope), "utf8");
      const v1ResponseSerializeMs = performance.now() - v1ResponseSerializeStart;

      const summaryReadKeys: string[] = [];
      let summaryReadBytes = 0;
      const v2ReadStart = performance.now();
      const v2Result = await loadLiveWeatherV2Summary({
        source: "r2",
        now,
        remoteReader: async (key, maxBytes) => {
          summaryReadKeys.push(key);
          const bytes = fixture.objects.get(key);
          if (!bytes)
            throw Object.assign(new Error("missing"), {
              name: "NoSuchKey",
              $metadata: { httpStatusCode: 404 },
            });
          if (bytes.byteLength > maxBytes) throw new Error("object exceeds byte limit");
          summaryReadBytes += bytes.byteLength;
          return bytes;
        },
      });
      const v2VerifyMs = performance.now() - v2ReadStart;
      const v2SerializeStart = performance.now();
      const v2ResponseBytes = Buffer.byteLength(JSON.stringify(v2Result), "utf8");
      const v2SerializeMs = performance.now() - v2SerializeStart;

      const timelineReadKeys: string[] = [];
      const timeline = await loadLiveWeatherV2Timeline(
        requirePresent(locations[0], "first location"),
        null,
        {
          source: "r2",
          now,
          remoteReader: async (key, maxBytes) => {
            timelineReadKeys.push(key);
            const bytes = fixture.objects.get(key);
            if (!bytes)
              throw Object.assign(new Error("missing"), {
                name: "NoSuchKey",
                $metadata: { httpStatusCode: 404 },
              });
            if (bytes.byteLength > maxBytes) throw new Error("object exceeds byte limit");
            return bytes;
          },
        },
      );

      expect(fixture.historyCount).toBe(cycles * 63);
      expect(v2Result.state).toBe("FRESH");
      expect(v2Result.summary?.latest_cycle.forecasts).toHaveLength(63);
      expect(summaryReadKeys).toHaveLength(3);
      expect(timelineReadKeys.length).toBeLessThanOrEqual(cycles === 64 ? 5 : 6);
      expect(timeline.delivered_record_count).toBeLessThanOrEqual(64);
      expect(v2ResponseBytes).toBeLessThan(512_000);
      measurements.push({
        total_historical_records: fixture.historyCount,
        v1_response_bytes: v1ResponseBytes,
        v1_serialize_ms: Number(v1SerializeMs.toFixed(3)),
        v1_sha256_ms: Number(v1HashMs.toFixed(3)),
        v1_schema_validation_ms: Number(v1ValidateMs.toFixed(3)),
        v1_response_serialize_ms: Number(v1ResponseSerializeMs.toFixed(3)),
        v2_summary_objects_read: summaryReadKeys.length,
        v2_summary_input_bytes: summaryReadBytes,
        v2_summary_response_bytes: v2ResponseBytes,
        v2_verified_reader_ms: Number(v2VerifyMs.toFixed(3)),
        v2_response_serialize_ms: Number(v2SerializeMs.toFixed(3)),
        v2_timeline_objects_read: timelineReadKeys.length,
        v2_timeline_response_bytes: Buffer.byteLength(JSON.stringify(timeline), "utf8"),
        node_heap_used_bytes_after: process.memoryUsage().heapUsed,
      });
    }

    const small = requirePresent(measurements[0], "small profile measurement");
    const large = requirePresent(measurements[1], "large profile measurement");
    expect(
      Math.abs(Number(large.v2_summary_response_bytes) - Number(small.v2_summary_response_bytes)),
    ).toBeLessThan(256);
    expect(Number(large.v1_response_bytes)).toBeGreaterThan(Number(small.v1_response_bytes));
    if (process.env.WEATHERSTREAM_PROFILE === "1") {
      console.log(
        "Engineering-only V1/V2 local profile (Node memory is process-wide; R2 latency and Worker CPU are not measured):",
      );
      console.table(measurements);
    }
  });
});
