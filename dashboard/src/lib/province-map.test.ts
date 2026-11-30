import { createHash } from "node:crypto";
import { readFileSync } from "node:fs";
import path from "node:path";
import { describe, expect, test } from "vitest";
import { z } from "zod";
import type { LocationRecord } from "@/lib/analytics-schema";
import {
  joinLocationsToProvinceFeatures,
  MAP_GEOJSON_SHA256,
  MAP_SOURCE_ARCHIVE_SHA256,
  ProvinceCrosswalkSchema,
  ProvinceFeatureCollectionSchema,
} from "@/lib/province-map";

const catalogLocationSchema = z.object({
  location_id: z.string().min(1),
  province_name: z.string().min(1),
  latitude: z.number().finite(),
  longitude: z.number().finite(),
});

function readVerifiedAssets() {
  const mapsPath = path.resolve(process.cwd(), "public/maps");
  const geojsonBytes = readFileSync(path.join(mapsPath, "vietnam-provinces-63-pre-2025.geojson"));
  const geojsonSha = createHash("sha256").update(geojsonBytes).digest("hex");
  const rawCollection: unknown = JSON.parse(geojsonBytes.toString("utf8"));
  const rawCrosswalk: unknown = JSON.parse(
    readFileSync(path.join(mapsPath, "vietnam-province-crosswalk-63.json"), "utf8"),
  );
  const catalogRows: unknown = JSON.parse(
    readFileSync(path.resolve(process.cwd(), "../historical/locations.json"), "utf8"),
  );
  const collection = ProvinceFeatureCollectionSchema.parse(rawCollection);
  const crosswalk = ProvinceCrosswalkSchema.parse(rawCrosswalk);
  const catalog = z.array(catalogLocationSchema).length(63).parse(catalogRows);
  return { collection, crosswalk, catalog, geojsonSha };
}

describe("verified historical province map", () => {
  test("validates and maps all 63 catalog locations to unique pre-2025 features", () => {
    const { collection, crosswalk, catalog, geojsonSha } = readVerifiedAssets();
    const locations = catalog as unknown as LocationRecord[];
    const mapped = joinLocationsToProvinceFeatures(locations, collection, crosswalk);

    expect(geojsonSha).toBe(MAP_GEOJSON_SHA256);
    expect(crosswalk.source_archive_sha256).toBe(MAP_SOURCE_ARCHIVE_SHA256);
    expect(collection.features).toHaveLength(63);
    expect(new Set(collection.features.map((feature) => feature.properties.ADM1_PCODE)).size).toBe(
      63,
    );
    expect(new Set(catalog.map((location) => location.location_id)).size).toBe(63);
    expect(mapped).toHaveLength(63);
    expect(new Set(mapped.map((entry) => entry.location.location_id)).size).toBe(63);
    expect(new Set(mapped.map((entry) => entry.feature.properties.ADM1_PCODE)).size).toBe(63);
  });

  test("fails closed for duplicate mappings and incomplete geometry", () => {
    const { collection, crosswalk, catalog } = readVerifiedAssets();
    const locations = catalog as unknown as LocationRecord[];
    const duplicateCrosswalk = structuredClone(crosswalk);
    duplicateCrosswalk.mappings[1].location_id = duplicateCrosswalk.mappings[0].location_id;
    const incompleteCollection = {
      ...collection,
      features: collection.features.slice(1),
    };

    expect(() =>
      joinLocationsToProvinceFeatures(locations, collection, duplicateCrosswalk),
    ).toThrow("MAP_DATA_INTEGRITY_FAILURE");
    expect(() =>
      joinLocationsToProvinceFeatures(locations, incompleteCollection, crosswalk),
    ).toThrow("MAP_DATA_INTEGRITY_FAILURE");
  });
});
