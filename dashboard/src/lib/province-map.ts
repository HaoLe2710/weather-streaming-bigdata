import { z } from "zod";
import type { LocationRecord } from "@/lib/analytics-schema";

export const MAP_SOURCE_ARCHIVE_SHA256 =
  "7bd797108611f0d3d51d6b9743b36ad1ef6eefd89858394c309011bef6066a9c";
export const MAP_GEOJSON_SHA256 =
  "ee3db0fc01b9090b526ab285917fc6028e022c06588a043e540b4d2775697268";

const coordinate = z.tuple([
  z.number().finite().min(-180).max(180),
  z.number().finite().min(-90).max(90),
]);
const ring = z.array(coordinate).min(4);
const polygon = z.array(ring).min(1);

export const ProvinceGeometrySchema = z.discriminatedUnion("type", [
  z.object({ type: z.literal("Polygon"), coordinates: polygon }).strict(),
  z
    .object({
      type: z.literal("MultiPolygon"),
      coordinates: z.array(polygon).min(1),
    })
    .strict(),
]);

const ProvinceFeatureSchema = z
  .object({
    type: z.literal("Feature"),
    id: z.string().regex(/^VN\d{3}$/u),
    properties: z
      .object({
        ADM1_PCODE: z.string().regex(/^VN\d{3}$/u),
        ADM1_VI: z.string().min(1),
        ADM1_EN: z.string().min(1),
        VALIDON: z.literal("2020-01-03"),
        VALIDTO: z.string().date().nullable(),
      })
      .strict(),
    geometry: ProvinceGeometrySchema,
  })
  .strict();

export const ProvinceFeatureCollectionSchema = z
  .object({
    type: z.literal("FeatureCollection"),
    name: z.literal("Vietnam ADM1 63 units before 2025-07-01"),
    features: z.array(ProvinceFeatureSchema).length(63),
  })
  .strict();

export const ProvinceCrosswalkSchema = z
  .object({
    schema_version: z.literal("weatherstream-location-province-map/v1"),
    source_archive_sha256: z.literal(MAP_SOURCE_ARCHIVE_SHA256),
    matching_method: z.string().min(1),
    mappings: z
      .array(
        z
          .object({
            location_id: z.string().min(1),
            province_name: z.string().min(1),
            latitude: z.number().finite().min(-90).max(90),
            longitude: z.number().finite().min(-180).max(180),
            admin1_pcode: z.string().regex(/^VN\d{3}$/u),
            source_admin1_name_vi: z.string().min(1),
          })
          .strict(),
      )
      .length(63),
  })
  .strict();

export type ProvinceGeometry = z.infer<typeof ProvinceGeometrySchema>;
export type ProvinceFeature = z.infer<typeof ProvinceFeatureSchema>;
export type ProvinceFeatureCollection = z.infer<typeof ProvinceFeatureCollectionSchema>;
export type ProvinceCrosswalk = z.infer<typeof ProvinceCrosswalkSchema>;

export type ProvinceMapLocation = {
  location: LocationRecord;
  feature: ProvinceFeature;
};

function ringContainsPoint(
  coordinates: Array<[number, number]>,
  longitude: number,
  latitude: number,
): boolean {
  let inside = false;
  for (
    let index = 0, previous = coordinates.length - 1;
    index < coordinates.length;
    previous = index++
  ) {
    const [x1, y1] = coordinates[previous];
    const [x2, y2] = coordinates[index];
    const cross = (longitude - x1) * (y2 - y1) - (latitude - y1) * (x2 - x1);
    const onSegment =
      Math.abs(cross) <= 1e-10 &&
      longitude >= Math.min(x1, x2) - 1e-10 &&
      longitude <= Math.max(x1, x2) + 1e-10 &&
      latitude >= Math.min(y1, y2) - 1e-10 &&
      latitude <= Math.max(y1, y2) + 1e-10;
    if (onSegment) return true;

    const crossesLatitude = y1 > latitude !== y2 > latitude;
    if (crossesLatitude && longitude < ((x2 - x1) * (latitude - y1)) / (y2 - y1) + x1) {
      inside = !inside;
    }
  }
  return inside;
}

export function provinceContainsPoint(
  geometry: ProvinceGeometry,
  longitude: number,
  latitude: number,
): boolean {
  const polygons = geometry.type === "Polygon" ? [geometry.coordinates] : geometry.coordinates;
  return polygons.some(
    ([outer, ...holes]) =>
      ringContainsPoint(outer, longitude, latitude) &&
      !holes.some((hole) => ringContainsPoint(hole, longitude, latitude)),
  );
}

export function joinLocationsToProvinceFeatures(
  locations: LocationRecord[],
  rawFeatureCollection: unknown,
  rawCrosswalk: unknown,
): ProvinceMapLocation[] {
  try {
    const featureCollection = ProvinceFeatureCollectionSchema.parse(rawFeatureCollection);
    const crosswalk = ProvinceCrosswalkSchema.parse(rawCrosswalk);
    const locationIds = new Set(locations.map((location) => location.location_id));
    const featureCodes = new Set(featureCollection.features.map((feature) => feature.id));
    const crosswalkIds = new Set(crosswalk.mappings.map((mapping) => mapping.location_id));
    const crosswalkCodes = new Set(crosswalk.mappings.map((mapping) => mapping.admin1_pcode));

    if (
      locations.length !== 63 ||
      locationIds.size !== 63 ||
      featureCodes.size !== 63 ||
      crosswalkIds.size !== 63 ||
      crosswalkCodes.size !== 63 ||
      featureCollection.features.some((feature) => feature.id !== feature.properties.ADM1_PCODE) ||
      [...locationIds].some((id) => !crosswalkIds.has(id)) ||
      [...crosswalkCodes].some((code) => !featureCodes.has(code))
    ) {
      throw new Error("invalid province-map cardinality");
    }

    const featuresByCode = new Map(
      featureCollection.features.map((feature) => [feature.properties.ADM1_PCODE, feature]),
    );
    const mappingsById = new Map(
      crosswalk.mappings.map((mapping) => [mapping.location_id, mapping]),
    );

    return locations.map((location) => {
      const mapping = mappingsById.get(location.location_id);
      const feature = mapping ? featuresByCode.get(mapping.admin1_pcode) : undefined;
      if (
        !mapping ||
        !feature ||
        mapping.province_name !== location.province_name ||
        Math.abs(mapping.latitude - location.latitude) > 1e-7 ||
        Math.abs(mapping.longitude - location.longitude) > 1e-7 ||
        !provinceContainsPoint(feature.geometry, location.longitude, location.latitude)
      ) {
        throw new Error("location does not match its source province feature");
      }
      return { location, feature };
    });
  } catch {
    throw new Error("MAP_DATA_INTEGRITY_FAILURE");
  }
}
