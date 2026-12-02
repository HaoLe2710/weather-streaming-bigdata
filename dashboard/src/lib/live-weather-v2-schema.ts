import { z } from "zod";
import {
  LIVE_WEATHER_FEATURE_SET_ID,
  LIVE_WEATHER_FEATURE_SHA256,
  LIVE_WEATHER_MODEL_ID,
  LIVE_WEATHER_MODEL_SHA256,
  LIVE_WEATHER_PROVIDER_ENDPOINT,
  LIVE_WEATHER_RUN_ID,
  LIVE_WEATHER_TOPIC,
  LiveWeatherForecastSchema,
} from "@/lib/live-weather-schema";

const utcTimestamp = z.string().datetime({ offset: false });
const sha256 = z.string().regex(/^[a-f0-9]{64}$/u);
const objectKey = z
  .string()
  .regex(
    new RegExp(`^weather/live/${LIVE_WEATHER_RUN_ID}/v2/objects/sha256/[a-f0-9]{64}\\.json$`, "u"),
  );
const locationId = z.string().regex(/^[A-Za-z0-9._-]{1,128}$/u);
const utcDate = z.string().regex(/^\d{4}-\d{2}-\d{2}$/u);
const count = z.number().int().nonnegative();

export const LiveWeatherV2ArtifactReferenceSchema = z
  .object({
    object_key: objectKey,
    sha256,
    bytes: z.number().int().positive().max(512_000),
  })
  .strict();

const SummaryForecastSchema = LiveWeatherForecastSchema;

export const LiveWeatherV2SummaryArtifactSchema = z
  .object({
    schema_version: z.literal("weather-live-forecast-summary/v2"),
    run_id: z.literal(LIVE_WEATHER_RUN_ID),
    source_delta_table_version: count,
    delta_commit_at_utc: utcTimestamp,
    exported_at_utc: utcTimestamp,
    total_historical_forecast_count: count,
    location_ids: z.array(locationId).length(63),
    latest_cycle: z
      .object({
        feature_time_utc: utcTimestamp.nullable(),
        target_time_utc: utcTimestamp.nullable(),
        state: z.enum(["EMPTY", "COMPLETE", "INCOMPLETE"]),
        expected_location_count: z.literal(63),
        observed_location_count: z.number().int().min(0).max(63),
        forecasts: z.array(SummaryForecastSchema).max(63),
      })
      .strict(),
    source: z
      .object({
        topic: z.literal(LIVE_WEATHER_TOPIC),
        provider: z.literal("Open-Meteo"),
        provider_model: z.literal("ecmwf_ifs"),
        provider_endpoint: z.literal(LIVE_WEATHER_PROVIDER_ENDPOINT),
        reference_semantics: z.literal("modeled provider forecast; not station observations"),
        execution_origin: z.literal("LIVE_PROSPECTIVE"),
      })
      .strict(),
    model_contract: z
      .object({
        model_id: z.literal(LIVE_WEATHER_MODEL_ID),
        model_sha256: z.literal(LIVE_WEATHER_MODEL_SHA256),
        feature_set_id: z.literal(LIVE_WEATHER_FEATURE_SET_ID),
        feature_list_sha256: z.literal(LIVE_WEATHER_FEATURE_SHA256),
        feature_count: z.literal(73),
        forecast_horizon_hours: z.literal(2),
      })
      .strict(),
    freshness: z
      .object({
        max_age_seconds: z.literal(5400),
        latest_source_timestamp_utc: utcTimestamp.nullable(),
        latest_source_retrieved_at_utc: utcTimestamp.nullable(),
        source_age_seconds_at_export: z.number().nonnegative().finite().nullable(),
        source_retrieval_age_seconds_at_export: z.number().nonnegative().finite().nullable(),
        state_at_export: z.enum(["FRESH", "STALE", "UNKNOWN"]),
      })
      .strict(),
  })
  .strict()
  .superRefine((summary, context) => {
    if (new Set(summary.location_ids).size !== 63) {
      context.addIssue({
        code: "custom",
        path: ["location_ids"],
        message: "location IDs must be unique",
      });
    }
    const rows = summary.latest_cycle.forecasts;
    const observed = new Set(rows.map((row) => row.location_id));
    if (
      rows.length !== summary.latest_cycle.observed_location_count ||
      observed.size !== rows.length
    ) {
      context.addIssue({
        code: "custom",
        path: ["latest_cycle"],
        message: "latest cycle count or locations are inconsistent",
      });
    }
    if (rows.some((row) => !summary.location_ids.includes(row.location_id))) {
      context.addIssue({
        code: "custom",
        path: ["latest_cycle", "forecasts"],
        message: "latest cycle contains a noncanonical location",
      });
    }
    if (summary.latest_cycle.state === "EMPTY") {
      if (summary.total_historical_forecast_count !== 0 || rows.length !== 0) {
        context.addIssue({
          code: "custom",
          path: ["latest_cycle", "state"],
          message: "EMPTY must contain no historical or delivered forecasts",
        });
      }
    } else if (summary.total_historical_forecast_count === 0 || rows.length === 0) {
      context.addIssue({
        code: "custom",
        path: ["latest_cycle", "state"],
        message: "nonempty history must include the observed latest cycle",
      });
    }
    const complete = observed.size === 63 && rows.length === 63;
    if ((summary.latest_cycle.state === "COMPLETE") !== complete) {
      context.addIssue({
        code: "custom",
        path: ["latest_cycle", "state"],
        message: "cycle completeness does not match the observed locations",
      });
    }
    if (summary.latest_cycle.state === "INCOMPLETE" && complete) {
      context.addIssue({
        code: "custom",
        path: ["latest_cycle", "state"],
        message: "complete cycle cannot be labeled incomplete",
      });
    }
    if (
      rows.some(
        (row) =>
          row.feature_time_utc !== summary.latest_cycle.feature_time_utc ||
          row.target_time_utc !== summary.latest_cycle.target_time_utc,
      )
    ) {
      context.addIssue({
        code: "custom",
        path: ["latest_cycle", "forecasts"],
        message: "summary rows must belong to the declared feature/target cycle",
      });
    }
    const sourceTimes = rows.map((row) => Date.parse(row.source_timestamp_utc));
    if (
      sourceTimes.length &&
      Date.parse(summary.freshness.latest_source_timestamp_utc ?? "") !== Math.max(...sourceTimes)
    ) {
      context.addIssue({
        code: "custom",
        path: ["freshness", "latest_source_timestamp_utc"],
        message: "freshness timestamp must identify the latest cycle",
      });
    }
  });

const LocationRangeSchema = z
  .object({ first: utcDate.nullable(), last: utcDate.nullable() })
  .strict();

export const LiveWeatherV2ManifestSchema = z
  .object({
    schema_version: z.literal("weather-live-forecast-manifest/v2"),
    contract_version: z.literal("weather-live-forecast-v2"),
    run_id: z.literal(LIVE_WEATHER_RUN_ID),
    snapshot_id: z.string().regex(/^delta-v\d+-[a-f0-9]{20}$/u),
    parent_snapshot_id: z
      .string()
      .regex(/^delta-v\d+-[a-f0-9]{20}$/u)
      .nullable(),
    delta_table_version: count,
    delta_commit_at_utc: utcTimestamp,
    snapshot_exported_at_utc: utcTimestamp,
    total_historical_forecast_count: count,
    latest_cycle: z
      .object({
        feature_time_utc: utcTimestamp.nullable(),
        target_time_utc: utcTimestamp.nullable(),
        state: z.enum(["EMPTY", "COMPLETE", "INCOMPLETE"]),
        expected_location_count: z.literal(63),
        observed_location_count: z.number().int().min(0).max(63),
      })
      .strict(),
    location_ids: z.array(locationId).length(63),
    location_history_counts: z.record(locationId, count),
    location_target_date_ranges: z.record(locationId, LocationRangeSchema),
    freshness: LiveWeatherV2SummaryArtifactSchema.shape.freshness,
    source: LiveWeatherV2SummaryArtifactSchema.shape.source,
    model_contract: LiveWeatherV2SummaryArtifactSchema.shape.model_contract,
    summary: LiveWeatherV2ArtifactReferenceSchema.extend({
      record_count: z.number().int().min(0).max(63),
    }),
    timeline_index: z
      .object({
        root: LiveWeatherV2ArtifactReferenceSchema.extend({
          min_key: z.string(),
          max_key: z.string(),
        }).nullable(),
        height: z.number().int().nonnegative().max(16),
        page_count: count,
        max_records_per_page: z.literal(64),
        max_bytes_per_page: z.literal(256_000),
        index_fanout: z.literal(16),
      })
      .strict(),
  })
  .strict()
  .superRefine((manifest, context) => {
    if (new Set(manifest.location_ids).size !== 63) {
      context.addIssue({
        code: "custom",
        path: ["location_ids"],
        message: "manifest locations must be unique",
      });
    }
    if (
      Object.keys(manifest.location_history_counts).length !== 63 ||
      Object.keys(manifest.location_target_date_ranges).length !== 63
    ) {
      context.addIssue({
        code: "custom",
        path: ["location_history_counts"],
        message: "manifest must include bounded metadata for all 63 locations",
      });
    }
    const total = Object.values(manifest.location_history_counts).reduce(
      (sum, value) => sum + value,
      0,
    );
    if (total !== manifest.total_historical_forecast_count) {
      context.addIssue({
        code: "custom",
        path: ["location_history_counts"],
        message: "per-location history counts do not match the total",
      });
    }
    if ((manifest.timeline_index.page_count === 0) !== (manifest.timeline_index.root === null)) {
      context.addIssue({
        code: "custom",
        path: ["timeline_index"],
        message: "empty index and root reference disagree",
      });
    }
    if (
      (manifest.total_historical_forecast_count === 0) !==
      (manifest.timeline_index.page_count === 0)
    ) {
      context.addIssue({
        code: "custom",
        path: ["timeline_index", "page_count"],
        message: "timeline page index must cover all nonempty history",
      });
    }
    if (manifest.timeline_index.root && manifest.timeline_index.height < 1) {
      context.addIssue({
        code: "custom",
        path: ["timeline_index", "height"],
        message: "nonempty index must have positive height",
      });
    }
    if (manifest.timeline_index.page_count > manifest.total_historical_forecast_count) {
      context.addIssue({
        code: "custom",
        path: ["timeline_index", "page_count"],
        message: "page count cannot exceed total forecast count",
      });
    }
    for (const location of manifest.location_ids) {
      const historyCount = manifest.location_history_counts[location];
      const range = manifest.location_target_date_ranges[location];
      if (
        historyCount === 0
          ? range?.first !== null || range?.last !== null
          : !range?.first || !range.last || range.first > range.last
      ) {
        context.addIssue({
          code: "custom",
          path: ["location_target_date_ranges", location],
          message: "location history count and date range disagree",
        });
      }
    }
  });

export const LiveWeatherV2PointerSchema = z
  .object({
    schema_version: z.literal("weather-live-forecast-pointer/v2"),
    run_id: z.literal(LIVE_WEATHER_RUN_ID),
    snapshot_id: z.string().regex(/^delta-v\d+-[a-f0-9]{20}$/u),
    delta_table_version: count,
    manifest_key: objectKey,
    manifest_sha256: sha256,
    manifest_bytes: z.number().int().positive().max(32_000),
    published_at_utc: utcTimestamp,
    parent_snapshot_id: z
      .string()
      .regex(/^delta-v\d+-[a-f0-9]{20}$/u)
      .nullable(),
  })
  .strict();

const TimelineLeafEntrySchema = z
  .object({
    key: z.string().max(160),
    location_id: locationId,
    target_date_utc: utcDate,
    object_key: objectKey,
    sha256,
    bytes: z.number().int().positive().max(256_000),
    record_count: z.number().int().min(1).max(64),
    first_target_time_utc: utcTimestamp,
    last_target_time_utc: utcTimestamp,
  })
  .strict();

const TimelineBranchEntrySchema = z
  .object({
    min_key: z.string().max(160),
    max_key: z.string().max(160),
    object_key: objectKey,
    sha256,
    bytes: z.number().int().positive().max(64_000),
  })
  .strict();

export const LiveWeatherV2TimelineIndexNodeSchema = z.discriminatedUnion("node_type", [
  z
    .object({
      schema_version: z.literal("weather-live-timeline-index-node/v2"),
      node_type: z.literal("LEAF"),
      entries: z.array(TimelineLeafEntrySchema).min(1).max(16),
    })
    .strict(),
  z
    .object({
      schema_version: z.literal("weather-live-timeline-index-node/v2"),
      node_type: z.literal("BRANCH"),
      entries: z.array(TimelineBranchEntrySchema).min(1).max(16),
    })
    .strict(),
]);

export const LiveWeatherV2TimelinePageSchema = z
  .object({
    schema_version: z.literal("weather-live-timeline-page/v2"),
    run_id: z.literal(LIVE_WEATHER_RUN_ID),
    location_id: locationId,
    target_date_utc: utcDate,
    record_count: z.number().int().min(1).max(64),
    ordering: z.literal("target_time_utc_asc_then_forecast_id_asc"),
    forecasts: z.array(LiveWeatherForecastSchema).min(1).max(64),
  })
  .strict()
  .superRefine((page, context) => {
    if (page.record_count !== page.forecasts.length) {
      context.addIssue({
        code: "custom",
        path: ["record_count"],
        message: "timeline page count mismatch",
      });
    }
    const ids = new Set<string>();
    const targets = new Set<string>();
    for (const [index, forecast] of page.forecasts.entries()) {
      const targetDate = forecast.target_time_utc.slice(0, 10);
      if (forecast.location_id !== page.location_id || targetDate !== page.target_date_utc) {
        context.addIssue({
          code: "custom",
          path: ["forecasts", index],
          message: "forecast does not match its timeline page key",
        });
      }
      if (ids.has(forecast.forecast_id) || targets.has(forecast.target_time_utc)) {
        context.addIssue({
          code: "custom",
          path: ["forecasts", index],
          message: "timeline page contains duplicate identity or target",
        });
      }
      ids.add(forecast.forecast_id);
      targets.add(forecast.target_time_utc);
      const previous = page.forecasts[index - 1];
      if (
        previous &&
        (previous.target_time_utc > forecast.target_time_utc ||
          (previous.target_time_utc === forecast.target_time_utc &&
            previous.forecast_id > forecast.forecast_id))
      ) {
        context.addIssue({
          code: "custom",
          path: ["forecasts", index],
          message: "timeline page ordering is not deterministic",
        });
      }
    }
  });

export const LiveWeatherV2FreshnessSchema = z
  .object({
    max_age_seconds: z.number().int().positive().nullable(),
    source_age_seconds: z.number().nonnegative().finite().nullable(),
    source_retrieval_age_seconds: z.number().nonnegative().finite().nullable(),
    delta_commit_age_seconds: z.number().nonnegative().finite().nullable(),
    snapshot_age_seconds: z.number().nonnegative().finite().nullable(),
  })
  .strict();

export const LiveWeatherV2SummaryResponseSchema = z
  .object({
    schema_version: z.literal("weather-live-forecast-v2-response/v2"),
    state: z.enum(["FRESH", "STALE", "EMPTY", "UNKNOWN", "UNAVAILABLE"]),
    source_mode: z.enum(["LOCAL", "R2", "UNKNOWN"]),
    received_at_utc: utcTimestamp,
    reason: z
      .string()
      .regex(/^[A-Z][A-Z0-9_]{1,63}$/u)
      .nullable(),
    snapshot: z
      .object({
        snapshot_id: z.string().regex(/^delta-v\d+-[a-f0-9]{20}$/u),
        delta_table_version: count,
        delta_commit_at_utc: utcTimestamp,
        snapshot_exported_at_utc: utcTimestamp,
        pointer_published_at_utc: utcTimestamp,
        historical_forecast_count: count,
      })
      .strict()
      .nullable(),
    summary: LiveWeatherV2SummaryArtifactSchema.nullable(),
    freshness: LiveWeatherV2FreshnessSchema.nullable(),
    integrity: z
      .object({
        state: z.enum(["PASS", "INTEGRITY_ERROR", "UNKNOWN"]),
        pointer_sha256: sha256.nullable(),
        manifest_sha256: sha256.nullable(),
        summary_sha256: sha256.nullable(),
      })
      .strict(),
  })
  .strict()
  .superRefine((result, context) => {
    const hasData =
      result.snapshot !== null && result.summary !== null && result.freshness !== null;
    if ((result.state === "UNAVAILABLE") === hasData) {
      context.addIssue({
        code: "custom",
        path: ["snapshot"],
        message:
          "UNAVAILABLE must omit data and all other states require verified V2 snapshot data",
      });
    }
    if (result.state === "EMPTY" && result.summary?.total_historical_forecast_count !== 0) {
      context.addIssue({
        code: "custom",
        path: ["state"],
        message: "EMPTY requires zero historical forecasts",
      });
    }
    if (
      result.integrity.state === "PASS" &&
      (!result.integrity.pointer_sha256 ||
        !result.integrity.manifest_sha256 ||
        !result.integrity.summary_sha256)
    ) {
      context.addIssue({
        code: "custom",
        path: ["integrity"],
        message: "PASS integrity requires all verified checksums",
      });
    }
  });

export const LiveWeatherV2TimelineResponseSchema = z
  .object({
    schema_version: z.literal("weather-live-timeline-response/v2"),
    run_id: z.literal(LIVE_WEATHER_RUN_ID),
    snapshot_id: z.string().regex(/^delta-v\d+-[a-f0-9]{20}$/u),
    delta_table_version: count,
    location_id: locationId,
    historical_record_count: count,
    delivered_record_count: z.number().int().min(0).max(64),
    record_limit: z.literal(64),
    next_cursor: z.string().max(512).nullable(),
    forecasts: z.array(LiveWeatherForecastSchema).max(64),
    integrity: z
      .object({
        state: z.literal("PASS"),
        manifest_sha256: sha256,
        index_root_sha256: sha256.nullable(),
        page_sha256: sha256.nullable(),
      })
      .strict(),
  })
  .strict()
  .superRefine((page, context) => {
    if (page.delivered_record_count !== page.forecasts.length) {
      context.addIssue({
        code: "custom",
        path: ["delivered_record_count"],
        message: "delivered timeline count mismatch",
      });
    }
    if (page.forecasts.some((forecast) => forecast.location_id !== page.location_id)) {
      context.addIssue({
        code: "custom",
        path: ["forecasts"],
        message: "timeline contains another location",
      });
    }
    if (
      page.historical_record_count === 0 &&
      (page.forecasts.length > 0 || page.next_cursor !== null)
    ) {
      context.addIssue({
        code: "custom",
        path: ["historical_record_count"],
        message: "empty location history cannot contain pages",
      });
    }
  });

export type LiveWeatherV2SummaryArtifact = z.infer<typeof LiveWeatherV2SummaryArtifactSchema>;
export type LiveWeatherV2Manifest = z.infer<typeof LiveWeatherV2ManifestSchema>;
export type LiveWeatherV2SummaryResponse = z.infer<typeof LiveWeatherV2SummaryResponseSchema>;
export type LiveWeatherV2TimelineResponse = z.infer<typeof LiveWeatherV2TimelineResponseSchema>;
