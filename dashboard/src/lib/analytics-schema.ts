import { z } from "zod";

const finite = z.number().finite();
const nullableFinite = finite.nullable();

export const MetricGroupSchema = z.object({
  mae_c: nullableFinite,
  rmse_c: nullableFinite,
  bias_c: nullableFinite,
  r2: nullableFinite,
});

const ImprovementSchema = z.object({
  mae_c: nullableFinite,
  mae_pct: nullableFinite,
  rmse_c: nullableFinite,
  rmse_pct: nullableFinite,
  mae_skill: nullableFinite,
});

export const AnalyticsManifestSchema = z.object({
  schema_version: z.literal("weather-dashboard-analytics/v1"),
  package_id: z.string().regex(/^[a-f0-9]{20}$/),
  cohort_id: z.literal("prospective-t2h-20261010T120000Z"),
  run_id: z.literal("20261010T111433Z-prospective-live-t2h-v1"),
  generated_at_utc: z.string().datetime({ offset: true }),
  source: z.object({
    archive_sha256: z.literal("5162d960c89f9b944dc09c3e5ee46626ae766c5da8e26fe850f64d781eed0768"),
    checksums_manifest_sha256: z.string().length(64),
    source_files: z.record(
      z.string(),
      z.object({ bytes: z.number().int().nonnegative(), sha256: z.string().length(64) }),
    ),
  }),
  dimensions: z.object({
    target_hours: z.literal(168),
    locations: z.literal(63),
    expected_slots: z.literal(10584),
    evaluated_slots: z.literal(10584),
  }),
  artifacts: z.record(
    z.string(),
    z.object({ bytes: z.number().int().nonnegative(), sha256: z.string().length(64) }),
  ),
});

export const AnalyticsSummarySchema = z.object({
  cohort: z.object({
    run_id: z.string(),
    cohort_id: z.string(),
    protocol_id: z.string(),
    status: z.string(),
    classification: z.string(),
    target_start_utc: z.string().datetime({ offset: true }),
    target_end_utc: z.string().datetime({ offset: true }),
    target_hours: z.number().int(),
    locations: z.number().int(),
    expected_slots: z.number().int(),
    forecast_present_slots: z.number().int(),
    evaluated_slots: z.number().int(),
    missing_slots: z.number().int(),
  }),
  model_contract: z.object({
    model_id: z.string(),
    model_sha256: z.string().length(64),
    feature_count: z.number().int(),
    feature_list_sha256: z.string().length(64),
    provider: z.string(),
    provider_model: z.string(),
    forecast_horizon_hours: z.number().int(),
    execution_origin: z.string(),
  }),
  population: z.object({
    n: z.number().int(),
    expected_slots: z.number().int(),
    formula_scope: z.string(),
    status_counts: z.record(z.string(), z.number().int()),
  }),
  metrics: z.object({
    n: z.number().int(),
    model: MetricGroupSchema,
    persistence: MetricGroupSchema,
    improvement: ImprovementSchema,
    distributions: z.record(z.string(), z.unknown()),
    location_wins: z.number().int(),
    location_total: z.number().int(),
    hour_wins: z.number().int(),
    hour_total: z.number().int(),
  }),
  science: z.object({
    signed_error: z.string(),
    improvement: z.string(),
    reference_semantics: z.string(),
    offline_target_semantics: z.string(),
    interpretation_limit: z.string(),
  }),
  operational: z.object({
    issuance_slo_target_seconds: finite,
    issuance_cycles_passed: z.number().int(),
    issuance_cycles_total: z.number().int(),
    microbatch_update_count: z.number().int(),
    restart_count: z.number().int(),
    outage_count: z.number().int(),
    last_update_at: z.string().datetime({ offset: true }),
    finalized_at: z.string().datetime({ offset: true }),
    pipeline_data_validity: z.string(),
    runtime_summary_status: z.string(),
    collector_error_count: z.number().int(),
  }),
});

const SummaryColumns = z.object({
  n: z.number().int(),
  xgboost_mae_c: nullableFinite,
  xgboost_rmse_c: nullableFinite,
  xgboost_bias_c: nullableFinite,
  xgboost_r2: nullableFinite,
  persistence_mae_c: nullableFinite,
  persistence_rmse_c: nullableFinite,
  persistence_bias_c: nullableFinite,
  persistence_r2: nullableFinite,
  mae_improvement_c: nullableFinite,
  mae_improvement_pct: nullableFinite,
  rmse_improvement_c: nullableFinite,
  rmse_improvement_pct: nullableFinite,
});

export const HourlySchema = z
  .object({
    target_time: z.string().datetime({ offset: true }),
    expected_slots: z.number().int(),
    forecast_present: z.number().int(),
    evaluated: z.number().int(),
    status_counts: z.record(z.string(), z.number().int()),
    issuance_latency_p95_s: nullableFinite,
    issuance_latency_max_s: finite,
    issuance_slo_passed: z.boolean(),
  })
  .extend(SummaryColumns.shape);

export const HourlyArtifactSchema = z.object({ hours: z.array(HourlySchema).length(168) });

export const LocationSchema = z
  .object({
    location_id: z.string(),
    name: z.string(),
    province_name: z.string(),
    latitude: finite,
    longitude: finite,
    timezone: z.string(),
    coordinate_source: z.string(),
    expected_slots: z.number().int(),
    forecast_present: z.number().int(),
    evaluated: z.number().int(),
    status_counts: z.record(z.string(), z.number().int()),
    status_by_hour: z.array(z.string()).length(168),
    beats_persistence_on_mae: z.boolean(),
    mae_skill: nullableFinite,
  })
  .extend(SummaryColumns.shape);

export const LocationsArtifactSchema = z.object({
  locations: z.array(LocationSchema).length(63),
  target_times: z.array(z.string().datetime({ offset: true })).length(168),
});

export const IntegritySchema = z.object({
  algorithm: z.literal("sha256"),
  declared_count: z.literal(204),
  passed_count: z.literal(202),
  mismatch_count: z.literal(2),
  mismatches: z
    .array(
      z.object({
        path: z.string(),
        expected_bytes: z.number().int().nonnegative(),
        actual_bytes: z.number().int().nonnegative(),
        expected_sha256: z.string().length(64),
        actual_sha256: z.string().length(64),
        classification: z.literal("KNOWN_RUNTIME_EXCEPTION"),
      }),
    )
    .length(2),
  status: z.string(),
  archive_sha256: z.string().length(64),
  archive_bytes: z.number().int().nonnegative(),
  archive_files: z.number().int(),
  expanded_bytes: z.number().int(),
  core_scientific_files: z.literal("PASS"),
  parquet_state_reconciliation: z.object({
    parquet_rows: z.number().int(),
    state_slots: z.number().int(),
    matching_logical_slots: z.number().int(),
    matching_row_content: z.number().int(),
    status_counts: z.record(z.string(), z.number().int()),
  }),
  source_state_sha256: z.string().length(64),
  checksums_manifest_sha256: z.string().length(64),
  verified_contract: z.object({
    run_id: z.string(),
    cohort_id: z.string(),
    protocol_id: z.string(),
    model_sha256: z.string().length(64),
    feature_list_sha256: z.string().length(64),
    provider_model: z.string(),
    forecast_horizon_hours: z.number().int(),
  }),
});

export const AnalyticsRowSchema = z.object({
  cohort_id: z.string(),
  location_id: z.string(),
  target_time: z.string().datetime({ offset: true }),
  status: z.enum([
    "EVALUATED",
    "FORECAST_MISSING",
    "MISSING_REFERENCE",
    "REFERENCE_CONFLICT",
    "INVALID",
  ]),
  feature_time: z.string().datetime({ offset: true }),
  source_retrieved_at: z.string().datetime({ offset: true }),
  inference_time: z.string().datetime({ offset: true }),
  persisted_at: z.string().datetime({ offset: true }),
  reference_arrival_time: z.string().datetime({ offset: true }),
  evaluation_time: z.string().datetime({ offset: true }),
  issuance_latency_s: finite,
  lead_time_s: finite,
  reference_arrival_lag_s: finite,
  evaluation_lag_s: finite,
  source_to_inference_s: finite,
  inference_to_persist_s: finite,
  model_prediction_c: finite,
  persistence_prediction_c: finite,
  reference_c: finite,
  model_error_c: finite,
  model_abs_error_c: finite,
  persistence_error_c: finite,
  persistence_abs_error_c: finite,
  humidity_pct: nullableFinite,
  precipitation_mm: nullableFinite,
  pressure_hpa: nullableFinite,
  wind_speed_kmh: nullableFinite,
  wind_gust_kmh: nullableFinite,
  weather_code: nullableFinite,
  provider_model: z.string(),
  model_sha256: z.string().length(64),
  feature_list_sha256: z.string().length(64),
  evaluation_id: z.string(),
  forecast_id: z.string(),
  reference_event_id: z.string(),
});

export const PartitionSchema = z.object({
  target_date_utc: z.string().regex(/^\d{4}-\d{2}-\d{2}$/),
  row_count: z.number().int(),
  rows: z.array(AnalyticsRowSchema),
});

export const ErrorDistributionSchema = z.object({
  field: z.string(),
  unit: z.string(),
  bin_width: finite,
  sample_count: z.number().int().optional(),
  bins: z.array(z.object({ from_c: finite, to_c: finite, count: z.number().int() })),
});

export const ErrorDistributionsSchema = z.object({
  model_error: ErrorDistributionSchema,
  persistence_error: ErrorDistributionSchema,
  model_absolute_error: ErrorDistributionSchema,
  persistence_absolute_error: ErrorDistributionSchema,
});

export const AnalyticsBootstrapSchema = z.object({
  manifest: AnalyticsManifestSchema,
  summary: AnalyticsSummarySchema,
  hourly: HourlyArtifactSchema,
  locations: LocationsArtifactSchema,
  integrity: IntegritySchema,
  errorDistributions: ErrorDistributionsSchema,
});

export type AnalyticsManifest = z.infer<typeof AnalyticsManifestSchema>;
export type AnalyticsSummary = z.infer<typeof AnalyticsSummarySchema>;
export type HourlyRecord = z.infer<typeof HourlySchema>;
export type LocationRecord = z.infer<typeof LocationSchema>;
export type AnalyticsRow = z.infer<typeof AnalyticsRowSchema>;
export type AnalyticsBootstrap = {
  manifest: AnalyticsManifest;
  summary: AnalyticsSummary;
  hourly: z.infer<typeof HourlyArtifactSchema>;
  locations: z.infer<typeof LocationsArtifactSchema>;
  integrity: z.infer<typeof IntegritySchema>;
  errorDistributions: z.infer<typeof ErrorDistributionsSchema>;
};
