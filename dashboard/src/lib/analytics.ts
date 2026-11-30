import type { AnalyticsRow } from "@/lib/analytics-schema";

export type RowFilters = {
  from?: string;
  to?: string;
  locationIds?: string[];
  statuses?: string[];
};

export type ExploratoryMetrics = {
  n: number;
  model: { mae: number | null; rmse: number | null; bias: number | null; r2: number | null };
  persistence: { mae: number | null; rmse: number | null; bias: number | null; r2: number | null };
  improvement: {
    mae: number | null;
    maePct: number | null;
    rmse: number | null;
    rmsePct: number | null;
  };
};

const pairedFields = [
  "model_error_c",
  "persistence_error_c",
  "model_prediction_c",
  "persistence_prediction_c",
  "reference_c",
] as const;

export function filterRows(rows: AnalyticsRow[], filters: RowFilters): AnalyticsRow[] {
  const locations = new Set(filters.locationIds ?? []);
  const statuses = new Set(filters.statuses ?? []);
  const from = filters.from ? Date.parse(filters.from) : Number.NEGATIVE_INFINITY;
  const to = filters.to ? Date.parse(filters.to) : Number.POSITIVE_INFINITY;

  return rows.filter((row) => {
    const target = Date.parse(row.target_time);
    return (
      target >= from &&
      target <= to &&
      (locations.size === 0 || locations.has(row.location_id)) &&
      (statuses.size === 0 || statuses.has(row.status))
    );
  });
}

function metricGroup(errors: number[], predictions: number[], references: number[]) {
  const n = errors.length;
  if (n === 0) return { mae: null, rmse: null, bias: null, r2: null };
  const mae = errors.reduce((sum, error) => sum + Math.abs(error), 0) / n;
  const rmse = Math.sqrt(errors.reduce((sum, error) => sum + error * error, 0) / n);
  const bias = errors.reduce((sum, error) => sum + error, 0) / n;
  const meanReference = references.reduce((sum, value) => sum + value, 0) / n;
  const total = references.reduce((sum, value) => sum + (value - meanReference) ** 2, 0);
  const residual = predictions.reduce(
    (sum, value, index) => sum + (references[index] - value) ** 2,
    0,
  );
  const r2 = n < 2 || total === 0 ? null : 1 - residual / total;
  return { mae, rmse, bias, r2: r2 !== null && Number.isFinite(r2) ? r2 : null };
}

export function calculateExploratoryMetrics(rows: AnalyticsRow[]): ExploratoryMetrics {
  const sample = rows.filter(
    (row) =>
      row.status === "EVALUATED" && pairedFields.every((field) => Number.isFinite(row[field])),
  );
  const references = sample.map((row) => row.reference_c);
  const modelErrors = sample.map((row) => row.model_error_c);
  const baselineErrors = sample.map((row) => row.persistence_error_c);
  const model = metricGroup(
    modelErrors,
    sample.map((row) => row.model_prediction_c),
    references,
  );
  const persistence = metricGroup(
    baselineErrors,
    sample.map((row) => row.persistence_prediction_c),
    references,
  );
  const modelMae = model.mae;
  const modelRmse = model.rmse;
  const persistenceMae = persistence.mae;
  const persistenceRmse = persistence.rmse;
  const mae = modelMae === null || persistenceMae === null ? null : persistenceMae - modelMae;
  const rmse = modelRmse === null || persistenceRmse === null ? null : persistenceRmse - modelRmse;

  return {
    n: sample.length,
    model,
    persistence,
    improvement: {
      mae,
      maePct:
        mae === null || persistenceMae === null || persistenceMae === 0
          ? null
          : (mae / persistenceMae) * 100,
      rmse,
      rmsePct:
        rmse === null || persistenceRmse === null || persistenceRmse === 0
          ? null
          : (rmse / persistenceRmse) * 100,
    },
  };
}

function csvCell(value: unknown): string {
  if (value === null || value === undefined) return "";
  let text = String(value);
  const firstSignificant =
    typeof value === "string"
      ? Array.from(text).find(
          (character) => (character.codePointAt(0) ?? 0) > 0x1f && character.trim() !== "",
        )
      : undefined;
  if (firstSignificant && "=+-@".includes(firstSignificant)) {
    text = `'${text}`;
  }
  return `"${text.replaceAll('"', '""')}"`;
}

const csvFields: Array<[string, keyof AnalyticsRow | "run_id" | "protocol_id"]> = [
  ["run_id", "run_id"],
  ["cohort_id", "cohort_id"],
  ["protocol_id", "protocol_id"],
  ["location_id", "location_id"],
  ["target_time_utc", "target_time"],
  ["status", "status"],
  ["feature_time_utc", "feature_time"],
  ["source_retrieved_at_utc", "source_retrieved_at"],
  ["inference_time_utc", "inference_time"],
  ["persisted_at_utc", "persisted_at"],
  ["reference_arrival_time_utc", "reference_arrival_time"],
  ["evaluation_time_utc", "evaluation_time"],
  ["reference_c", "reference_c"],
  ["xgboost_prediction_c", "model_prediction_c"],
  ["persistence_prediction_c", "persistence_prediction_c"],
  ["xgboost_error_c", "model_error_c"],
  ["persistence_error_c", "persistence_error_c"],
  ["provider_model", "provider_model"],
  ["model_sha256", "model_sha256"],
  ["feature_list_sha256", "feature_list_sha256"],
  ["evaluation_id", "evaluation_id"],
  ["reference_event_id", "reference_event_id"],
];

export function rowsToCsv(rows: AnalyticsRow[]): string {
  const header = csvFields.map(([label]) => csvCell(label)).join(",");
  const body = rows.map((row) =>
    csvFields
      .map(([, field]) => {
        if (field === "run_id") return csvCell("20261010T111433Z-prospective-live-t2h-v1");
        if (field === "protocol_id") return csvCell("T2H_LIVE_PROSPECTIVE_168H_V1");
        return csvCell(row[field]);
      })
      .join(","),
  );
  return `${header}\r\n${body.join("\r\n")}${body.length ? "\r\n" : ""}`;
}

export function utcInputValue(iso: string): string {
  return iso.slice(0, 16);
}

export function fromUtcInputValue(value: string): string | null {
  if (!value) return null;
  const parsed = new Date(`${value}:00Z`);
  return Number.isNaN(parsed.getTime()) ? null : parsed.toISOString().replace(".000Z", "Z");
}

export function formatUtc(value: string, options?: Intl.DateTimeFormatOptions): string {
  const date = new Date(value);
  if (Number.isNaN(date.getTime())) return "—";
  return new Intl.DateTimeFormat("en-GB", {
    timeZone: "UTC",
    year: "numeric",
    month: "short",
    day: "2-digit",
    hour: "2-digit",
    minute: "2-digit",
    ...options,
  }).format(date);
}

export function formatNumber(value: number | null | undefined, digits = 2): string {
  return value === null || value === undefined || !Number.isFinite(value)
    ? "—"
    : new Intl.NumberFormat("en-US", {
        maximumFractionDigits: digits,
        minimumFractionDigits: digits,
      }).format(value);
}
