import { describe, expect, it } from "vitest";
import {
  calculateExploratoryMetrics,
  filterRows,
  fromUtcInputValue,
  rowsToCsv,
  utcInputValue,
} from "@/lib/analytics";
import type { AnalyticsRow } from "@/lib/analytics-schema";

function row(overrides: Partial<AnalyticsRow> = {}): AnalyticsRow {
  return {
    cohort_id: "prospective-t2h-20261010T120000Z",
    location_id: "location-01",
    target_time: "2026-10-10T12:00:00Z",
    status: "EVALUATED",
    feature_time: "2026-10-10T10:00:00Z",
    source_retrieved_at: "2026-10-10T10:00:01Z",
    inference_time: "2026-10-10T10:00:02Z",
    persisted_at: "2026-10-10T10:00:03Z",
    reference_arrival_time: "2026-10-10T13:00:00Z",
    evaluation_time: "2026-10-10T13:00:05Z",
    issuance_latency_s: 30,
    lead_time_s: 7200,
    reference_arrival_lag_s: 3600,
    evaluation_lag_s: 3900,
    source_to_inference_s: 1,
    inference_to_persist_s: 1,
    model_prediction_c: 11,
    persistence_prediction_c: 9,
    reference_c: 10,
    model_error_c: 1,
    model_abs_error_c: 1,
    persistence_error_c: -1,
    persistence_abs_error_c: 1,
    humidity_pct: 70,
    precipitation_mm: 0,
    pressure_hpa: 1012,
    wind_speed_kmh: 4,
    wind_gust_kmh: 8,
    weather_code: 2,
    provider_model: "ecmwf_ifs",
    model_sha256: "a".repeat(64),
    feature_list_sha256: "b".repeat(64),
    evaluation_id: "eval-1",
    forecast_id: "forecast-1",
    reference_event_id: "reference-1",
    ...overrides,
  };
}

describe("dashboard analytics", () => {
  it("keeps model and persistence on the same evaluated population", () => {
    const rows = [
      row(),
      row({
        location_id: "location-02",
        target_time: "2026-10-10T13:00:00Z",
        model_prediction_c: 13,
        persistence_prediction_c: 15,
        reference_c: 14,
        model_error_c: -1,
        persistence_error_c: 1,
      }),
      row({ target_time: "2026-10-10T14:00:00Z", status: "MISSING_REFERENCE" }),
    ];
    const result = calculateExploratoryMetrics(rows);
    expect(result.n).toBe(2);
    expect(result.model.mae).toBe(1);
    expect(result.persistence.mae).toBe(1);
    expect(result.model.bias).toBe(0);
    expect(result.improvement.maePct).toBe(0);
  });

  it("filters by inclusive UTC bounds, location and status", () => {
    const rows = [
      row(),
      row({ target_time: "2026-10-10T13:00:00Z", location_id: "location-02" }),
      row({ target_time: "2026-10-10T14:00:00Z", status: "INVALID" }),
    ];
    expect(
      filterRows(rows, {
        from: "2026-10-10T12:00:00Z",
        to: "2026-10-10T13:00:00Z",
        locationIds: ["location-02"],
        statuses: ["EVALUATED"],
      }),
    ).toHaveLength(1);
  });

  it("round-trips date-time controls as UTC and guards spreadsheet formulas", () => {
    expect(utcInputValue("2026-10-10T12:00:00Z")).toBe("2026-10-10T12:00");
    expect(fromUtcInputValue("2026-10-10T12:00")).toBe("2026-10-10T12:00:00Z");
    const csv = rowsToCsv([row({ location_id: '=HYPERLINK("https://example.invalid")' })]);
    expect(csv).toContain("'=HYPERLINK(");
    expect(csv).toContain("20261010T111433Z-prospective-live-t2h-v1");
  });

  it("returns null for undefined metric denominators", () => {
    const result = calculateExploratoryMetrics([]);
    expect(result.n).toBe(0);
    expect(result.model.mae).toBeNull();
    expect(result.improvement.maePct).toBeNull();
  });
});
