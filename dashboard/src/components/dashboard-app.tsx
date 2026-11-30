"use client";

import type { EChartsOption } from "echarts";
import {
  Activity,
  ArrowRight,
  BarChart3,
  CalendarClock,
  Check,
  CircleAlert,
  CloudSun,
  Database,
  Download,
  FileCheck2,
  FileText,
  FilterX,
  Grid2X2,
  MapPin,
  Radio,
  RefreshCw,
  ShieldCheck,
  SlidersHorizontal,
  Sparkles,
  Target,
  TrendingDown,
  X,
} from "lucide-react";
import { useCallback, useEffect, useMemo, useState } from "react";
import {
  ChartPanel,
  coverageDayOption,
  coverageHeatmapOption,
  errorDistributionOption,
  hourlyErrorOption,
  lagDistributionOption,
  latencyOption,
  locationSkillOption,
  scatterOption,
  temperatureTimelineOption,
} from "@/components/analytics-charts";
import { EvaluationTable } from "@/components/evaluation-table";
import { LiveWeatherPanel } from "@/components/live-weather-panel";
import { MonitoringPanel } from "@/components/monitoring-panel";
import { Button } from "@/components/ui/button";
import { Checkbox } from "@/components/ui/checkbox";
import { Dialog, DialogContent, DialogDescription, DialogTitle } from "@/components/ui/dialog";
import { Popover, PopoverContent, PopoverTrigger } from "@/components/ui/popover";
import {
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
} from "@/components/ui/select";
import {
  calculateExploratoryMetrics,
  filterRows,
  formatNumber,
  formatUtc,
  fromUtcInputValue,
  rowsToCsv,
  utcInputValue,
} from "@/lib/analytics";
import {
  type AnalyticsBootstrap,
  AnalyticsBootstrapSchema,
  type AnalyticsRow,
  type LocationRecord,
} from "@/lib/analytics-schema";
import { LIVE_WEATHER_RUN_ID } from "@/lib/live-weather-schema";
import { useAnalyticsRows } from "@/lib/use-analytics-rows";

type ViewId =
  | "overview"
  | "coverage"
  | "evaluation"
  | "performance"
  | "monitoring"
  | "reports"
  | "live-weather";
type DashboardFilters = { from: string; to: string; locationIds: string[]; status: string };
type DetailTarget = {
  row: AnalyticsRow | null;
  location: LocationRecord | null;
  targetTime: string;
};

const EMPTY_LOCATIONS: LocationRecord[] = [];

const views: Array<{ id: ViewId; label: string; icon: typeof CloudSun; subtitle: string }> = [
  {
    id: "overview",
    label: "Tổng quan",
    icon: BarChart3,
    subtitle: "Kết quả prospective 168 giờ, được tính từ gói evidence đã xác minh.",
  },
  {
    id: "coverage",
    label: "Dữ liệu & độ phủ",
    icon: Grid2X2,
    subtitle: "Kiểm tra từng slot UTC theo 63 địa điểm và drill-through đến cặp dự báo.",
  },
  {
    id: "evaluation",
    label: "Đánh giá mô hình",
    icon: TrendingDown,
    subtitle: "So sánh XGBoost với Persistence trên cùng các dòng EVALUATED.",
  },
  {
    id: "performance",
    label: "Hiệu năng pipeline",
    icon: Activity,
    subtitle: "Độ trễ, SLO và runtime evidence được báo cáo riêng với độ phủ khoa học.",
  },
  {
    id: "monitoring",
    label: "System Monitoring",
    icon: Radio,
    subtitle: "Trạng thái trực tiếp từ Monitoring backend, không trộn với kết quả lịch sử.",
  },
  {
    id: "reports",
    label: "Báo cáo & evidence",
    icon: FileText,
    subtitle: "Manifest, provenance, integrity, CSV lọc và bản in từ cùng phạm vi hiện tại.",
  },
  {
    id: "live-weather",
    label: "Live Weather",
    icon: CloudSun,
    subtitle: "Forecast T+2h có provenance, Delta version và freshness được kiểm tra riêng.",
  },
];

const DEFAULT_FROM = "2026-10-10T12:00:00Z";
const DEFAULT_TO = "2026-10-17T11:00:00Z";
const statuses = [
  "ALL",
  "EVALUATED",
  "FORECAST_MISSING",
  "MISSING_REFERENCE",
  "REFERENCE_CONFLICT",
  "INVALID",
];
const statusLabels: Record<string, string> = {
  ALL: "Tất cả trạng thái",
  EVALUATED: "EVALUATED",
  FORECAST_MISSING: "FORECAST_MISSING",
  MISSING_REFERENCE: "MISSING_REFERENCE",
  REFERENCE_CONFLICT: "REFERENCE_CONFLICT",
  INVALID: "INVALID",
};

function fromQuery(
  search: string,
  locations: LocationRecord[],
): { view: ViewId; filters: DashboardFilters } {
  const params = new URLSearchParams(search);
  const available = new Set(locations.map((location) => location.location_id));
  const parseBound = (value: string | null, fallback: string) => {
    if (!value) return fallback;
    const parsed = Date.parse(value);
    if (!Number.isFinite(parsed)) return fallback;
    const clamped = Math.min(Date.parse(DEFAULT_TO), Math.max(Date.parse(DEFAULT_FROM), parsed));
    return new Date(clamped).toISOString().replace(".000Z", "Z");
  };
  let from = parseBound(params.get("from"), DEFAULT_FROM);
  let to = parseBound(params.get("to"), DEFAULT_TO);
  if (Date.parse(from) > Date.parse(to)) [from, to] = [to, from];
  const locationIds = [
    ...new Set((params.get("locations") ?? "").split(",").filter((id) => available.has(id))),
  ].sort();
  const status = statuses.includes(params.get("status") ?? "ALL")
    ? (params.get("status") ?? "ALL")
    : "ALL";
  const candidate = params.get("view") as ViewId | null;
  const view = views.some((item) => item.id === candidate) ? (candidate as ViewId) : "overview";
  return {
    view,
    filters: {
      from,
      to,
      locationIds: locationIds.length === available.size ? [] : locationIds,
      status,
    },
  };
}

function inputUtc(value: string): string {
  return utcInputValue(value);
}

function metricPopulation(rows: AnalyticsRow[]): number {
  return rows.filter((row) => row.status === "EVALUATED").length;
}

function share(numerator: number, denominator: number): number {
  return denominator ? (numerator / denominator) * 100 : 0;
}

function q95(values: number[]): number | null {
  if (!values.length) return null;
  const ordered = [...values].sort((a, b) => a - b);
  return ordered[Math.max(0, Math.ceil(ordered.length * 0.95) - 1)];
}

export function DashboardApp({
  bootstrap: initialBootstrap,
  integrityError: initialIntegrityError,
}: {
  bootstrap: AnalyticsBootstrap | null;
  integrityError: boolean;
}) {
  const [view, setView] = useState<ViewId>("overview");
  const [bootstrap, setBootstrap] = useState(initialBootstrap);
  const [integrityError, setIntegrityError] = useState(initialIntegrityError);
  const [analyticsLoadError, setAnalyticsLoadError] = useState<string | null>(null);
  const [analyticsLoading, setAnalyticsLoading] = useState(false);
  const [filters, setFilters] = useState<DashboardFilters>({
    from: DEFAULT_FROM,
    to: DEFAULT_TO,
    locationIds: [],
    status: "ALL",
  });
  const [queryReady, setQueryReady] = useState(false);
  const [locationSearch, setLocationSearch] = useState("");
  const [locationPickerOpen, setLocationPickerOpen] = useState(false);
  const [detail, setDetail] = useState<DetailTarget | null>(null);
  const [locationTableSearch, setLocationTableSearch] = useState("");
  const requiresAnalytics = view !== "live-weather" && view !== "monitoring";
  useEffect(() => {
    if (!requiresAnalytics || bootstrap || integrityError || analyticsLoadError) return;
    const controller = new AbortController();
    setAnalyticsLoading(true);
    void fetch("/api/analytics/bootstrap", {
      cache: "no-store",
      signal: controller.signal,
    })
      .then(async (response) => {
        const contentType = response.headers.get("content-type")?.toLocaleLowerCase() ?? "";
        if (!contentType.includes("application/json")) {
          throw new Error("ANALYTICS_RESPONSE_INVALID");
        }
        const body: unknown = await response.json();
        if (!response.ok) {
          const code =
            body !== null && typeof body === "object" && "error" in body
              ? String(body.error)
              : "ANALYTICS_SOURCE_UNAVAILABLE";
          throw new Error(code);
        }
        return AnalyticsBootstrapSchema.parse(body);
      })
      .then((value) => {
        if (controller.signal.aborted) return;
        setBootstrap(value);
        setAnalyticsLoadError(null);
      })
      .catch((error: unknown) => {
        if (controller.signal.aborted) return;
        const candidate = error instanceof Error ? error.message : "";
        const code = new Set([
          "ANALYTICS_RESPONSE_INVALID",
          "VERIFIED_ANALYTICS_UNAVAILABLE",
          "VERIFIED_ANALYTICS_INTEGRITY_FAILURE",
          "ANALYTICS_SOURCE_UNAVAILABLE",
        ]).has(candidate)
          ? candidate
          : "ANALYTICS_SOURCE_UNAVAILABLE";
        setIntegrityError(code === "VERIFIED_ANALYTICS_INTEGRITY_FAILURE");
        setAnalyticsLoadError(code);
      })
      .finally(() => {
        if (!controller.signal.aborted) setAnalyticsLoading(false);
      });
    return () => controller.abort();
  }, [analyticsLoadError, bootstrap, integrityError, requiresAnalytics]);

  const packageId = bootstrap?.manifest.package_id;
  const rowState = useAnalyticsRows(packageId, filters.from, filters.to, Boolean(bootstrap));
  const rows = useMemo(() => {
    if (!bootstrap) return [];
    return filterRows(rowState.rows, {
      from: filters.from,
      to: filters.to,
      locationIds: filters.locationIds,
      statuses: filters.status === "ALL" ? [] : [filters.status],
    });
  }, [bootstrap, filters, rowState.rows]);
  const filteredMetrics = useMemo(() => calculateExploratoryMetrics(rows), [rows]);
  const allLocations = bootstrap?.locations.locations ?? EMPTY_LOCATIONS;
  const selectedLocations = filters.locationIds.length
    ? filters.locationIds
    : allLocations.map((location) => location.location_id);
  const activeLocationNames = allLocations
    .filter((location) => filters.locationIds.includes(location.location_id))
    .map((location) => location.name);

  useEffect(() => {
    if (typeof window === "undefined") return;
    const apply = () => {
      const next = fromQuery(window.location.search, allLocations);
      setView(next.view);
      setFilters(next.filters);
      setQueryReady(true);
    };
    apply();
    window.addEventListener("popstate", apply);
    return () => window.removeEventListener("popstate", apply);
  }, [allLocations]);

  useEffect(() => {
    if (!queryReady || typeof window === "undefined") return;
    const url = new URL(window.location.href);
    url.searchParams.set("view", view);
    url.searchParams.set("from", filters.from);
    url.searchParams.set("to", filters.to);
    url.searchParams.delete("locations");
    if (filters.locationIds.length)
      url.searchParams.set("locations", filters.locationIds.join(","));
    if (filters.status === "ALL") url.searchParams.delete("status");
    else url.searchParams.set("status", filters.status);
    window.history.replaceState(null, "", `${url.pathname}?${url.searchParams.toString()}`);
  }, [filters, queryReady, view]);

  const changeView = (next: ViewId) => setView(next);
  const updateFrom = (value: string) => {
    const next = fromUtcInputValue(value);
    if (!next) return;
    const bounded = new Date(
      Math.max(Date.parse(DEFAULT_FROM), Math.min(Date.parse(DEFAULT_TO), Date.parse(next))),
    )
      .toISOString()
      .replace(".000Z", "Z");
    setFilters((current) => ({
      ...current,
      from: bounded,
      to: Date.parse(current.to) < Date.parse(bounded) ? bounded : current.to,
    }));
  };
  const updateTo = (value: string) => {
    const next = fromUtcInputValue(value);
    if (!next) return;
    const bounded = new Date(
      Math.max(Date.parse(DEFAULT_FROM), Math.min(Date.parse(DEFAULT_TO), Date.parse(next))),
    )
      .toISOString()
      .replace(".000Z", "Z");
    setFilters((current) => ({
      ...current,
      to: bounded,
      from: Date.parse(current.from) > Date.parse(bounded) ? bounded : current.from,
    }));
  };

  const toggleLocation = (id: string) => {
    const allIds = allLocations.map((location) => location.location_id);
    setFilters((current) => {
      const currentSelected = current.locationIds.length ? current.locationIds : allIds;
      const next = currentSelected.includes(id)
        ? currentSelected.filter((item) => item !== id)
        : [...currentSelected, id];
      return { ...current, locationIds: next.length === allIds.length ? [] : next };
    });
  };
  const toggleAllLocations = () => setFilters((current) => ({ ...current, locationIds: [] }));
  const resetFilters = () =>
    setFilters({ from: DEFAULT_FROM, to: DEFAULT_TO, locationIds: [], status: "ALL" });
  const filtersActive =
    filters.from !== DEFAULT_FROM ||
    filters.to !== DEFAULT_TO ||
    filters.locationIds.length > 0 ||
    filters.status !== "ALL";

  const inspectRow = useCallback(
    (row: AnalyticsRow) => {
      setDetail({
        row,
        location: allLocations.find((location) => location.location_id === row.location_id) ?? null,
        targetTime: row.target_time,
      });
    },
    [allLocations],
  );

  const inspectCell = useCallback(
    (locationId: string, targetTime: string) => {
      setDetail({
        row:
          rowState.rows.find(
            (row) => row.location_id === locationId && row.target_time === targetTime,
          ) ?? null,
        location: allLocations.find((location) => location.location_id === locationId) ?? null,
        targetTime,
      });
    },
    [allLocations, rowState.rows],
  );

  const downloadCsv = () => {
    if (!rows.length) return;
    const blob = new Blob(["\uFEFF", rowsToCsv(rows)], { type: "text/csv;charset=utf-8" });
    const url = URL.createObjectURL(blob);
    const anchor = document.createElement("a");
    anchor.href = url;
    anchor.download = `weather-t2h-${filters.from.slice(0, 10)}_${filters.to.slice(0, 10)}.csv`;
    document.body.append(anchor);
    anchor.click();
    anchor.remove();
    URL.revokeObjectURL(url);
  };

  const openScatterRow = (event: unknown) => {
    const value = (event as { value?: unknown[] }).value;
    const locationId = typeof value?.[2] === "string" ? value[2] : "";
    const targetTime = typeof value?.[4] === "string" ? value[4] : "";
    const row = rowState.rows.find(
      (item) => item.location_id === locationId && item.target_time === targetTime,
    );
    if (row) inspectRow(row);
  };

  return (
    <div className="app-shell">
      <aside className="sidebar" aria-label="Điều hướng dashboard">
        <div className="brand">
          <span className="brand-mark">
            <CloudSun size={21} />
          </span>
          <span>
            <span className="brand-name">WeatherStream</span>
            <br />
            <span className="brand-subtitle">Analytics · T+2h</span>
          </span>
        </div>
        <div className="nav-label">Không gian phân tích</div>
        <nav className="nav-list" aria-label="Các trang">
          {views.map((item) => {
            const Icon = item.icon;
            return (
              <button
                key={item.id}
                className={`nav-button ${view === item.id ? "active" : ""}`}
                onClick={() => changeView(item.id)}
                aria-current={view === item.id ? "page" : undefined}
                type="button"
              >
                <Icon size={16} />
                <span>{item.label}</span>
                {view === item.id && <ArrowRight className="nav-current" size={13} />}
              </button>
            );
          })}
        </nav>
        <div className="sidebar-spacer" />
        <div className="sidebar-note">
          <span className="sidebar-note-title">
            <ShieldCheck size={13} /> Source integrity
          </span>
          <span className="sidebar-note-copy">
            {bootstrap
              ? "Cohort archive đã xác minh SHA-256; 2 ngoại lệ runtime được giữ nguyên."
              : "Không có analytics package hợp lệ."}
          </span>
        </div>
        <div className="sidebar-foot">168 giờ · 63 địa điểm · UTC</div>
      </aside>

      <div className="main-column">
        <header className="topbar">
          <div className="topbar-context">
            <span className="eyebrow">Weather Streaming Big Data</span>
            <span className="topbar-title">
              {view === "live-weather"
                ? "Live Weather · read-only snapshot"
                : `T+2h LIVE_PROSPECTIVE · ${bootstrap?.manifest.cohort_id ?? "Cohort chưa nạp"}`}
            </span>
          </div>
          <div className="topbar-right">
            <span
              className={`source-pill ${view === "live-weather" ? "" : bootstrap ? (bootstrap.integrity.mismatch_count > 0 ? "warning" : "") : "unavailable"}`}
            >
              <span className="status-dot" />
              {view === "live-weather"
                ? "Server-validated snapshot view"
                : bootstrap
                  ? `Archive checked · ${bootstrap.integrity.passed_count}/${bootstrap.integrity.declared_count}`
                  : "Evidence unavailable"}
            </span>
            <span className="topbar-run">
              Run{" "}
              {view === "live-weather" ? LIVE_WEATHER_RUN_ID : (bootstrap?.manifest.run_id ?? "—")}
            </span>
          </div>
        </header>

        <main className="content">
          {view !== "monitoring" && view !== "live-weather" && (
            <GlobalFilters
              bootstrap={bootstrap}
              filters={filters}
              onFrom={updateFrom}
              onTo={updateTo}
              onToggleLocation={toggleLocation}
              onToggleAll={toggleAllLocations}
              onStatus={(status) => setFilters((current) => ({ ...current, status }))}
              locationIds={selectedLocations}
              locationSearch={locationSearch}
              setLocationSearch={setLocationSearch}
              open={locationPickerOpen}
              setOpen={setLocationPickerOpen}
              reset={resetFilters}
              active={filtersActive}
              activeNames={activeLocationNames}
            />
          )}
          {view === "live-weather" ? (
            <LiveWeatherPanel />
          ) : !bootstrap ? (
            <AnalyticsUnavailable
              integrityError={integrityError}
              loading={analyticsLoading}
              onRetry={() => {
                setAnalyticsLoadError(null);
                setIntegrityError(false);
              }}
            />
          ) : (
            <>
              {view === "overview" && (
                <OverviewPage
                  bootstrap={bootstrap}
                  rows={rows}
                  metrics={filteredMetrics}
                  rowState={rowState}
                  filters={filters}
                  filteredCount={rows.length}
                  onInspect={inspectRow}
                  onView={changeView}
                />
              )}
              {view === "coverage" && (
                <CoveragePage
                  bootstrap={bootstrap}
                  rows={rows}
                  allRows={rowState.rows}
                  filters={filters}
                  selectedLocations={selectedLocations}
                  rowState={rowState}
                  onInspect={inspectCell}
                  onSelectLocation={(id) =>
                    setFilters((current) => ({ ...current, locationIds: [id] }))
                  }
                  locationSearch={locationTableSearch}
                  setLocationSearch={setLocationTableSearch}
                />
              )}
              {view === "evaluation" && (
                <EvaluationPage
                  bootstrap={bootstrap}
                  rows={rows}
                  metrics={filteredMetrics}
                  rowState={rowState}
                  onInspect={inspectRow}
                  onScatter={openScatterRow}
                />
              )}
              {view === "performance" && (
                <PerformancePage bootstrap={bootstrap} rows={rows} rowState={rowState} />
              )}
              {view === "monitoring" && <MonitoringPanel />}
              {view === "reports" && (
                <ReportsPage
                  bootstrap={bootstrap}
                  rows={rows}
                  metrics={filteredMetrics}
                  rowState={rowState}
                  filters={filters}
                  onCsv={downloadCsv}
                />
              )}
            </>
          )}
        </main>
      </div>

      <Dialog
        open={Boolean(detail)}
        onOpenChange={(open) => {
          if (!open) setDetail(null);
        }}
      >
        <DialogContent aria-describedby="detail-description">
          <div className="detail-dialog-head">
            <div>
              <span className="eyebrow">Row-level provenance</span>
              <DialogTitle className="detail-title">
                {detail?.location?.name ?? detail?.row?.location_id ?? "Logical slot"}
              </DialogTitle>
              <DialogDescription id="detail-description">
                {detail
                  ? `${formatUtc(detail.targetTime)} UTC · ${detail.row?.status ?? "No row in selected partition"}`
                  : "Selected forecast slot"}
              </DialogDescription>
            </div>
            <button
              className="icon-button"
              onClick={() => setDetail(null)}
              aria-label="Đóng chi tiết"
              type="button"
            >
              <X size={15} />
            </button>
          </div>
          {detail?.row ? (
            <RowDetail row={detail.row} location={detail.location} />
          ) : (
            <div className="detail-empty">
              Slot này không có dòng Parquet trong export package; trạng thái coverage đến từ
              status_by_hour đã xác minh.
            </div>
          )}
        </DialogContent>
      </Dialog>
    </div>
  );
}

function GlobalFilters({
  bootstrap,
  filters,
  onFrom,
  onTo,
  onToggleLocation,
  onToggleAll,
  onStatus,
  locationIds,
  locationSearch,
  setLocationSearch,
  open,
  setOpen,
  reset,
  active,
  activeNames,
}: {
  bootstrap: AnalyticsBootstrap | null;
  filters: DashboardFilters;
  onFrom: (value: string) => void;
  onTo: (value: string) => void;
  onToggleLocation: (id: string) => void;
  onToggleAll: () => void;
  onStatus: (status: string) => void;
  locationIds: string[];
  locationSearch: string;
  setLocationSearch: (value: string) => void;
  open: boolean;
  setOpen: (value: boolean) => void;
  reset: () => void;
  active: boolean;
  activeNames: string[];
}) {
  const locations = bootstrap?.locations.locations ?? [];
  const matching = locations.filter((location) =>
    `${location.name} ${location.province_name} ${location.location_id}`
      .toLocaleLowerCase()
      .includes(locationSearch.toLocaleLowerCase()),
  );
  const allSelected = locationIds.length === locations.length;
  const selectedCount = allSelected ? locations.length : locationIds.length;
  return (
    <section className="global-toolbar no-print" aria-label="Bộ lọc dữ liệu cohort">
      <div className="filter-field">
        <span className="field-label">
          <CalendarClock size={11} /> Từ · UTC
        </span>
        <input
          aria-label="Từ thời điểm UTC"
          className="filter-input"
          type="datetime-local"
          min={inputUtc(DEFAULT_FROM)}
          max={inputUtc(DEFAULT_TO)}
          value={inputUtc(filters.from)}
          onChange={(event) => onFrom(event.currentTarget.value)}
        />
      </div>
      <span className="filter-separator">đến</span>
      <label className="filter-field">
        <span className="field-label">Đến · UTC</span>
        <input
          aria-label="Đến thời điểm UTC"
          className="filter-input"
          type="datetime-local"
          min={inputUtc(DEFAULT_FROM)}
          max={inputUtc(DEFAULT_TO)}
          value={inputUtc(filters.to)}
          onChange={(event) => onTo(event.currentTarget.value)}
        />
      </label>
      <div className="filter-field grow">
        <span className="field-label">
          <MapPin size={11} /> Địa điểm
        </span>
        <Popover open={open} onOpenChange={setOpen}>
          <PopoverTrigger asChild>
            <button
              className="filter-input location-trigger"
              type="button"
              aria-label="Chọn địa điểm"
            >
              <span>
                {allSelected
                  ? `Tất cả ${locations.length} địa điểm`
                  : `${selectedCount} / ${locations.length} địa điểm`}
              </span>
              <SlidersHorizontal size={13} />
            </button>
          </PopoverTrigger>
          <PopoverContent>
            <input
              className="filter-search"
              aria-label="Tìm địa điểm"
              placeholder="Tìm tên, tỉnh hoặc ID…"
              value={locationSearch}
              onChange={(event) => setLocationSearch(event.currentTarget.value)}
            />
            <div className="filter-option all-locations">
              <Checkbox
                checked={allSelected}
                onCheckedChange={onToggleAll}
                aria-label="Tất cả địa điểm"
              />
              <span>Tất cả địa điểm</span>
              <span className="filter-count">{locations.length}</span>
            </div>
            <div className="filter-options">
              {matching.map((location) => (
                <div className="filter-option" key={location.location_id}>
                  <Checkbox
                    checked={locationIds.includes(location.location_id)}
                    onCheckedChange={() => onToggleLocation(location.location_id)}
                    aria-label={location.name}
                  />
                  <span>
                    {location.name}
                    <small>{location.province_name}</small>
                  </span>
                </div>
              ))}
              {matching.length === 0 && <p className="table-empty">Không tìm thấy địa điểm.</p>}
            </div>
          </PopoverContent>
        </Popover>
      </div>
      <div className="filter-field">
        <span className="field-label">Trạng thái slot</span>
        <Select value={filters.status} onValueChange={onStatus}>
          <SelectTrigger aria-label="Lọc trạng thái">
            <SelectValue />
          </SelectTrigger>
          <SelectContent>
            {statuses.map((status) => (
              <SelectItem key={status} value={status}>
                {statusLabels[status]}
              </SelectItem>
            ))}
          </SelectContent>
        </Select>
      </div>
      <div className="toolbar-actions">
        <Button variant={active ? "outline" : "ghost"} onClick={reset} disabled={!active}>
          <FilterX size={14} />
          Đặt lại
        </Button>
      </div>
      {active && (
        <div className="active-filter-strip" aria-live="polite">
          <span>Đang lọc:</span>
          <span>
            {formatUtc(filters.from)} — {formatUtc(filters.to)} UTC
          </span>
          {!allSelected && (
            <span>{activeNames.length ? activeNames.join(", ") : `${selectedCount} địa điểm`}</span>
          )}
          {filters.status !== "ALL" && <span>{statusLabels[filters.status]}</span>}
        </div>
      )}
    </section>
  );
}

function OverviewPage({
  bootstrap,
  rows,
  metrics,
  rowState,
  filters,
  filteredCount,
  onInspect,
  onView,
}: {
  bootstrap: AnalyticsBootstrap;
  rows: AnalyticsRow[];
  metrics: ReturnType<typeof calculateExploratoryMetrics>;
  rowState: ReturnType<typeof useAnalyticsRows>;
  filters: DashboardFilters;
  filteredCount: number;
  onInspect: (row: AnalyticsRow) => void;
  onView: (view: ViewId) => void;
}) {
  const official = bootstrap.summary.metrics;
  const paired = metricPopulation(rows);
  return (
    <div className="content-stack">
      <PageHeading
        eyebrow="Cohort outcome · 10–17 Oct 2026 UTC"
        title="Tổng quan dự báo T+2h"
        description="168 giờ prospective trên 63 địa điểm. Các headline cohort-wide được giữ riêng với phép tính exploratory theo bộ lọc đang chọn."
      />
      <div className="callout warning">
        <CircleAlert className="callout-icon" size={17} />
        <div>
          <h2 className="callout-title">
            Reference là sản phẩm dự báo ECMWF IFS, không phải quan trắc trạm
          </h2>
          <p className="callout-copy">
            Kết quả mô tả phép so sánh prospective 7 ngày với Open-Meteo ecmwf_ifs. Cohort này không
            chứng minh ưu thế dài hạn hoặc trên toàn quốc.
          </p>
        </div>
      </div>
      <div className="metric-grid">
        <MetricCard
          title="XGBoost MAE"
          value={`${formatNumber(official.model.mae_c)} °C`}
          sub={`Cohort-wide · n = ${official.n.toLocaleString("en-US")}`}
          icon={<Target size={15} />}
        />
        <MetricCard
          title="Persistence MAE"
          value={`${formatNumber(official.persistence.mae_c)} °C`}
          sub={`Cùng population · n = ${official.n.toLocaleString("en-US")}`}
          icon={<Database size={15} />}
          tone="teal"
        />
        <MetricCard
          title="MAE improvement"
          value={`${formatNumber(official.improvement.mae_pct, 2)}%`}
          sub={`Giảm ${formatNumber(official.improvement.mae_c, 3)} °C so với baseline`}
          icon={<TrendingDown size={15} />}
          tone="teal"
        />
        <MetricCard
          title="Độ phủ đánh giá"
          value="10,584 / 10,584"
          sub="100% logical slots · 168 × 63"
          icon={<Check size={15} />}
          tone="teal"
        />
      </div>
      <div className="split-grid">
        <MetricCard
          title="Filtered exploratory MAE · XGBoost"
          value={rowState.loading ? "Đang tính…" : `${formatNumber(metrics.model.mae)} °C`}
          sub={`n = ${paired.toLocaleString("en-US")} trong phạm vi lọc`}
          icon={<SlidersHorizontal size={15} />}
          tone="blue"
        />
        <MetricCard
          title="Issuance SLO ≤ 60 giây"
          value="0 / 168 cycles"
          sub="100% evaluation coverage không đồng nghĩa SLO đạt."
          icon={<CircleAlert size={15} />}
          tone="amber"
        />
      </div>
      {rowState.error && <InlineError message={rowState.error} />}
      {rowState.loading && (
        <LoadingState label="Đang nạp các partition UTC thuộc phạm vi để đồng bộ chart và bảng…" />
      )}
      {!rowState.loading && !rowState.error && (
        <ChartPanel
          title="Temperature timeline"
          subtitle={`Trung bình theo target hour · ${paired.toLocaleString("en-US")} dòng EVALUATED đang lọc`}
          option={temperatureTimelineOption(rows)}
          alt="Đường theo giờ so sánh nhiệt độ dự báo XGBoost, Persistence và reference trên cùng dòng EVALUATED."
        />
      )}
      <div className="split-grid">
        <section className="panel">
          <div className="panel-head">
            <div>
              <h2 className="panel-title">Tóm tắt cohort</h2>
              <p className="panel-subtitle">Kết quả chính thức, không bị thay đổi bởi filter.</p>
            </div>
            <span className="status-pill evaluated">FINALIZED</span>
          </div>
          <div className="evidence-grid compact-evidence">
            <Evidence label="RMSE XGBoost" value={`${formatNumber(official.model.rmse_c)} °C`} />
            <Evidence
              label="RMSE Persistence"
              value={`${formatNumber(official.persistence.rmse_c)} °C`}
            />
            <Evidence label="Bias XGBoost" value={`${formatNumber(official.model.bias_c, 3)} °C`} />
            <Evidence label="R² XGBoost" value={formatNumber(official.model.r2, 4)} />
            <Evidence
              label="Location wins"
              value={`${official.location_wins} / ${official.location_total}`}
            />
            <Evidence label="Hour wins" value={`${official.hour_wins} / ${official.hour_total}`} />
          </div>
        </section>
        <section className="panel">
          <div className="panel-head">
            <div>
              <h2 className="panel-title">Phạm vi đang xem</h2>
              <p className="panel-subtitle">UTC range, locations và status được áp dụng đồng bộ.</p>
            </div>
          </div>
          <div className="scope-list">
            <div>
              <span>Thời gian</span>
              <strong>
                {formatUtc(filters.from)} — {formatUtc(filters.to)} UTC
              </strong>
            </div>
            <div>
              <span>Địa điểm đã chọn</span>
              <strong>
                {filters.locationIds.length || bootstrap.locations.locations.length} / 63
              </strong>
            </div>
            <div>
              <span>Trạng thái</span>
              <strong>{statusLabels[filters.status]}</strong>
            </div>
            <div>
              <span>Slot đã nạp trong khoảng</span>
              <strong>{filteredCount.toLocaleString("en-US")}</strong>
            </div>
          </div>
          <div className="scope-links">
            <button className="row-button" onClick={() => onView("coverage")} type="button">
              Mở heatmap độ phủ <ArrowRight size={12} />
            </button>
            <button className="row-button" onClick={() => onView("evaluation")} type="button">
              Đi tới đánh giá <ArrowRight size={12} />
            </button>
          </div>
        </section>
      </div>
      {!rowState.loading && !rowState.error && rows.length > 0 && (
        <EvaluationTable rows={rows} onInspect={onInspect} />
      )}
      {rows.length === 0 && !rowState.loading && (
        <EmptyInline
          title="Không có slot trong phạm vi lọc"
          message="Mở rộng UTC range hoặc chọn lại địa điểm/trạng thái để xem dữ liệu."
        />
      )}
    </div>
  );
}

function CoveragePage({
  bootstrap,
  rows,
  allRows,
  filters,
  selectedLocations,
  rowState,
  onInspect,
  onSelectLocation,
  locationSearch,
  setLocationSearch,
}: {
  bootstrap: AnalyticsBootstrap;
  rows: AnalyticsRow[];
  allRows: AnalyticsRow[];
  filters: DashboardFilters;
  selectedLocations: string[];
  rowState: ReturnType<typeof useAnalyticsRows>;
  onInspect: (locationId: string, targetTime: string) => void;
  onSelectLocation: (id: string) => void;
  locationSearch: string;
  setLocationSearch: (value: string) => void;
}) {
  const [heatmapData, setHeatmapData] = useState<{
    option: EChartsOption;
    onEvents: Record<string, (event: unknown) => void>;
  } | null>(null);
  useEffect(() => {
    const result = coverageHeatmapOption(
      bootstrap,
      allRows,
      selectedLocations,
      filters.from,
      filters.to,
      filters.status,
      onInspect,
    );
    setHeatmapData(result);
  }, [allRows, bootstrap, filters.from, filters.status, filters.to, onInspect, selectedLocations]);
  const locationRows = useMemo(() => {
    const byLocation = new Map<string, AnalyticsRow[]>();
    for (const row of rows) {
      const current = byLocation.get(row.location_id) ?? [];
      current.push(row);
      byLocation.set(row.location_id, current);
    }
    const targetCount = bootstrap.locations.target_times.filter(
      (time) =>
        Date.parse(time) >= Date.parse(filters.from) && Date.parse(time) <= Date.parse(filters.to),
    ).length;
    return bootstrap.locations.locations
      .filter((location) => selectedLocations.includes(location.location_id))
      .map((location) => {
        const sample = byLocation.get(location.location_id) ?? [];
        const evaluated = sample.filter((row) => row.status === "EVALUATED").length;
        const errors = sample
          .filter((row) => row.status === "EVALUATED")
          .map((row) => Math.abs(row.model_error_c));
        return {
          location,
          expected: targetCount,
          present: sample.length,
          evaluated,
          mae: errors.length ? errors.reduce((sum, value) => sum + value, 0) / errors.length : null,
        };
      })
      .filter((item) =>
        `${item.location.name} ${item.location.province_name} ${item.location.location_id}`
          .toLocaleLowerCase()
          .includes(locationSearch.toLocaleLowerCase()),
      );
  }, [
    bootstrap.locations.locations,
    bootstrap.locations.target_times,
    filters.from,
    filters.to,
    locationSearch,
    rows,
    selectedLocations,
  ]);

  return (
    <div className="content-stack">
      <PageHeading
        eyebrow="Data quality · UTC logical grid"
        title="Dữ liệu & độ phủ"
        description="Mỗi ô là một logical slot location × target hour. Màu lấy từ trạng thái đã đối soát trong package; click ô để mở provenance."
      />
      <div className="metric-grid">
        <MetricCard
          title="Expected grid"
          value="10,584"
          sub="168 target hours × 63 locations"
          icon={<Grid2X2 size={15} />}
        />
        <MetricCard
          title="Evaluated cohort"
          value="10,584"
          sub="Cohort-wide · 100% complete"
          icon={<Check size={15} />}
          tone="teal"
        />
        <MetricCard
          title="Trạng thái trùng"
          value="0"
          sub="Duplicate logical slots: none"
          icon={<ShieldCheck size={15} />}
          tone="teal"
        />
        <MetricCard
          title="Filtered slots"
          value={rowState.loading ? "Đang nạp…" : rows.length.toLocaleString("en-US")}
          sub={`${selectedLocations.length} địa điểm đang hiển thị`}
          icon={<SlidersHorizontal size={15} />}
        />
      </div>
      {rowState.error && <InlineError message={rowState.error} />}
      {rowState.loading && <LoadingState label="Đang tải rows cho UTC partitions đã chọn…" />}
      {heatmapData && (
        <ChartPanel
          title="Coverage status heatmap"
          subtitle="168 target hour × tối đa 63 địa điểm · màu xám là ngoài bộ lọc"
          height="chart-box heatmap"
          option={heatmapData.option}
          onEvents={heatmapData.onEvents}
          alt="Bảng heatmap 168 giờ theo 63 địa điểm; mỗi ô có trạng thái logical slot và mở chi tiết bằng click."
        />
      )}
      <ChartPanel
        title="Evaluated slots theo ngày UTC"
        subtitle="Đếm từ các dòng đã nạp; tổng không suy diễn từ telemetry runtime."
        option={coverageDayOption(rows)}
        alt="Số slot EVALUATED mỗi ngày trong phạm vi lọc."
      />
      <section className="panel">
        <div className="panel-head">
          <div>
            <h2 className="panel-title">Location coverage</h2>
            <p className="panel-subtitle">
              Cùng UTC range, locations và status với filter toàn cục.
            </p>
          </div>
        </div>
        <div className="table-toolbar">
          <label className="table-search-wrap">
            <MapPin size={14} />
            <span className="sr-only">Tìm location</span>
            <input
              className="table-search"
              aria-label="Tìm location trong bảng độ phủ"
              placeholder="Tìm tên, tỉnh, ID…"
              value={locationSearch}
              onChange={(event) => setLocationSearch(event.currentTarget.value)}
            />
          </label>
          <span className="table-meta">{locationRows.length} địa điểm</span>
        </div>
        <div className="table-wrap">
          <table className="data-table">
            <thead>
              <tr>
                <th>Địa điểm</th>
                <th>Tỉnh</th>
                <th>Evaluated / expected</th>
                <th>Coverage</th>
                <th>XGBoost MAE</th>
                <th>Drill-through</th>
              </tr>
            </thead>
            <tbody>
              {locationRows.map(({ location, expected, evaluated, mae }) => (
                <tr key={location.location_id}>
                  <td>
                    <button
                      className="row-button"
                      onClick={() => onSelectLocation(location.location_id)}
                      type="button"
                    >
                      {location.name}
                    </button>
                    <div className="table-secondary">
                      {location.location_id} · {location.latitude.toFixed(3)},{" "}
                      {location.longitude.toFixed(3)}
                    </div>
                  </td>
                  <td>{location.province_name}</td>
                  <td>
                    {evaluated.toLocaleString("en-US")} / {expected.toLocaleString("en-US")}
                  </td>
                  <td>
                    <CoverageBar value={share(evaluated, expected)} />
                  </td>
                  <td>{formatNumber(mae)} °C</td>
                  <td>
                    <button
                      className="row-button"
                      onClick={() => {
                        const row = rows.find((item) => item.location_id === location.location_id);
                        if (row) onInspect(location.location_id, row.target_time);
                        else onSelectLocation(location.location_id);
                      }}
                      type="button"
                    >
                      Chọn địa điểm
                    </button>
                  </td>
                </tr>
              ))}
              {locationRows.length === 0 && (
                <tr>
                  <td className="table-empty" colSpan={6}>
                    Không có địa điểm phù hợp.
                  </td>
                </tr>
              )}
            </tbody>
          </table>
        </div>
      </section>
    </div>
  );
}

function EvaluationPage({
  bootstrap,
  rows,
  metrics,
  rowState,
  onInspect,
  onScatter,
}: {
  bootstrap: AnalyticsBootstrap;
  rows: AnalyticsRow[];
  metrics: ReturnType<typeof calculateExploratoryMetrics>;
  rowState: ReturnType<typeof useAnalyticsRows>;
  onInspect: (row: AnalyticsRow) => void;
  onScatter: (event: unknown) => void;
}) {
  const filteredN = metricPopulation(rows);
  const scatterEvents = useMemo(() => ({ click: onScatter }), [onScatter]);
  return (
    <div className="content-stack">
      <PageHeading
        eyebrow="Paired evaluation · same EVALUATED population"
        title="Đánh giá mô hình"
        description="Official cohort headline và filtered exploratory statistics được trình bày riêng; sai số có dấu = prediction − reference."
      />
      <div className="callout">
        <Sparkles className="callout-icon" size={16} />
        <div>
          <h2 className="callout-title">Đọc đúng metric</h2>
          <p className="callout-copy">
            Positive bias là dự báo ấm hơn reference. Improvement = Persistence error − XGBoost
            error; số dương nghĩa XGBoost thấp hơn. Không có khoảng tin cậy vì không có artifact
            Phase 19 được xác minh.
          </p>
        </div>
      </div>
      <div className="metric-grid">
        <MetricCard
          title="Filtered paired n"
          value={rowState.loading ? "Đang nạp…" : filteredN.toLocaleString("en-US")}
          sub="Cùng các dòng EVALUATED cho hai model"
          icon={<Database size={15} />}
        />
        <MetricCard
          title="XGBoost MAE · filtered"
          value={`${formatNumber(metrics.model.mae)} °C`}
          sub={`Official: ${formatNumber(bootstrap.summary.metrics.model.mae_c)} °C`}
          icon={<Target size={15} />}
        />
        <MetricCard
          title="Persistence MAE · filtered"
          value={`${formatNumber(metrics.persistence.mae)} °C`}
          sub={`Official: ${formatNumber(bootstrap.summary.metrics.persistence.mae_c)} °C`}
          icon={<Database size={15} />}
          tone="teal"
        />
        <MetricCard
          title="MAE improvement · filtered"
          value={`${formatNumber(metrics.improvement.maePct)}%`}
          sub={`Official: ${formatNumber(bootstrap.summary.metrics.improvement.mae_pct)}%`}
          icon={<TrendingDown size={15} />}
          tone="teal"
        />
      </div>
      <div className="split-grid">
        <MetricCard
          title="XGBoost RMSE · filtered"
          value={`${formatNumber(metrics.model.rmse)} °C`}
          sub={`Bias ${formatNumber(metrics.model.bias, 3)} °C · R² ${formatNumber(metrics.model.r2, 4)}`}
          icon={<BarChart3 size={15} />}
        />
        <MetricCard
          title="Persistence RMSE · filtered"
          value={`${formatNumber(metrics.persistence.rmse)} °C`}
          sub={`Bias ${formatNumber(metrics.persistence.bias, 3)} °C · R² ${formatNumber(metrics.persistence.r2, 4)}`}
          icon={<BarChart3 size={15} />}
          tone="teal"
        />
      </div>
      {rowState.error && <InlineError message={rowState.error} />}
      {rowState.loading && <LoadingState label="Đang nạp Parquet-derived rows…" />}
      {!rowState.loading && (
        <>
          <ChartPanel
            title="MAE theo target hour"
            subtitle="Tính lại từ cùng rows sau filter; giờ không có mẫu hiển thị khoảng trống."
            option={hourlyErrorOption(rows)}
            alt="Đường MAE theo target hour cho XGBoost và Persistence trên cùng paired rows."
          />
          <div className="split-grid">
            <ChartPanel
              title="Prediction vs reference"
              subtitle="Mỗi điểm là một slot EVALUATED; click điểm để mở row provenance."
              option={scatterOption(rows)}
              onEvents={scatterEvents}
              alt="Scatterplot prediction so với ECMWF IFS reference cho XGBoost và Persistence; đường chéo là perfect fit."
            />
            <ChartPanel
              title="Sai số có dấu"
              subtitle={`Histogram được tính lại trên n = ${filteredN.toLocaleString("en-US")} rows đã lọc.`}
              option={errorDistributionOption(rows)}
              alt="Phân bố sai số có dấu theo bin 0,5 độ C cho hai phương pháp."
            />
          </div>
          <ChartPanel
            title="Skill theo địa điểm"
            subtitle="MAE location-level được tính từ các row trong filter; chỉ hiển thị tối đa 18 địa điểm có dữ liệu."
            option={locationSkillOption(rows, bootstrap.locations.locations)}
            alt="So sánh location-level MAE của XGBoost và Persistence."
          />
          <section className="panel">
            <div className="panel-head">
              <div>
                <h2 className="panel-title">Row-level evaluation</h2>
                <p className="panel-subtitle">
                  Bảng sort, search, paginate; chọn một dòng để kiểm tra identity, thời gian và
                  provenance.
                </p>
              </div>
              <span className="status-pill evaluated">n = {filteredN.toLocaleString("en-US")}</span>
            </div>
            <EvaluationTable rows={rows} onInspect={onInspect} />
          </section>
        </>
      )}
    </div>
  );
}

function PerformancePage({
  bootstrap,
  rows,
  rowState,
}: {
  bootstrap: AnalyticsBootstrap;
  rows: AnalyticsRow[];
  rowState: ReturnType<typeof useAnalyticsRows>;
}) {
  const op = bootstrap.summary.operational;
  const latencies = rows
    .filter((row) => row.status === "EVALUATED")
    .map((row) => row.issuance_latency_s);
  const filteredP95 = q95(latencies);
  const filteredPassHours = useMemo(() => {
    const grouped = new Map<string, number[]>();
    for (const row of rows) {
      if (row.status !== "EVALUATED") continue;
      const list = grouped.get(row.target_time) ?? [];
      list.push(row.issuance_latency_s);
      grouped.set(row.target_time, list);
    }
    return [...grouped.values()].filter(
      (values) => (q95(values) ?? Number.POSITIVE_INFINITY) <= op.issuance_slo_target_seconds,
    ).length;
  }, [op.issuance_slo_target_seconds, rows]);
  return (
    <div className="content-stack">
      <PageHeading
        eyebrow="Operational evidence · source run finalized"
        title="Hiệu năng pipeline"
        description="Tách riêng completeness khoa học và issuance SLO. Không có retained broker/host telemetry sẽ được vẽ thành số giả."
      />
      <div className="callout warning">
        <CircleAlert className="callout-icon" size={17} />
        <div>
          <h2 className="callout-title">Độ phủ hoàn chỉnh, SLO phát hành không đạt</h2>
          <p className="callout-copy">
            Cohort có 10.584/10.584 evaluations nhưng 0/168 issuance cycles đạt ngưỡng 60 giây.
            Complete data không đồng nghĩa đáp ứng SLO vận hành.
          </p>
        </div>
      </div>
      <div className="metric-grid">
        <MetricCard
          title="Issuance SLO ≤ 60s"
          value={`${op.issuance_cycles_passed} / ${op.issuance_cycles_total}`}
          sub={`Filtered cycles đạt p95: ${filteredPassHours} / ${new Set(rows.filter((row) => row.status === "EVALUATED").map((row) => row.target_time)).size}`}
          icon={<CircleAlert size={15} />}
          tone="red"
        />
        <MetricCard
          title="Filtered issuance p95"
          value={rowState.loading ? "Đang nạp…" : `${formatNumber(filteredP95, 1)} s`}
          sub={`Target cố định: ${op.issuance_slo_target_seconds} s`}
          icon={<Activity size={15} />}
          tone="amber"
        />
        <MetricCard
          title="Microbatch updates"
          value={op.microbatch_update_count.toLocaleString("en-US")}
          sub="Count trong final cohort state"
          icon={<RefreshCw size={15} />}
        />
        <MetricCard
          title="Restart / outage"
          value={`${op.restart_count} / ${op.outage_count}`}
          sub="Theo cohort evidence · không suy ra host uptime"
          icon={<Radio size={15} />}
          tone="teal"
        />
      </div>
      {rowState.error && <InlineError message={rowState.error} />}
      {rowState.loading && (
        <LoadingState label="Đang tải evidence rows để tính độ trễ trong phạm vi lọc…" />
      )}
      {!rowState.loading && (
        <>
          <ChartPanel
            title="Issuance latency theo target hour"
            subtitle={`p95 được tính từ paired slot rows · filtered p95 ${formatNumber(filteredP95, 1)} giây`}
            option={latencyOption(rows, op.issuance_slo_target_seconds)}
            alt="p95 issuance latency từng giờ, so với ngưỡng SLO 60 giây."
          />
          <div className="split-grid">
            <ChartPanel
              title="Reference arrival & evaluation lag"
              subtitle="Độ trễ từ target_time, tính từ timestamps được lưu trong từng evaluation row."
              option={lagDistributionOption(rows)}
              alt="Histogram reference-arrival lag và evaluation lag theo phút."
            />
            <section className="panel">
              <div className="panel-head">
                <div>
                  <h2 className="panel-title">Evidence có sẵn</h2>
                  <p className="panel-subtitle">
                    Các giá trị dưới đây được giữ trong cohort package.
                  </p>
                </div>
              </div>
              <div className="evidence-grid compact-evidence">
                <Evidence label="Pipeline validity" value={op.pipeline_data_validity} />
                <Evidence label="Runtime summary" value={op.runtime_summary_status} />
                <Evidence label="Collector errors" value={String(op.collector_error_count)} />
                <Evidence label="Last update UTC" value={formatUtc(op.last_update_at)} />
                <Evidence label="Finalized UTC" value={formatUtc(op.finalized_at)} />
                <Evidence
                  label="Filtered paired rows"
                  value={rows
                    .filter((row) => row.status === "EVALUATED")
                    .length.toLocaleString("en-US")}
                />
              </div>
            </section>
          </div>
          <div className="unavailable-metrics">
            <div className="unavailable-title">
              <CircleAlert size={14} /> Không có dữ liệu được lưu cho các metric hạ tầng này
            </div>
            <div className="unavailable-tags">
              <span>Kafka broker CPU</span>
              <span>Kafka lag time series</span>
              <span>Spark executor memory</span>
              <span>Host network throughput</span>
              <span>Per-batch duration distribution</span>
            </div>
            <p>
              Dashboard hiển thị UNAVAILABLE thay vì nội suy hoặc tạo chuỗi telemetry từ số
              restart/microbatch.
            </p>
          </div>
        </>
      )}
    </div>
  );
}

function ReportsPage({
  bootstrap,
  rows,
  metrics,
  rowState,
  filters,
  onCsv,
}: {
  bootstrap: AnalyticsBootstrap;
  rows: AnalyticsRow[];
  metrics: ReturnType<typeof calculateExploratoryMetrics>;
  rowState: ReturnType<typeof useAnalyticsRows>;
  filters: DashboardFilters;
  onCsv: () => void;
}) {
  const manifest = bootstrap.manifest;
  return (
    <div className="content-stack">
      <PageHeading
        eyebrow="Reproducible report · evidence first"
        title="Báo cáo & evidence"
        description="Bản in/PDF và CSV dùng đúng package đã xác minh và phạm vi filter hiện tại. Không cập nhật evidence nguồn."
        actions={
          <>
            <Button onClick={() => window.print()}>
              <FileText size={14} />
              In / lưu PDF
            </Button>
            <Button
              variant="default"
              onClick={onCsv}
              disabled={rowState.loading || rows.length === 0}
            >
              <Download size={14} />
              Tải CSV đã lọc
            </Button>
          </>
        }
      />
      <section className="panel report-paper">
        <div className="print-only report-print-heading">
          <span>WeatherStream Analytics · T+2h</span>
          <strong>{manifest.cohort_id}</strong>
        </div>
        <div className="report-section">
          <div className="panel-head">
            <div>
              <h2 className="panel-title">
                <FileCheck2 size={15} /> Cohort manifest
              </h2>
              <p className="panel-subtitle">
                Identity và contract đọc từ analytics export được xác minh.
              </p>
            </div>
            <span className="status-pill evaluated">{bootstrap.summary.cohort.status}</span>
          </div>
          <div className="evidence-grid">
            <Evidence label="Run ID" value={manifest.run_id} />
            <Evidence label="Cohort ID" value={manifest.cohort_id} />
            <Evidence label="Protocol" value={bootstrap.summary.cohort.protocol_id} />
            <Evidence
              label="Window UTC"
              value={`${formatUtc(bootstrap.summary.cohort.target_start_utc)} — ${formatUtc(bootstrap.summary.cohort.target_end_utc)}`}
            />
            <Evidence label="Model ID" value={bootstrap.summary.model_contract.model_id} />
            <Evidence
              label="Provider / horizon"
              value={`${bootstrap.summary.model_contract.provider_model} · T+${bootstrap.summary.model_contract.forecast_horizon_hours}h`}
            />
            <Evidence
              label="Model SHA-256"
              value={bootstrap.summary.model_contract.model_sha256}
              mono
            />
            <Evidence
              label="Feature identity SHA-256"
              value={bootstrap.summary.model_contract.feature_list_sha256}
              mono
            />
            <Evidence
              label="Feature count"
              value={String(bootstrap.summary.model_contract.feature_count)}
            />
          </div>
        </div>
        <div className="report-section">
          <div className="panel-head">
            <div>
              <h2 className="panel-title">Scientific metric rules</h2>
              <p className="panel-subtitle">Cohort headline và exploratory scope phân biệt rõ.</p>
            </div>
          </div>
          <div className="evidence-grid">
            <Evidence
              label="Official population"
              value={`${bootstrap.summary.population.n.toLocaleString("en-US")} / ${bootstrap.summary.population.expected_slots.toLocaleString("en-US")} · ${bootstrap.summary.population.formula_scope}`}
            />
            <Evidence
              label="Filtered population"
              value={`${metrics.n.toLocaleString("en-US")} · ${formatUtc(filters.from)} — ${formatUtc(filters.to)} UTC`}
            />
            <Evidence
              label="XGBoost filtered MAE / RMSE"
              value={`${formatNumber(metrics.model.mae)} / ${formatNumber(metrics.model.rmse)} °C`}
            />
            <Evidence
              label="Persistence filtered MAE / RMSE"
              value={`${formatNumber(metrics.persistence.mae)} / ${formatNumber(metrics.persistence.rmse)} °C`}
            />
            <Evidence label="Bias sign" value={bootstrap.summary.science.signed_error} />
            <Evidence label="Improvement sign" value={bootstrap.summary.science.improvement} />
            <Evidence
              label="Reference semantics"
              value={bootstrap.summary.science.reference_semantics}
            />
            <Evidence
              label="Interpretation limit"
              value={bootstrap.summary.science.interpretation_limit}
            />
          </div>
        </div>
        <div className="report-section">
          <div className="panel-head">
            <div>
              <h2 className="panel-title">Integrity & known exceptions</h2>
              <p className="panel-subtitle">
                Checksum exceptions are visible, classified and not edited.
              </p>
            </div>
            <span className="status-pill warning">
              {bootstrap.integrity.passed_count}/{bootstrap.integrity.declared_count} checksums
            </span>
          </div>
          <div className="evidence-grid">
            <Evidence label="Archive SHA-256" value={bootstrap.integrity.archive_sha256} mono />
            <Evidence
              label="Archive files / expanded bytes"
              value={`${bootstrap.integrity.archive_files} files · ${bootstrap.integrity.expanded_bytes.toLocaleString("en-US")} bytes`}
            />
            <Evidence
              label="Parquet vs state reconciliation"
              value={`${bootstrap.integrity.parquet_state_reconciliation.parquet_rows.toLocaleString("en-US")} rows · ${bootstrap.integrity.parquet_state_reconciliation.matching_row_content.toLocaleString("en-US")} row contents matched`}
            />
            <Evidence
              label="Checksums manifest SHA"
              value={bootstrap.integrity.checksums_manifest_sha256}
              mono
            />
          </div>
          <ul className="exception-list">
            {bootstrap.integrity.mismatches.map((entry) => (
              <li key={entry.path}>
                <span className="status-pill warning">KNOWN RUNTIME EXCEPTION</span>
                <code>{entry.path}</code>
                <span>
                  expected {entry.expected_sha256.slice(0, 12)}… · actual{" "}
                  {entry.actual_sha256.slice(0, 12)}…
                </span>
              </li>
            ))}
          </ul>
          <p className="callout-copy">
            Hai mismatch thuộc producer-runtime artifacts; không phải prediction Parquet và không
            được xem như lỗi dự báo. Evidence integrity tổng thể còn ngoại lệ, không được gọi là
            204/204.
          </p>
        </div>
        <div className="report-section">
          <div className="panel-head">
            <div>
              <h2 className="panel-title">Operational disclosure</h2>
              <p className="panel-subtitle">Độ phủ và độ trễ SLO là hai phép đánh giá riêng.</p>
            </div>
          </div>
          <div className="evidence-grid">
            <Evidence label="Evaluation coverage" value="10,584 / 10,584 · 100%" />
            <Evidence label="Issuance SLO ≤ 60s" value="0 / 168 cycles passed" />
            <Evidence
              label="Microbatch updates"
              value={String(bootstrap.summary.operational.microbatch_update_count)}
            />
            <Evidence
              label="Restart / outage count"
              value={`${bootstrap.summary.operational.restart_count} / ${bootstrap.summary.operational.outage_count}`}
            />
            <Evidence
              label="Delayed ERA5"
              value={bootstrap.summary.science.offline_target_semantics}
            />
            <Evidence label="Generated UTC" value={manifest.generated_at_utc} />
          </div>
        </div>
      </section>
      {rowState.error && <InlineError message={rowState.error} />}
      {rowState.loading && <LoadingState label="Đang chuẩn bị các row đã lọc để tải CSV…" />}
      {!rowState.loading && (
        <section className="panel">
          <div className="panel-head">
            <div>
              <h2 className="panel-title">CSV export scope</h2>
              <p className="panel-subtitle">
                CSV giữ missing values trống, dùng UTF-8 BOM và bảo vệ ký tự mở đầu công thức.
              </p>
            </div>
            <span className="status-pill evaluated">
              {rows.length.toLocaleString("en-US")} dòng
            </span>
          </div>
          <div className="scope-list">
            <div>
              <span>UTC range</span>
              <strong>
                {formatUtc(filters.from)} — {formatUtc(filters.to)}
              </strong>
            </div>
            <div>
              <span>Locations</span>
              <strong>
                {filters.locationIds.length || bootstrap.locations.locations.length} / 63
              </strong>
            </div>
            <div>
              <span>Status filter</span>
              <strong>{statusLabels[filters.status]}</strong>
            </div>
            <div>
              <span>CSV columns</span>
              <strong>Identity · UTC · status · pair · latency · provenance</strong>
            </div>
          </div>
        </section>
      )}
    </div>
  );
}

function RowDetail({ row, location }: { row: AnalyticsRow; location: LocationRecord | null }) {
  const entries: Array<[string, string]> = [
    ["Status", row.status],
    ["Logical slot", `${row.location_id} · ${formatUtc(row.target_time)} UTC`],
    ["Location", location ? `${location.name}, ${location.province_name}` : row.location_id],
    [
      "Reference semantics",
      "Open-Meteo ECMWF IFS operational forecast product; not station observation",
    ],
    ["Reference °C", formatNumber(row.reference_c)],
    ["XGBoost prediction °C", formatNumber(row.model_prediction_c)],
    ["Persistence prediction °C", formatNumber(row.persistence_prediction_c)],
    ["XGBoost signed error °C", formatNumber(row.model_error_c, 4)],
    ["Persistence signed error °C", formatNumber(row.persistence_error_c, 4)],
    ["Issuance latency", `${formatNumber(row.issuance_latency_s, 1)} s`],
    ["Lead time", `${formatNumber(row.lead_time_s, 1)} s`],
    ["Feature time UTC", formatUtc(row.feature_time)],
    ["Source retrieval UTC", formatUtc(row.source_retrieved_at)],
    ["Inference UTC", formatUtc(row.inference_time)],
    ["Persisted UTC", formatUtc(row.persisted_at)],
    ["Reference arrival UTC", formatUtc(row.reference_arrival_time)],
    ["Evaluation UTC", formatUtc(row.evaluation_time)],
    ["Provider model", row.provider_model],
    ["Model SHA-256", row.model_sha256],
    ["Feature list SHA-256", row.feature_list_sha256],
    ["Evaluation ID", row.evaluation_id],
    ["Forecast ID", row.forecast_id],
    ["Reference event ID", row.reference_event_id],
  ];
  return (
    <div className="detail-grid">
      {entries.map(([label, value]) => (
        <div className="evidence-item" key={label}>
          <span className="evidence-label">{label}</span>
          <span className={`evidence-value ${value.length > 45 ? "mono" : ""}`}>{value}</span>
        </div>
      ))}
    </div>
  );
}

function MetricCard({
  title,
  value,
  sub,
  icon,
  tone = "blue",
}: {
  title: string;
  value: string;
  sub: string;
  icon: React.ReactNode;
  tone?: "blue" | "teal" | "amber" | "red";
}) {
  return (
    <section className="metric-card">
      <div className="metric-head">
        <span>{title}</span>
        <span className={`metric-icon ${tone}`}>{icon}</span>
      </div>
      <div className="metric-value">{value}</div>
      <div className="metric-sub">{sub}</div>
    </section>
  );
}

function Evidence({
  label,
  value,
  mono = false,
}: {
  label: string;
  value: string;
  mono?: boolean;
}) {
  return (
    <div className="evidence-item">
      <span className="evidence-label">{label}</span>
      <span className={`evidence-value ${mono ? "mono" : ""}`}>{value}</span>
    </div>
  );
}

function PageHeading({
  eyebrow,
  title,
  description,
  actions,
}: {
  eyebrow: string;
  title: string;
  description: string;
  actions?: React.ReactNode;
}) {
  return (
    <div className="page-heading">
      <div>
        <span className="eyebrow">{eyebrow}</span>
        <h1>{title}</h1>
        <p>{description}</p>
      </div>
      {actions && <div className="heading-actions">{actions}</div>}
    </div>
  );
}

function CoverageBar({ value }: { value: number }) {
  return (
    <div className="coverage-bar-wrap">
      <span className="coverage-bar">
        <span style={{ width: `${Math.min(100, Math.max(0, value))}%` }} />
      </span>
      <strong>{formatNumber(value, 0)}%</strong>
    </div>
  );
}

function LoadingState({ label }: { label: string }) {
  return (
    <div className="empty-state loading-state" role="status">
      <span className="empty-icon">
        <RefreshCw className="spin" size={17} />
      </span>
      <p>{label}</p>
    </div>
  );
}

function InlineError({ message }: { message: string }) {
  return (
    <div className="inline-error" role="alert">
      <CircleAlert size={15} />
      <span>Dữ liệu chi tiết chưa khả dụng: {message}</span>
    </div>
  );
}

function EmptyInline({ title, message }: { title: string; message: string }) {
  return (
    <div className="empty-state">
      <span className="empty-icon">
        <Database size={17} />
      </span>
      <h2>{title}</h2>
      <p>{message}</p>
    </div>
  );
}

function AnalyticsUnavailable({
  integrityError,
  loading,
  onRetry,
}: {
  integrityError: boolean;
  loading: boolean;
  onRetry: () => void;
}) {
  if (loading) {
    return (
      <div className="analytics-error-state">
        <div className="empty-state" role="status">
          <span className="empty-icon">
            <RefreshCw className="spin" size={19} />
          </span>
          <h2>Đang nạp evidence lịch sử đã xác minh</h2>
          <p>Đọc package bất biến từ private R2 và kiểm tra checksum trước khi hiển thị.</p>
        </div>
      </div>
    );
  }
  return (
    <div className="analytics-error-state">
      <div className="empty-state">
        <span className="empty-icon">
          <CircleAlert size={19} />
        </span>
        <h2>
          {integrityError
            ? "Analytics package không qua xác minh"
            : "Analytics package chưa khả dụng"}
        </h2>
        <p>
          {integrityError
            ? "Một artifact bị thiếu, sai schema hoặc checksum. Dashboard đóng dữ liệu để tránh hiển thị số không đáng tin cậy."
            : "Không đọc được package cohort chính thức từ private R2. Không thay thế bằng dữ liệu synthetic hoặc pilot."}
        </p>
        <Button onClick={onRetry}>Thử lại</Button>
      </div>
    </div>
  );
}
