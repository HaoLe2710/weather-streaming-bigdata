"use client";

import {
  Activity,
  ArrowDownRight,
  ArrowRight,
  CalendarDays,
  Check,
  ChevronDown,
  CircleAlert,
  CircleHelp,
  Clock3,
  CloudSun,
  Database,
  FileSearch,
  Gauge,
  LoaderCircle,
  MapPin,
  Pause,
  Play,
  Radio,
  RefreshCw,
  ShieldCheck,
  Thermometer,
} from "lucide-react";
import type { ComponentType, CSSProperties } from "react";
import { useCallback, useEffect, useMemo, useRef, useState } from "react";
import { VietnamMap } from "@/components/vietnam-map";
import type { WeatherStreamChartRequest } from "@/components/weatherstream-charts";
import { formatNumber } from "@/lib/analytics";
import {
  type AnalyticsBootstrap,
  AnalyticsBootstrapSchema,
  type AnalyticsRow,
  type LocationRecord,
} from "@/lib/analytics-schema";
import {
  type LiveWeatherObservability,
  LiveWeatherObservabilitySchema,
} from "@/lib/live-weather-observability-schema";
import type { LiveWeatherForecast } from "@/lib/live-weather-schema";
import {
  type LiveWeatherV2SummaryResponse,
  LiveWeatherV2SummaryResponseSchema,
  type LiveWeatherV2TimelineResponse,
  LiveWeatherV2TimelineResponseSchema,
} from "@/lib/live-weather-v2-schema";
import {
  joinLocationsToProvinceFeatures,
  MAP_GEOJSON_SHA256,
  MAP_SOURCE_ARCHIVE_SHA256,
  type ProvinceCrosswalk,
  ProvinceCrosswalkSchema,
  type ProvinceFeatureCollection,
  ProvinceFeatureCollectionSchema,
  type ProvinceMapLocation,
} from "@/lib/province-map";
import {
  type PublicMonitoringSummary,
  PublicMonitoringSummarySchema,
} from "@/lib/public-monitoring-schema";
import { useAnalyticsRows } from "@/lib/use-analytics-rows";

const HISTORICAL_START_UTC = "2026-10-10T12:00:00Z";
const HISTORICAL_END_UTC = "2026-10-17T11:00:00Z";
const DEFERRED_CHART_LOAD_TIMEOUT_MS = 20_000;
const LIVE_WEATHER_REQUEST_TIMEOUT_MS = 15_000;

type PrimaryTab = "history" | "realtime" | "monitoring";
type LoadState = "loading" | "ready" | "unavailable";
type MapAssets = { collection: ProvinceFeatureCollection; crosswalk: ProvinceCrosswalk };

const tabs: Array<{ id: PrimaryTab; label: string; icon: typeof Clock3 }> = [
  { id: "history", label: "168 giờ", icon: Clock3 },
  { id: "realtime", label: "Realtime", icon: Radio },
  { id: "monitoring", label: "Giám sát hệ thống", icon: Activity },
];

function formatDateTime(value: string | null | undefined, timeZone: string): string {
  if (!value) return "Chưa có bằng chứng";
  const date = new Date(value);
  if (!Number.isFinite(date.getTime())) return "Thời điểm không hợp lệ";
  return new Intl.DateTimeFormat("vi-VN", {
    dateStyle: "medium",
    timeStyle: "short",
    hour12: false,
    timeZone,
  }).format(date);
}

function formatUtcAndVietnam(value: string | null | undefined): string {
  if (!value) return "Chưa có bằng chứng thời gian";
  return `${formatDateTime(value, "UTC")} UTC · ${formatDateTime(value, "Asia/Ho_Chi_Minh")} ICT`;
}

function formatAge(seconds: number | null | undefined): string {
  if (seconds === null || seconds === undefined || !Number.isFinite(seconds)) {
    return "Chưa có bằng chứng";
  }
  if (seconds < 60) return `${Math.floor(seconds)} giây`;
  if (seconds < 3_600) return `${Math.floor(seconds / 60)} phút`;
  return `${(seconds / 3_600).toFixed(1)} giờ`;
}

function vietnamDateKey(value: string): string {
  const parts = new Intl.DateTimeFormat("en-CA", {
    day: "2-digit",
    month: "2-digit",
    year: "numeric",
    timeZone: "Asia/Ho_Chi_Minh",
  }).formatToParts(new Date(value));
  const byType = new Map(parts.map((part) => [part.type, part.value]));
  return `${byType.get("year")}-${byType.get("month")}-${byType.get("day")}`;
}

function vietnamDateLabel(key: string): string {
  const [year, month, day] = key.split("-");
  return `${day}/${month}/${year}`;
}

function formatTemperature(value: number | null | undefined): string {
  return typeof value === "number" && Number.isFinite(value) ? `${value.toFixed(1)} °C` : "—";
}

function formatPercent(value: number | null | undefined): string {
  return typeof value === "number" && Number.isFinite(value) ? `${value.toFixed(1)}%` : "—";
}

function epoch(value: string | null | undefined): number | null {
  if (!value) return null;
  const parsed = Date.parse(value);
  return Number.isFinite(parsed) ? parsed : null;
}

function statusLabel(value: string | null | undefined): string {
  const labels: Record<string, string> = {
    AVAILABLE: "Có telemetry",
    CURRENT: "Đang đồng bộ",
    DEGRADED: "Có dấu hiệu suy giảm",
    DELIVERY_LAGGING: "Phát hành đang chậm",
    EMPTY: "Snapshot hợp lệ nhưng rỗng",
    FAIL: "Không đạt",
    FRESH: "Trong ngưỡng hiện hành",
    HEALTHY: "Hoạt động theo telemetry",
    INTEGRITY_ERROR: "Không qua kiểm tra toàn vẹn",
    PASS: "Đã kiểm tra",
    SNAPSHOT_STALE: "Snapshot cũ",
    SOURCE_STALE: "Nguồn cập nhật chậm",
    STALE: "Dữ liệu đang chậm cập nhật",
    UNKNOWN: "Chưa đủ bằng chứng",
    UNAVAILABLE: "Không khả dụng",
  };
  return value ? (labels[value] ?? "Chưa đủ bằng chứng") : "Chưa đủ bằng chứng";
}

function toneFor(value: string | null | undefined): string {
  if (["FRESH", "CURRENT", "HEALTHY", "PASS", "AVAILABLE"].includes(value ?? "")) {
    return "good";
  }
  if (
    ["STALE", "SOURCE_STALE", "SNAPSHOT_STALE", "DEGRADED", "DELIVERY_LAGGING"].includes(
      value ?? "",
    )
  ) {
    return "caution";
  }
  if (["UNAVAILABLE", "EMPTY", "FAIL", "INTEGRITY_ERROR"].includes(value ?? "")) {
    return "bad";
  }
  return "unknown";
}

function friendlyReason(code: string | null | undefined): string {
  if (!code) return "Nguồn chưa cung cấp chẩn đoán cụ thể.";
  const reasons: Record<string, string> = {
    COMPLETENESS_NOT_PROVABLE_FROM_CURRENT_TELEMETRY:
      "Telemetry chưa đủ để xác nhận đủ địa điểm trong chu kỳ gần nhất.",
    DELIVERY_LAGGING: "Bản Delta quan sát được mới hơn snapshot đã phát hành.",
    INCOMPLETE_LOCATION_SLOT_BATCH: "Chu kỳ gần nhất chưa chứng minh đủ 63 địa điểm.",
    INFERENCE_BATCH_DEGRADED: "Lượt xử lý dự báo gần nhất có dấu hiệu suy giảm.",
    INFERENCE_BATCH_HAS_NO_SOURCE_ROWS: "Batch mới nhất chưa cho thấy có dữ liệu đầu vào.",
    INFERENCE_BATCH_MISSING: "Chưa có telemetry inference đủ mới để xác nhận hoạt động.",
    INTEGRITY_FAILURE: "Dữ liệu không qua kiểm tra toàn vẹn.",
    LATEST_PUBLISHER_ATTEMPT_FAILED: "Lượt phát hành gần nhất có lỗi.",
    MONITORING_SOURCE_UNAVAILABLE: "Không đọc được status sidecar để xác nhận pipeline.",
    PRODUCER_CYCLE_FAILED: "Chu kỳ thu thập gần nhất có lỗi.",
    PRODUCER_TELEMETRY_MISSING: "Chưa có telemetry producer gần đây.",
    PROVIDER_POLL_NOT_OBSERVED: "Chưa có bằng chứng về lượt gọi nguồn thời tiết.",
    PUBLISHER_ATTEMPT_FAILED: "Lượt publisher gần nhất có lỗi.",
    SAFE_HOUR_ALREADY_CACHED: "Producer đang chờ giờ an toàn tiếp theo; chưa cần gọi lại provider.",
    SNAPSHOT_AGE_EXCEEDS_THRESHOLD: "Snapshot vượt ngưỡng tuổi hiện hành.",
    SNAPSHOT_INTEGRITY_FAILURE: "Snapshot không qua xác minh checksum hoặc schema.",
    SOURCE_AGE_EXCEEDS_THRESHOLD: "Dữ liệu nguồn vượt ngưỡng tuổi hiện hành.",
    STATUS_NOT_PUBLISHED: "Chưa có status heartbeat được phát hành.",
    STATUS_REPORTING_EXPIRED: "Status heartbeat đã quá TTL; trạng thái hiện tại là chưa xác định.",
    TELEMETRY_EXPIRED: "Telemetry thành phần đã quá thời hạn quan sát.",
    TELEMETRY_MISSING: "Nguồn không cung cấp telemetry cần thiết.",
  };
  return reasons[code] ?? "Nguồn có ghi nhận chẩn đoán; xem mã trong thông tin kỹ thuật.";
}

async function readJsonResponse<T>(
  response: Response,
  schema: { parse: (value: unknown) => T },
): Promise<T> {
  const body: unknown = await response.json();
  return schema.parse(body);
}

async function fetchMapAssets(): Promise<MapAssets> {
  const [featureResponse, crosswalkResponse] = await Promise.all([
    fetch("/maps/vietnam-provinces-63-pre-2025.geojson", { cache: "force-cache" }),
    fetch("/maps/vietnam-province-crosswalk-63.json", { cache: "force-cache" }),
  ]);
  if (!featureResponse.ok || !crosswalkResponse.ok) throw new Error("MAP_ASSET_UNAVAILABLE");
  const [bytes, rawCrosswalk] = await Promise.all([
    featureResponse.arrayBuffer(),
    crosswalkResponse.json() as Promise<unknown>,
  ]);
  const digest = await globalThis.crypto.subtle.digest("SHA-256", bytes);
  const actualHash = Array.from(new Uint8Array(digest), (value) =>
    value.toString(16).padStart(2, "0"),
  ).join("");
  if (actualHash !== MAP_GEOJSON_SHA256) throw new Error("MAP_ASSET_INTEGRITY_FAILURE");
  const rawCollection: unknown = JSON.parse(new TextDecoder().decode(bytes));
  return {
    collection: ProvinceFeatureCollectionSchema.parse(rawCollection),
    crosswalk: ProvinceCrosswalkSchema.parse(rawCrosswalk),
  };
}

function useProvinceMap(locations: LocationRecord[] | undefined) {
  const [assets, setAssets] = useState<MapAssets | null>(null);
  const [assetState, setAssetState] = useState<LoadState>("loading");

  useEffect(() => {
    let active = true;
    void fetchMapAssets()
      .then((loaded) => {
        if (!active) return;
        setAssets(loaded);
        setAssetState("ready");
      })
      .catch(() => {
        if (!active) return;
        setAssets(null);
        setAssetState("unavailable");
      });
    return () => {
      active = false;
    };
  }, []);

  return useMemo(() => {
    if (assetState !== "ready" || !assets || !locations) {
      return {
        state: assetState === "unavailable" ? "unavailable" : "loading",
        entries: [],
      } as const;
    }
    try {
      const entries = joinLocationsToProvinceFeatures(
        locations,
        assets.collection,
        assets.crosswalk,
      );
      return { state: "ready", entries } as const;
    } catch {
      return { state: "unavailable", entries: [] } as const;
    }
  }, [assetState, assets, locations]);
}

function DataChip({ value, label }: { value: string; label: string }) {
  return <span className={`ws-state-chip ${toneFor(value)}`}>{label}</span>;
}

function DeferredWeatherChart({ request }: { request: WeatherStreamChartRequest }) {
  const containerRef = useRef<HTMLDivElement>(null);
  const [visible, setVisible] = useState(false);
  const [Chart, setChart] = useState<ComponentType<WeatherStreamChartRequest> | null>(null);
  const [loadFailed, setLoadFailed] = useState(false);

  useEffect(() => {
    const container = containerRef.current;
    if (!container) return;
    if (!("IntersectionObserver" in window)) {
      setVisible(true);
      return;
    }
    const observer = new IntersectionObserver(
      ([entry]) => {
        if (!entry?.isIntersecting) return;
        setVisible(true);
        observer.disconnect();
      },
      { rootMargin: "180px 0px" },
    );
    observer.observe(container);
    return () => observer.disconnect();
  }, []);

  useEffect(() => {
    if (!visible || Chart || loadFailed) return;
    let active = true;
    void import("@/components/weatherstream-charts")
      .then((module) => {
        if (active) setChart(() => module.WeatherStreamChart);
      })
      .catch(() => {
        if (active) setLoadFailed(true);
      });
    return () => {
      active = false;
    };
  }, [Chart, loadFailed, visible]);

  useEffect(() => {
    if (!visible || Chart || loadFailed) return;
    const timeout = window.setTimeout(() => setLoadFailed(true), DEFERRED_CHART_LOAD_TIMEOUT_MS);
    return () => window.clearTimeout(timeout);
  }, [Chart, loadFailed, visible]);

  return (
    <div className="ws-deferred-chart" ref={containerRef}>
      {Chart ? (
        <Chart {...request} />
      ) : loadFailed ? (
        <div className="ws-chart-empty" role="status">
          <CircleAlert size={18} /> Không tải được thành phần biểu đồ.
        </div>
      ) : (
        <div className="ws-chart-empty ws-chart-pending" role="status">
          <LoaderCircle className="ws-spin" size={18} /> Đang chuẩn bị biểu đồ…
        </div>
      )}
    </div>
  );
}

function HistoricalExperience({
  bootstrap,
  rows,
  rowsLoading,
  rowsError,
  mapState,
  mapLocations,
  selectedLocationId,
  onSelectLocation,
  hourIndex,
  onHourChange,
  reducedMotion,
  isPlaying,
  onTogglePlay,
}: {
  bootstrap: AnalyticsBootstrap | null;
  rows: AnalyticsRow[];
  rowsLoading: boolean;
  rowsError: string | null;
  mapState: LoadState;
  mapLocations: ProvinceMapLocation[];
  selectedLocationId: string;
  onSelectLocation: (locationId: string) => void;
  hourIndex: number;
  onHourChange: (index: number) => void;
  reducedMotion: boolean;
  isPlaying: boolean;
  onTogglePlay: () => void;
}) {
  const targetTimes = bootstrap?.locations.target_times ?? [];
  const targetTime = targetTimes[hourIndex] ?? null;
  const targetDates = [...new Set(targetTimes.map(vietnamDateKey))];
  const dayBoundaries = targetDates.map((date) => ({
    date,
    index: targetTimes.findIndex((time) => vietnamDateKey(time) === date),
  }));
  const selectedDate = targetTime ? vietnamDateKey(targetTime) : "";
  const targetTimestamp = epoch(targetTime);
  const rowsAtHour = useMemo(
    () =>
      targetTimestamp === null
        ? []
        : rows.filter((row) => Date.parse(row.target_time) === targetTimestamp),
    [rows, targetTimestamp],
  );
  const validRowsAtHour = rowsAtHour.filter(
    (row) => row.status === "EVALUATED" && Number.isFinite(row.model_prediction_c),
  );
  const values = useMemo(
    () => new Map(validRowsAtHour.map((row) => [row.location_id, row.model_prediction_c])),
    [validRowsAtHour],
  );
  const selectedRow = validRowsAtHour.find((row) => row.location_id === selectedLocationId) ?? null;
  const selectedLocation = mapLocations.find(
    (entry) => entry.location.location_id === selectedLocationId,
  )?.location;
  const selectedHistory = useMemo(
    () =>
      rows
        .filter((row) => row.location_id === selectedLocationId && row.status === "EVALUATED")
        .sort((left, right) => Date.parse(left.target_time) - Date.parse(right.target_time)),
    [rows, selectedLocationId],
  );
  const summary = bootstrap?.summary;
  const evaluated = summary?.population.status_counts.EVALUATED ?? summary?.metrics.n;
  const expected = summary?.cohort.expected_slots;
  const mae = summary?.metrics.model.mae_c ?? null;
  const persistenceMae = summary?.metrics.persistence.mae_c ?? null;
  const improvement = summary?.metrics.improvement.mae_pct ?? null;
  const rowValue = (value: number | null | undefined) => {
    if (rowsLoading) return "Đang nạp…";
    if (rowsError) return "Không khả dụng";
    if (!selectedRow) return "Không có kết quả";
    return typeof value === "number" && Number.isFinite(value)
      ? formatTemperature(value)
      : "Chưa có giá trị";
  };
  const timelineProgress =
    targetTimes.length > 1 ? (hourIndex / (targetTimes.length - 1)) * 100 : 0;
  const timelineValueText = targetTime
    ? `${formatDateTime(targetTime, "Asia/Ho_Chi_Minh")} giờ ICT, mốc ${hourIndex + 1} trên ${targetTimes.length}`
    : "Đang nạp timeline lịch sử";

  return (
    <section
      className="ws-tab-panel ws-tab-panel--history"
      role="tabpanel"
      id="panel-history"
      aria-labelledby="tab-history"
    >
      <div className="ws-page-intro">
        <div>
          <span className="ws-kicker">KẾT QUẢ LỊCH SỬ · 10–17 THÁNG 10, 2026</span>
          <h1>Khám phá 168 giờ đã đánh giá</h1>
          <p>Kết quả thật trong quá khứ tại 63 địa điểm, không phải dự báo cho 168 giờ sắp tới.</p>
        </div>
        <span className="ws-period-stamp">
          <CalendarDays size={16} /> 10–17/10/2026 · UTC
        </span>
      </div>
      {bootstrap === null && rowsLoading && (
        <div className="ws-inline-state" role="status">
          <LoaderCircle className="ws-spin" size={18} />
          <span>Đang đọc gói analytics đã xác minh…</span>
        </div>
      )}
      {bootstrap === null && !rowsLoading && rowsError && (
        <div className="ws-inline-state is-error" role="alert">
          <CircleAlert size={18} /> <span>Không đọc được gói phân tích đã xác minh.</span>
        </div>
      )}

      <div className="ws-map-layout">
        {mapState === "ready" ? (
          <VietnamMap
            locations={mapLocations}
            valueByLocation={values}
            selectedLocationId={selectedLocationId}
            onSelectLocation={onSelectLocation}
            valueLabel="Dự báo ở giờ đã chọn"
          />
        ) : (
          <MapState state={mapState} />
        )}
        <aside className="ws-selected-card" aria-labelledby="ws-selected-title">
          <div className="ws-selected-topline">
            <span className="ws-location-pin">
              <Thermometer size={18} />
            </span>
            <span className="ws-kicker">ĐIỂM NGHIÊN CỨU ĐANG CHỌN</span>
          </div>
          <h2 id="ws-selected-title">{selectedLocation?.province_name ?? "Chưa chọn địa điểm"}</h2>
          <p className="ws-location-name">{selectedLocation?.name ?? "Bản đồ chưa sẵn sàng"}</p>
          <div className="ws-selected-temperature" aria-live="polite">
            <span>Dự báo XGBoost</span>
            <strong aria-busy={rowsLoading}>{rowValue(selectedRow?.model_prediction_c)}</strong>
          </div>
          <div className="ws-selected-facts">
            <div>
              <span>Thời điểm mục tiêu</span>
              <strong>{targetTime ? formatUtcAndVietnam(targetTime) : "Đang nạp timeline"}</strong>
            </div>
            <div>
              <span>Giá trị dùng để đối chiếu · ECMWF IFS</span>
              <strong>{rowValue(selectedRow?.reference_c)}</strong>
            </div>
            <div>
              <span>Chênh lệch XGBoost</span>
              <strong>{rowValue(selectedRow?.model_error_c)}</strong>
            </div>
            <div>
              <span>Sai số tuyệt đối</span>
              <strong>{rowValue(selectedRow?.model_abs_error_c)}</strong>
            </div>
          </div>
          <p className="ws-science-note">
            Reference là dự báo vận hành của nhà cung cấp ECMWF IFS, không phải số đo tại trạm khí
            tượng. Sai số tuyệt đối càng gần 0 °C thì dự báo càng sát reference.
          </p>
          {rowsLoading && (
            <p className="ws-subtle-line">
              <LoaderCircle className="ws-spin" size={14} /> Đang đọc các giờ đã xác minh…
            </p>
          )}
          {!rowsLoading && rowsError && (
            <p className="ws-subtle-line is-error">Chưa đọc được chi tiết theo giờ.</p>
          )}
          {!rowsLoading && !rowsError && !selectedRow && (
            <p className="ws-subtle-line">Không có dòng EVALUATED cho địa điểm và giờ này.</p>
          )}
          <p className="ws-selected-hint">
            <Check size={14} /> Màu trên bản đồ lấy từ dự báo tại điểm đại diện.
          </p>
        </aside>
      </div>

      <section className="ws-timeline" aria-label="Dòng thời gian lịch sử 168 giờ">
        <div className="ws-timeline-heading">
          <div>
            <span className="ws-kicker">DÒNG THỜI GIAN</span>
            <h2>168 giờ dữ liệu đã đánh giá</h2>
          </div>
          <div className="ws-timeline-controls">
            <label className="ws-date-jump">
              <span>Nhảy tới ngày</span>
              <select
                aria-label="Chọn ngày lịch sử"
                value={selectedDate}
                disabled={targetDates.length === 0}
                onChange={(event) => {
                  const nextIndex = targetTimes.findIndex(
                    (time) => vietnamDateKey(time) === event.currentTarget.value,
                  );
                  if (nextIndex >= 0) onHourChange(nextIndex);
                }}
              >
                {targetDates.map((date) => (
                  <option value={date} key={date}>
                    {vietnamDateLabel(date)}
                  </option>
                ))}
              </select>
            </label>
            <div className="ws-timeline-time">
              <strong>
                {targetTime ? formatDateTime(targetTime, "Asia/Ho_Chi_Minh") : "Đang nạp"} ICT
              </strong>
              <span>
                {targetTime ? formatDateTime(targetTime, "UTC") : "Chưa có mốc UTC"} · giờ{" "}
                {hourIndex + 1} / {targetTimes.length}
              </span>
            </div>
          </div>
        </div>
        <div className="ws-range-row">
          <button
            type="button"
            className="ws-icon-button"
            aria-label="Giờ trước"
            disabled={hourIndex <= 0}
            onClick={() => onHourChange(Math.max(0, hourIndex - 1))}
          >
            <ArrowDownRight size={16} className="ws-previous-icon" />
          </button>
          <div className="ws-range-control">
            <input
              type="range"
              min={0}
              max={Math.max(targetTimes.length - 1, 0)}
              value={Math.min(hourIndex, Math.max(targetTimes.length - 1, 0))}
              disabled={targetTimes.length !== 168}
              aria-label="Giờ lịch sử"
              aria-valuetext={timelineValueText}
              style={{ "--ws-timeline-progress": `${timelineProgress}%` } as CSSProperties}
              onChange={(event) => onHourChange(Number(event.currentTarget.value))}
            />
            <div className="ws-timeline-days" aria-hidden="true">
              {dayBoundaries.map(({ date, index }, dayIndex) => {
                const dayPosition =
                  targetTimes.length > 1 ? (index / (targetTimes.length - 1)) * 100 : 0;
                const [year, month, day] = date.split("-");
                const visibleLabel =
                  dayIndex === 0 || dayIndex === dayBoundaries.length - 1 || dayIndex % 2 === 0;
                return (
                  <span
                    key={date}
                    className={index <= hourIndex ? "is-reached" : ""}
                    style={{ left: `${dayPosition}%` }}
                    title={vietnamDateLabel(date)}
                  >
                    <i />
                    {visibleLabel && <small>{`${day}/${month}`}</small>}
                    <span className="ws-sr-only">{`${day}/${month}/${year}`}</span>
                  </span>
                );
              })}
            </div>
          </div>
          <button
            type="button"
            className="ws-icon-button"
            aria-label="Giờ tiếp theo"
            disabled={hourIndex >= targetTimes.length - 1}
            onClick={() => onHourChange(Math.min(targetTimes.length - 1, hourIndex + 1))}
          >
            <ArrowRight size={16} />
          </button>
          <button
            type="button"
            className="ws-play-button"
            onClick={onTogglePlay}
            aria-pressed={isPlaying}
            title={reducedMotion ? "Tự chạy đã tắt theo cài đặt giảm chuyển động" : undefined}
            disabled={targetTimes.length !== 168 || reducedMotion}
          >
            {isPlaying ? <Pause size={15} /> : <Play size={15} />}
            {isPlaying ? "Tạm dừng" : "Phát theo giờ"}
          </button>
        </div>
      </section>

      <section className="ws-history-proof" aria-label="Kết quả cohort đã xác minh">
        <div className="ws-history-proof-lead">
          <span className="ws-kicker">MỨC CẢI THIỆN MAE</span>
          <strong>{formatPercent(improvement)}</strong>
          <p>XGBoost so với baseline Persistence trên population đã đánh giá.</p>
        </div>
        <div className="ws-history-proof-stat">
          <span>Kết quả đã đánh giá</span>
          <strong>
            {formatNumber(evaluated, 0)} / {formatNumber(expected, 0)}
          </strong>
          <small>
            {bootstrap ? "Đối chiếu với manifest đã xác minh" : "Đang xác minh manifest"}
          </small>
        </div>
        <div className="ws-history-proof-stat">
          <span>MAE XGBoost</span>
          <strong>{formatTemperature(mae)}</strong>
          <small>Trên các dòng EVALUATED</small>
        </div>
        <div className="ws-history-proof-stat">
          <span>MAE Persistence</span>
          <strong>{formatTemperature(persistenceMae)}</strong>
          <small>Baseline cùng cohort</small>
        </div>
      </section>

      <section className="ws-chart-section" aria-label="Diễn biến theo địa điểm đã chọn">
        {selectedHistory.length > 0 ? (
          <DeferredWeatherChart
            request={{
              kind: "history-timeline",
              rows: selectedHistory,
              locationName: selectedLocation?.province_name ?? "địa điểm đã chọn",
            }}
          />
        ) : (
          <div className="ws-chart-empty" role="status">
            {rowsLoading ? (
              <LoaderCircle className="ws-spin" size={18} />
            ) : (
              <CircleHelp size={18} />
            )}
            <span>
              {rowsLoading
                ? "Đang nạp dữ liệu biểu đồ đã xác minh…"
                : "Chưa có chuỗi giờ hợp lệ cho địa điểm đang chọn."}
            </span>
          </div>
        )}
      </section>

      <details className="ws-model-details">
        <summary>So sánh độ chính xác theo giờ và địa điểm</summary>
        <p>
          Chỉ dùng các dòng EVALUATED trong cohort lịch sử. MAE càng thấp, sai số tuyệt đối trung
          bình càng nhỏ.
        </p>
        {rowsLoading ? (
          <div className="ws-chart-empty" role="status">
            <LoaderCircle className="ws-spin" size={18} /> Đang đọc các kết quả đã xác minh…
          </div>
        ) : rowsError ? (
          <div className="ws-chart-empty" role="status">
            Không thể đọc phần so sánh mô hình từ package đã xác minh.
          </div>
        ) : (
          <div className="ws-comparison-grid">
            <DeferredWeatherChart request={{ kind: "history-hourly", rows }} />
            <DeferredWeatherChart
              request={{
                kind: "history-locations",
                rows,
                locations: bootstrap?.locations.locations ?? [],
              }}
            />
          </div>
        )}
      </details>
    </section>
  );
}

function MapState({ state }: { state: LoadState }) {
  return (
    <div className="ws-map-card ws-map-unavailable" role="status">
      {state === "loading" ? (
        <LoaderCircle className="ws-spin" size={22} />
      ) : (
        <CircleAlert size={22} />
      )}
      <strong>
        {state === "loading"
          ? "Đang nạp địa giới đã xác minh…"
          : "Không thể xác minh dữ liệu bản đồ"}
      </strong>
      <span>
        {state === "loading"
          ? "Bản đồ chỉ hiển thị sau khi kiểm tra checksum và đối chiếu đủ 63 vị trí."
          : "Không dùng hình thay thế hoặc ghép địa điểm không chắc chắn."}
      </span>
    </div>
  );
}

function latestForecastsByLocation(
  forecasts: LiveWeatherForecast[],
  knownLocationIds: Set<string>,
): { latest: Map<string, LiveWeatherForecast>; unmatched: number } {
  const latest = new Map<string, LiveWeatherForecast>();
  let unmatched = 0;
  for (const forecast of forecasts) {
    if (!knownLocationIds.has(forecast.location_id)) {
      unmatched += 1;
      continue;
    }
    const current = latest.get(forecast.location_id);
    if (
      !current ||
      Date.parse(forecast.forecast_persisted_at_utc) > Date.parse(current.forecast_persisted_at_utc)
    ) {
      latest.set(forecast.location_id, forecast);
    }
  }
  return { latest, unmatched };
}

function LiveExperience({
  envelope,
  diagnostics,
  loadState,
  mapState,
  mapLocations,
  selectedLocationId,
  onSelectLocation,
  onRefresh,
  refreshing,
  now,
}: {
  envelope: LiveWeatherV2SummaryResponse | null;
  diagnostics: LiveWeatherObservability | null;
  loadState: LoadState;
  mapState: LoadState;
  mapLocations: ProvinceMapLocation[];
  selectedLocationId: string;
  onSelectLocation: (locationId: string) => void;
  onRefresh: () => void;
  refreshing: boolean;
  now: number;
}) {
  const summary = envelope?.state !== "UNAVAILABLE" ? (envelope?.summary ?? null) : null;
  const snapshot =
    summary && envelope?.snapshot
      ? {
          snapshot_id: envelope.snapshot.snapshot_id,
          run_id: summary.run_id,
          snapshot_exported_at_utc: envelope.snapshot.snapshot_exported_at_utc,
          delta_table_version: envelope.snapshot.delta_table_version,
          delta_commit_at_utc: envelope.snapshot.delta_commit_at_utc,
          record_count: envelope.snapshot.historical_forecast_count,
          latest_source_timestamp_utc: summary.freshness.latest_source_timestamp_utc,
          latest_source_retrieved_at_utc: summary.freshness.latest_source_retrieved_at_utc,
          forecasts: summary.latest_cycle.forecasts,
        }
      : null;
  const [timelinePage, setTimelinePage] = useState<LiveWeatherV2TimelineResponse | null>(null);
  const [timelineRows, setTimelineRows] = useState<LiveWeatherForecast[]>([]);
  const [timelineLoading, setTimelineLoading] = useState(false);
  const [timelineLoadingOlder, setTimelineLoadingOlder] = useState(false);
  const [timelineError, setTimelineError] = useState(false);
  const [timelineRetry, setTimelineRetry] = useState(0);
  const timelineSequenceRef = useRef(0);
  const timelineLocationRef = useRef(selectedLocationId);
  const timelineSnapshotRef = useRef(snapshot?.snapshot_id ?? "");
  timelineLocationRef.current = selectedLocationId;
  timelineSnapshotRef.current = snapshot?.snapshot_id ?? "";
  const knownLocationIds = useMemo(
    () => new Set(mapLocations.map((entry) => entry.location.location_id)),
    [mapLocations],
  );
  const { latest, unmatched } = useMemo(
    () => latestForecastsByLocation(snapshot?.forecasts ?? [], knownLocationIds),
    [knownLocationIds, snapshot?.forecasts],
  );
  const values = useMemo(
    () =>
      new Map(
        [...latest].map(([locationId, forecast]) => [
          locationId,
          forecast.prediction_temperature_c,
        ]),
      ),
    [latest],
  );
  const selectedLocation = mapLocations.find(
    (entry) => entry.location.location_id === selectedLocationId,
  )?.location;
  const selectedForecast = latest.get(selectedLocationId) ?? null;
  const selectedHistory = useMemo(
    () =>
      timelineRows
        .filter((forecast) => forecast.location_id === selectedLocationId)
        .sort(
          (left, right) => Date.parse(left.target_time_utc) - Date.parse(right.target_time_utc),
        ),
    [selectedLocationId, timelineRows],
  );
  const remaining = selectedForecast
    ? Math.floor((Date.parse(selectedForecast.target_time_utc) - now) / 60_000)
    : null;
  const targetTimeLabel =
    remaining === null
      ? "Chưa có target"
      : remaining < 0
        ? `Mục tiêu đã qua ${Math.abs(remaining)} phút`
        : remaining === 0
          ? "Đến thời điểm mục tiêu"
          : `Còn ${remaining} phút đến target`;

  const mainState = envelope?.state ?? (loadState === "unavailable" ? "UNAVAILABLE" : "UNKNOWN");
  const locationsWithForecast = latest.size;

  // biome-ignore lint/correctness/useExhaustiveDependencies: retry state intentionally re-runs this fetch effect.
  useEffect(() => {
    if (!snapshot?.snapshot_id || !selectedLocationId || loadState !== "ready") {
      setTimelinePage(null);
      setTimelineRows([]);
      setTimelineLoading(false);
      setTimelineError(false);
      return;
    }
    const sequence = ++timelineSequenceRef.current;
    const controller = new AbortController();
    const snapshotId = snapshot.snapshot_id;
    setTimelinePage(null);
    setTimelineRows([]);
    setTimelineLoading(true);
    setTimelineError(false);
    const params = new URLSearchParams({ location_id: selectedLocationId });
    void fetch(`/api/live-weather/bounded/timeline?${params}`, {
      cache: "no-store",
      headers: { Accept: "application/json" },
      signal: controller.signal,
    })
      .then(async (response) => {
        if (!response.ok) throw new Error("LIVE_TIMELINE_UNAVAILABLE");
        return LiveWeatherV2TimelineResponseSchema.parse(await response.json());
      })
      .then((page) => {
        if (
          sequence !== timelineSequenceRef.current ||
          timelineLocationRef.current !== selectedLocationId ||
          timelineSnapshotRef.current !== snapshotId
        )
          return;
        setTimelinePage(page);
        setTimelineRows(page.forecasts);
      })
      .catch(() => {
        if (!controller.signal.aborted && sequence === timelineSequenceRef.current)
          setTimelineError(true);
      })
      .finally(() => {
        if (sequence === timelineSequenceRef.current) setTimelineLoading(false);
      });
    return () => controller.abort();
  }, [loadState, selectedLocationId, snapshot?.snapshot_id, timelineRetry]);

  const loadOlderTimeline = useCallback(async () => {
    if (!timelinePage?.next_cursor || timelineLoadingOlder) return;
    const sequence = timelineSequenceRef.current;
    const locationId = selectedLocationId;
    const snapshotId = timelinePage.snapshot_id;
    setTimelineLoadingOlder(true);
    setTimelineError(false);
    try {
      const params = new URLSearchParams({
        location_id: locationId,
        cursor: timelinePage.next_cursor,
      });
      const response = await fetch(`/api/live-weather/bounded/timeline?${params}`, {
        cache: "no-store",
      });
      if (!response.ok) throw new Error("LIVE_TIMELINE_OLDER_UNAVAILABLE");
      const page = LiveWeatherV2TimelineResponseSchema.parse(await response.json());
      if (
        sequence !== timelineSequenceRef.current ||
        timelineLocationRef.current !== locationId ||
        timelineSnapshotRef.current !== snapshotId
      )
        return;
      setTimelineRows((current) => {
        const ids = new Set(current.map((forecast) => forecast.forecast_id));
        return [...page.forecasts.filter((forecast) => !ids.has(forecast.forecast_id)), ...current];
      });
      setTimelinePage(page);
    } catch {
      if (
        sequence === timelineSequenceRef.current &&
        timelineLocationRef.current === locationId &&
        timelineSnapshotRef.current === snapshotId
      )
        setTimelineError(true);
    } finally {
      if (sequence === timelineSequenceRef.current) setTimelineLoadingOlder(false);
    }
  }, [selectedLocationId, timelineLoadingOlder, timelinePage]);

  return (
    <section
      className="ws-tab-panel ws-tab-panel--realtime"
      role="tabpanel"
      id="panel-realtime"
      aria-labelledby="tab-realtime"
    >
      <div className="ws-page-intro">
        <div>
          <span className="ws-kicker">DỰ BÁO LIVE ĐÃ XÁC MINH · OPEN-METEO ECMWF IFS</span>
          <h1>Thời tiết mới nhất trên toàn Việt Nam</h1>
          <p>
            Đây là dự báo nhiệt độ T+2h do mô hình tạo ra, không phải phép đo thời tiết hiện tại tại
            trạm.
          </p>
        </div>
        <div className="ws-live-actions">
          <DataChip value={mainState} label={statusLabel(mainState)} />
          <button
            type="button"
            className="ws-outline-button"
            onClick={onRefresh}
            disabled={refreshing}
          >
            <RefreshCw size={15} className={refreshing ? "ws-spin" : ""} /> Làm mới
          </button>
        </div>
      </div>

      {loadState === "loading" && !envelope && (
        <div className="ws-inline-state" role="status">
          <LoaderCircle className="ws-spin" size={18} /> Đang đọc snapshot dự báo đã xác minh…
        </div>
      )}
      {loadState === "unavailable" && !envelope && (
        <div className="ws-alert-banner is-error" role="status">
          <CircleAlert size={18} />
          <div>
            <strong>Không đọc được snapshot live</strong>
            <span>
              Nguồn không phản hồi trong thời gian chờ hoặc trả lỗi. Không có forecast nào được tự
              tạo.
            </span>
          </div>
        </div>
      )}
      {envelope?.state === "UNAVAILABLE" && (
        <div className="ws-alert-banner is-error" role="status">
          <CircleAlert size={18} />
          <div>
            <strong>Chưa có snapshot live khả dụng</strong>
            <span>
              Không thay dữ liệu thiếu bằng dự báo giả. Lý do:{" "}
              {(envelope.reason ?? "không xác định")
                .replaceAll("_", " ")
                .toLocaleLowerCase("vi-VN")}
              .
            </span>
          </div>
        </div>
      )}
      {envelope?.state === "EMPTY" && (
        <div className="ws-alert-banner is-caution" role="status">
          <CircleHelp size={18} />
          <div>
            <strong>Snapshot đã xác minh nhưng chưa có forecast</strong>
            <span>Delta version hiện tại không có bản ghi nhiệt độ để tô lên bản đồ.</span>
          </div>
        </div>
      )}
      {envelope?.state === "STALE" && (
        <div className="ws-alert-banner is-caution" role="status">
          <Clock3 size={18} />
          <div>
            <strong>Dữ liệu đang chậm cập nhật</strong>
            <span>
              Snapshot được giữ nguyên để kiểm tra provenance; trạng thái này không tự kết luận
              pipeline bị dừng.
            </span>
          </div>
        </div>
      )}
      {envelope?.state === "UNKNOWN" && (
        <div className="ws-alert-banner is-unknown" role="status">
          <CircleHelp size={18} />
          <div>
            <strong>Chưa đủ bằng chứng về freshness</strong>
            <span>
              Snapshot đã được kiểm tra integrity nhưng telemetry thời gian không đủ để kết luận dữ
              liệu còn mới.
            </span>
          </div>
        </div>
      )}
      {envelope?.state === "FRESH" && (
        <div className="ws-alert-banner is-good" role="status">
          <ShieldCheck size={18} />
          <div>
            <strong>Dữ liệu đã qua kiểm tra freshness hiện hành</strong>
            <span>
              Freshness không thay thế đánh giá riêng về health của từng thành phần pipeline.
            </span>
          </div>
        </div>
      )}

      {mapState === "ready" ? (
        <div className="ws-map-layout">
          <VietnamMap
            locations={mapLocations}
            valueByLocation={values}
            selectedLocationId={selectedLocationId}
            onSelectLocation={onSelectLocation}
            valueLabel="Dự báo T+2h mới nhất"
          />
          <aside
            className="ws-selected-card ws-live-selected"
            aria-labelledby="ws-live-selected-title"
          >
            <div className="ws-selected-topline">
              <span className="ws-location-pin">
                <Thermometer size={18} />
              </span>
              <span className="ws-kicker">ĐIỂM DỰ BÁO ĐANG CHỌN</span>
            </div>
            <h2 id="ws-live-selected-title">
              {selectedLocation?.province_name ?? "Chưa chọn địa điểm"}
            </h2>
            <p className="ws-location-name">{selectedLocation?.name ?? "Bản đồ chưa sẵn sàng"}</p>
            {selectedForecast ? (
              <>
                <div className="ws-selected-temperature" aria-live="polite">
                  <span>Dự báo nhiệt độ T+2h</span>
                  <strong>{formatTemperature(selectedForecast.prediction_temperature_c)}</strong>
                </div>
                <div className="ws-target-clock">
                  <Clock3 size={16} />
                  <span>{targetTimeLabel}</span>
                </div>
                <div className="ws-selected-facts">
                  <div>
                    <span>Thời điểm mục tiêu</span>
                    <strong>{formatUtcAndVietnam(selectedForecast.target_time_utc)}</strong>
                  </div>
                  <div>
                    <span>Horizon của mô hình</span>
                    <strong>
                      T+2h · lead khi phát hành {formatAge(selectedForecast.forecast_lead_seconds)}
                    </strong>
                  </div>
                  <div>
                    <span>Nguồn quan sát đầu vào</span>
                    <strong>{formatUtcAndVietnam(selectedForecast.source_timestamp_utc)}</strong>
                  </div>
                  <div>
                    <span>Provider nhận lúc</span>
                    <strong>{formatUtcAndVietnam(selectedForecast.source_retrieved_at_utc)}</strong>
                  </div>
                  <div>
                    <span>Inference lúc</span>
                    <strong>{formatUtcAndVietnam(selectedForecast.inference_time_utc)}</strong>
                  </div>
                </div>
                <p className="ws-science-note">
                  Open-Meteo ECMWF IFS là dự báo mô hình provider; đây không phải quan trắc tại
                  trạm.
                </p>
              </>
            ) : (
              <p className="ws-subtle-line">
                Không có forecast đã xác minh cho địa điểm này trong snapshot hiện tại.
              </p>
            )}
            <p className="ws-selected-hint">
              <ShieldCheck size={14} /> Integrity{" "}
              {statusLabel(diagnostics?.integrity.state ?? "UNKNOWN")}
            </p>
          </aside>
        </div>
      ) : (
        <MapState state={mapState} />
      )}

      <section className="ws-live-evidence" aria-label="Bằng chứng snapshot realtime">
        <div className="ws-live-evidence-coverage">
          <span className="ws-kicker">ĐỊA ĐIỂM CÓ FORECAST</span>
          <strong>{locationsWithForecast} / 63</strong>
          <small>
            {snapshot
              ? `${snapshot.record_count} bản ghi đã xác minh`
              : "Chưa có snapshot khả dụng"}
          </small>
        </div>
        <div className="ws-live-evidence-item">
          <span>Nguồn gần nhất · ICT</span>
          <strong>
            {snapshot
              ? formatDateTime(snapshot.latest_source_timestamp_utc, "Asia/Ho_Chi_Minh")
              : "Chưa có bằng chứng"}
          </strong>
          <small>
            Tuổi{" "}
            {formatAge(
              envelope && envelope.state !== "UNAVAILABLE"
                ? (envelope.freshness?.source_age_seconds ?? null)
                : null,
            )}
          </small>
        </div>
        <div className="ws-live-evidence-item">
          <span>Snapshot xuất · ICT</span>
          <strong>
            {snapshot
              ? formatDateTime(snapshot.snapshot_exported_at_utc, "Asia/Ho_Chi_Minh")
              : "Chưa có bằng chứng"}
          </strong>
          <small>
            {snapshot
              ? `${formatDateTime(snapshot.snapshot_exported_at_utc, "UTC")} UTC`
              : "R2 reader"}
          </small>
        </div>
        <div className="ws-live-evidence-item">
          <span>Lần phát hành thành công</span>
          <strong>
            {formatDateTime(
              diagnostics?.delivery.last_successful_delivery_at_utc,
              "Asia/Ho_Chi_Minh",
            )}
          </strong>
          <small>Delivery {statusLabel(diagnostics?.delivery.state)}</small>
        </div>
      </section>

      {unmatched > 0 && (
        <p className="ws-inline-warning" role="status">
          Có {unmatched} bản ghi live không khớp danh mục địa điểm; các bản ghi đó không được gán
          lên bản đồ.
        </p>
      )}
      {timelineLoading && (
        <div className="ws-inline-state" role="status">
          <LoaderCircle className="ws-spin" size={18} /> Đang tải lịch sử cho địa điểm đã chọn…
        </div>
      )}
      {timelineError && (
        <div className="ws-alert-banner is-caution" role="status">
          <CircleAlert size={18} />
          <div>
            <strong>Chưa tải được trang timeline</strong>
            <span>Dữ liệu hiện có vẫn được giữ nguyên; có thể thử tải lại.</span>
            <button
              type="button"
              className="ws-outline-button"
              onClick={() => setTimelineRetry((value) => value + 1)}
            >
              Thử lại timeline
            </button>
          </div>
        </div>
      )}
      {selectedHistory.length > 1 ? (
        <DeferredWeatherChart
          request={{
            kind: "live-timeline",
            forecasts: selectedHistory,
            locationName: selectedLocation?.province_name ?? "địa điểm đã chọn",
          }}
        />
      ) : (
        <div className="ws-chart-empty">
          <Clock3 size={17} />
          <span>
            {timelineLoading
              ? "Đang đọc các target đã xác minh cho địa điểm này."
              : selectedHistory.length === 1
                ? "Chỉ có một target timestamp đã xác minh; chưa đủ điểm để vẽ xu hướng."
                : "Chưa có target timestamp đã xác minh cho địa điểm này."}
          </span>
        </div>
      )}
      {timelinePage && (
        <div className="ws-timeline-more">
          {timelinePage.next_cursor && (
            <button
              type="button"
              className="ws-outline-button"
              onClick={() => void loadOlderTimeline()}
              disabled={timelineLoadingOlder}
            >
              {timelineLoadingOlder ? "Đang tải…" : "Tải các dự báo cũ hơn"}
            </button>
          )}
          <small>
            Đã tải {timelineRows.length} / {timelinePage.historical_record_count} bản ghi của địa
            điểm này
          </small>
        </div>
      )}

      <div className="ws-freshness-strip">
        <div>
          <span>Tuổi nguồn</span>
          <strong>
            {formatAge(
              envelope && envelope.state !== "UNAVAILABLE"
                ? (envelope.freshness?.source_age_seconds ?? null)
                : null,
            )}
          </strong>
        </div>
        <div>
          <span>Tuổi retrieval</span>
          <strong>
            {formatAge(
              envelope && envelope.state !== "UNAVAILABLE"
                ? (envelope.freshness?.source_retrieval_age_seconds ?? null)
                : null,
            )}
          </strong>
        </div>
        <div>
          <span>Tuổi snapshot</span>
          <strong>
            {formatAge(
              envelope && envelope.state !== "UNAVAILABLE"
                ? (envelope.freshness?.snapshot_age_seconds ?? null)
                : null,
            )}
          </strong>
        </div>
        <div>
          <span>Delta commit</span>
          <strong>{formatUtcAndVietnam(snapshot?.delta_commit_at_utc ?? null)}</strong>
        </div>
      </div>
    </section>
  );
}

function MonitoringExperience({
  summary,
  loadState,
  onRefresh,
  refreshing,
  readAt,
}: {
  summary: PublicMonitoringSummary | null;
  loadState: LoadState;
  onRefresh: () => void;
  refreshing: boolean;
  readAt: string | null;
}) {
  const pipeline = summary?.pipeline;
  const stages = [
    {
      title: "Nguồn thời tiết",
      state: pipeline?.producer.provider_status,
      reason: pipeline?.producer.provider_reason_code,
      observedAt: pipeline?.producer.observed_at_utc,
      age: pipeline?.producer.age_seconds,
      icon: CloudSun,
    },
    {
      title: "Thu thập dữ liệu",
      state: pipeline?.producer.state,
      reason: pipeline?.producer.reason_code,
      observedAt: pipeline?.producer.observed_at_utc,
      age: pipeline?.producer.age_seconds,
      icon: Radio,
    },
    {
      title: "Xử lý & dự báo",
      state: pipeline?.inference.state,
      reason: pipeline?.inference.reason_code,
      observedAt: pipeline?.inference.observed_at_utc,
      age: pipeline?.inference.age_seconds,
      icon: Gauge,
    },
    {
      title: "Xuất bản dữ liệu",
      state: pipeline?.publisher.state,
      reason: pipeline?.publisher.reason_code,
      observedAt: pipeline?.publisher.observed_at_utc,
      age: pipeline?.publisher.age_seconds,
      icon: Database,
    },
    {
      title: "Website công khai",
      state: summary?.delivery.state,
      reason: summary?.delivery.reason_codes[0] ?? null,
      observedAt: summary?.delivery.last_pointer_confirmed_at_utc,
      age: summary?.delivery.delivery_age_seconds,
      icon: ShieldCheck,
    },
  ];

  return (
    <section
      className="ws-tab-panel"
      role="tabpanel"
      id="panel-monitoring"
      aria-labelledby="tab-monitoring"
    >
      <div className="ws-page-intro">
        <div>
          <span className="ws-kicker">TÓM TẮT READ-ONLY · R2 STATUS SIDECAR</span>
          <h1>Giám sát hệ thống</h1>
          <p>
            Freshness dữ liệu, phát hành snapshot và sức khỏe thành phần được báo cáo riêng. Trạng
            thái chưa có telemetry luôn giữ là chưa xác định.
          </p>
        </div>
        <button
          type="button"
          className="ws-outline-button"
          onClick={onRefresh}
          disabled={refreshing}
        >
          <RefreshCw size={15} className={refreshing ? "ws-spin" : ""} /> Làm mới
        </button>
      </div>

      {loadState === "loading" && !summary && (
        <div className="ws-inline-state" role="status">
          <LoaderCircle className="ws-spin" size={18} /> Đang đọc status sidecar…
        </div>
      )}
      {loadState === "unavailable" && (
        <div className="ws-alert-banner is-unknown" role="status">
          <CircleHelp size={18} />
          <div>
            <strong>Chưa thể xác nhận trạng thái hệ thống</strong>
            <span>
              Không đọc được monitoring summary; các thành phần giữ UNKNOWN thay vì suy đoán
              HEALTHY.
            </span>
          </div>
        </div>
      )}

      <section
        className={`ws-status-hero ${toneFor(pipeline?.state)}`}
        aria-label="Tình trạng pipeline và dữ liệu"
      >
        <div className="ws-status-hero-lead">
          <span className="ws-status-mark" aria-hidden="true">
            <Activity size={24} />
          </span>
          <div className="ws-status-hero-copy">
            <span className="ws-kicker">SỨC KHỎE HỆ THỐNG</span>
            <h2>{statusLabel(pipeline?.state)}</h2>
            <p>
              {pipeline
                ? friendlyReason(pipeline.reason_codes[0])
                : "Chưa có telemetry đủ mới để kết luận."}
            </p>
            <small>
              Telemetry {statusLabel(summary?.telemetry_status)} · báo cáo{" "}
              {formatUtcAndVietnam(pipeline?.reported_at_utc ?? null)}
            </small>
          </div>
        </div>
        <div className="ws-status-signals">
          <article className={toneFor(summary?.data_freshness.state)}>
            <div>
              <span>Độ mới dữ liệu</span>
              <strong>{statusLabel(summary?.data_freshness.state)}</strong>
            </div>
            <p>{friendlyReason(summary?.data_freshness.reason_codes[0])}</p>
            <small>
              Nguồn {formatAge(summary?.data_freshness.source_age_seconds)} · snapshot{" "}
              {formatAge(summary?.data_freshness.snapshot_age_seconds)}
            </small>
          </article>
          <article className={toneFor(summary?.delivery.state)}>
            <div>
              <span>Phát hành tới website</span>
              <strong>{statusLabel(summary?.delivery.state)}</strong>
            </div>
            <p>{friendlyReason(summary?.delivery.reason_codes[0])}</p>
            <small>
              Thành công gần nhất{" "}
              {formatDateTime(
                summary?.delivery.last_successful_delivery_at_utc,
                "Asia/Ho_Chi_Minh",
              )}{" "}
              ICT
            </small>
          </article>
          <article className={toneFor(summary?.integrity.state)}>
            <div>
              <span>Toàn vẹn dữ liệu</span>
              <strong>{statusLabel(summary?.integrity.state)}</strong>
            </div>
            <p>{friendlyReason(summary?.integrity.reason_code)}</p>
            <small>
              {summary?.integrity.record_count ?? "Chưa có số liệu"} forecast · độ phủ{" "}
              {statusLabel(summary?.completeness.state)}
            </small>
          </article>
        </div>
      </section>

      <section className="ws-pipeline" aria-labelledby="ws-pipeline-title">
        <div className="ws-section-heading">
          <div>
            <span className="ws-kicker">LUỒNG DỮ LIỆU</span>
            <h2 id="ws-pipeline-title">Từ nguồn thời tiết đến website</h2>
          </div>
          <span className="ws-pipeline-note">Chỉ phản ánh bằng chứng telemetry đã đọc</span>
        </div>
        <ol className="ws-pipeline-flow" aria-label="Các bước xử lý dữ liệu">
          {stages.map((stage, index) => {
            const Icon = stage.icon;
            return (
              <li className={`ws-pipeline-stage ${toneFor(stage.state)}`} key={stage.title}>
                <span className="ws-pipeline-icon" aria-hidden="true">
                  <Icon size={19} />
                </span>
                <div className="ws-pipeline-stage-content">
                  <div className="ws-pipeline-stage-heading">
                    <div>
                      <small>BƯỚC {index + 1}</small>
                      <h3>{stage.title}</h3>
                    </div>
                    <DataChip value={stage.state ?? "UNKNOWN"} label={statusLabel(stage.state)} />
                  </div>
                  <p>{friendlyReason(stage.reason)}</p>
                  <span className="ws-stage-time">
                    {stage.observedAt
                      ? formatUtcAndVietnam(stage.observedAt)
                      : "Chưa có thời điểm quan sát"}{" "}
                    · {formatAge(stage.age)}
                  </span>
                </div>
              </li>
            );
          })}
        </ol>
      </section>

      <section className="ws-how-it-works">
        <div className="ws-section-heading">
          <div>
            <span className="ws-kicker">GIẢI THÍCH NGẮN</span>
            <h2>Hệ thống hoạt động như thế nào?</h2>
          </div>
        </div>
        <div className="ws-how-grid">
          <p>
            <strong>Nguồn dữ liệu</strong>
            <span>Provider thời tiết cung cấp đầu vào theo chu kỳ an toàn của hệ thống.</span>
          </p>
          <p>
            <strong>Thu thập</strong>
            <span>Producer chuyển bản ghi theo từng địa điểm vào luồng xử lý.</span>
          </p>
          <p>
            <strong>Dự báo</strong>
            <span>Spark chuẩn hóa dữ liệu, XGBoost tạo dự báo nhiệt độ mục tiêu T+2h.</span>
          </p>
          <p>
            <strong>Phát hành</strong>
            <span>Delta lưu kết quả; publisher kiểm tra snapshot và đưa bản đọc lên R2.</span>
          </p>
        </div>
      </section>

      {summary?.alert_records_status === "NOT_PROVIDED_BY_SOURCE" && (
        <p className="ws-alert-source-note">
          <CircleHelp size={14} /> Nguồn status sidecar hiện không cung cấp alert records đã lọc;
          giao diện không tự tạo cảnh báo.
        </p>
      )}
      <p className="ws-read-time">
        Dashboard đọc summary lúc {formatUtcAndVietnam(readAt)}. Trạng thái container RUNNING một
        mình không được dùng để kết luận inference khỏe.
      </p>
    </section>
  );
}

function TechnicalDetails({
  open,
  onClose,
  bootstrap,
  envelope,
  diagnostics,
  monitoring,
  mapState,
}: {
  open: boolean;
  onClose: () => void;
  bootstrap: AnalyticsBootstrap | null;
  envelope: LiveWeatherV2SummaryResponse | null;
  diagnostics: LiveWeatherObservability | null;
  monitoring: PublicMonitoringSummary | null;
  mapState: LoadState;
}) {
  const dialogRef = useRef<HTMLDialogElement>(null);
  useEffect(() => {
    const dialog = dialogRef.current;
    if (!dialog) return;
    if (open && !dialog.open) dialog.showModal();
    else if (!open && dialog.open) dialog.close();
  }, [open]);

  const snapshot = envelope?.snapshot ?? null;
  const contract = bootstrap?.summary.model_contract;
  return (
    <dialog
      ref={dialogRef}
      className="ws-technical-drawer"
      id="technical-details"
      aria-labelledby="technical-details-title"
      onCancel={(event) => {
        event.preventDefault();
        onClose();
      }}
    >
      <div className="ws-technical-heading">
        <div>
          <span className="ws-kicker">THÔNG TIN NÂNG CAO</span>
          <h2 id="technical-details-title">Provenance & kiểm tra dữ liệu</h2>
        </div>
        <button type="button" className="ws-outline-button" onClick={onClose}>
          Ẩn thông tin
        </button>
      </div>
      <div className="ws-technical-grid">
        <article>
          <h3>Analytics lịch sử</h3>
          <dl>
            <dt>Package</dt>
            <dd>{bootstrap?.manifest.package_id ?? "Chưa đọc được"}</dd>
            <dt>Cohort / run</dt>
            <dd>
              {bootstrap?.manifest.cohort_id ?? "—"} · {bootstrap?.manifest.run_id ?? "—"}
            </dd>
            <dt>Protocol</dt>
            <dd>{bootstrap?.summary.cohort.protocol_id ?? "—"}</dd>
            <dt>Integrity archive</dt>
            <dd>
              {bootstrap
                ? `${bootstrap.integrity.passed_count}/${bootstrap.integrity.declared_count}; ${bootstrap.integrity.mismatch_count} known runtime exceptions`
                : "Chưa xác minh"}
            </dd>
            <dt>Model / provider</dt>
            <dd>
              {contract?.model_id ?? "—"} · {contract?.provider_model ?? "—"}
            </dd>
            <dt>Model SHA-256</dt>
            <dd>{contract?.model_sha256 ?? "—"}</dd>
            <dt>Feature list SHA-256</dt>
            <dd>{contract?.feature_list_sha256 ?? "—"}</dd>
          </dl>
        </article>
        <article>
          <h3>Snapshot realtime</h3>
          <dl>
            <dt>Run ID</dt>
            <dd>{envelope?.summary?.run_id ?? "—"}</dd>
            <dt>Snapshot / Delta</dt>
            <dd>
              {snapshot?.snapshot_id ?? "—"} · v{snapshot?.delta_table_version ?? "—"}
            </dd>
            <dt>Latest cycle</dt>
            <dd>
              {envelope?.summary?.latest_cycle.state ?? "UNKNOWN"} ·{" "}
              {envelope?.summary?.latest_cycle.observed_location_count ?? "—"}/63 locations
            </dd>
            <dt>Commit / export</dt>
            <dd>
              {snapshot
                ? `${formatUtcAndVietnam(snapshot.delta_commit_at_utc)} · ${formatUtcAndVietnam(snapshot.snapshot_exported_at_utc)}`
                : "Chưa có snapshot"}
            </dd>
            <dt>Snapshot SHA-256</dt>
            <dd>{envelope?.integrity.summary_sha256 ?? "—"}</dd>
            <dt>Manifest SHA-256</dt>
            <dd>{envelope?.integrity.manifest_sha256 ?? "—"}</dd>
            <dt>Pointer SHA-256</dt>
            <dd>{envelope?.integrity.pointer_sha256 ?? "—"}</dd>
            <dt>Tổng history / records summary</dt>
            <dd>
              {snapshot?.historical_forecast_count ?? "—"} /{" "}
              {envelope?.summary?.latest_cycle.forecasts.length ?? "—"}
            </dd>
            <dt>Map source archive SHA-256</dt>
            <dd>{MAP_SOURCE_ARCHIVE_SHA256}</dd>
            <dt>Map GeoJSON SHA-256</dt>
            <dd>{MAP_GEOJSON_SHA256}</dd>
            <dt>Map validation</dt>
            <dd>{statusLabel(mapState === "ready" ? "PASS" : "UNKNOWN")}</dd>
          </dl>
        </article>
        <article>
          <h3>Telemetry công khai</h3>
          <dl>
            <dt>Status report</dt>
            <dd>
              {formatUtcAndVietnam(
                monitoring?.pipeline.reported_at_utc ??
                  diagnostics?.pipeline.reported_at_utc ??
                  null,
              )}
            </dd>
            <dt>Provider</dt>
            <dd>
              {statusLabel(
                monitoring?.pipeline.producer.provider_status ??
                  diagnostics?.pipeline.producer.provider_status,
              )}
            </dd>
            <dt>Inference</dt>
            <dd>
              {statusLabel(
                monitoring?.pipeline.inference.state ?? diagnostics?.pipeline.inference.state,
              )}
            </dd>
            <dt>Publisher</dt>
            <dd>
              {statusLabel(
                monitoring?.pipeline.publisher.state ?? diagnostics?.pipeline.publisher.state,
              )}
            </dd>
            <dt>Lý do độ mới dữ liệu</dt>
            <dd>
              {diagnostics?.data_freshness.reason_codes.join(", ") ||
                monitoring?.data_freshness.reason_codes.join(", ") ||
                "Chưa có mã chẩn đoán"}
            </dd>
            <dt>Lý do sức khỏe hệ thống</dt>
            <dd>
              {diagnostics?.pipeline.reason_codes.join(", ") ||
                monitoring?.pipeline.reason_codes.join(", ") ||
                "Chưa có mã chẩn đoán"}
            </dd>
          </dl>
        </article>
      </div>
      <div className="ws-technical-grid ws-evidence-grid">
        <article>
          <h3>Chỉ số khoa học</h3>
          <dl>
            <dt>MAE XGBoost</dt>
            <dd>{formatTemperature(bootstrap?.summary.metrics.model.mae_c)}</dd>
            <dt>RMSE XGBoost</dt>
            <dd>{formatTemperature(bootstrap?.summary.metrics.model.rmse_c)}</dd>
            <dt>Bias XGBoost</dt>
            <dd>{formatTemperature(bootstrap?.summary.metrics.model.bias_c)}</dd>
            <dt>R² XGBoost</dt>
            <dd>{formatNumber(bootstrap?.summary.metrics.model.r2, 3)}</dd>
            <dt>MAE Persistence</dt>
            <dd>{formatTemperature(bootstrap?.summary.metrics.persistence.mae_c)}</dd>
            <dt>Chu kỳ đạt SLA</dt>
            <dd>
              {bootstrap?.summary.operational.issuance_cycles_passed ?? "—"}/
              {bootstrap?.summary.operational.issuance_cycles_total ?? "—"} · mục tiêu{" "}
              {bootstrap?.summary.operational.issuance_slo_target_seconds ?? "—"} giây
            </dd>
          </dl>
        </article>
        <article>
          <h3>Tải bằng chứng đã allowlist</h3>
          <ul className="ws-evidence-links">
            {[
              ["manifest.json", "Manifest gói"],
              ["checksums.json", "Danh sách checksum"],
              ["integrity.json", "Báo cáo toàn vẹn"],
              ["summary.json", "Tóm tắt cohort"],
              ["hourly.json", "Kết quả theo giờ"],
              ["locations.json", "Kết quả theo địa điểm"],
              ["error-distributions.json", "Phân bố sai số"],
            ].map(([path, label]) => (
              <li key={path}>
                <a href={`/api/analytics/${bootstrap?.manifest.package_id ?? ""}/${path}`}>
                  {label}
                </a>
              </li>
            ))}
            {Array.from({ length: 8 }, (_, index) => {
              const date = `2026-10-${String(index + 10).padStart(2, "0")}`;
              return (
                <li key={date}>
                  <a
                    href={`/api/analytics/${bootstrap?.manifest.package_id ?? ""}/partitions/${date}.json`}
                  >
                    Phân vùng {date}
                  </a>
                </li>
              );
            })}
          </ul>
        </article>
      </div>
      <p className="ws-technical-footnote">
        Thông tin này lấy từ manifest và API công khai đã kiểm tra. Dashboard không hiển thị
        credentials, raw logs hoặc địa chỉ nội bộ.
      </p>
    </dialog>
  );
}

export function WeatherStreamApp() {
  const [activeTab, setActiveTab] = useState<PrimaryTab>("history");
  const [selectedLocationId, setSelectedLocationId] = useState("VN_HANOI");
  const [hourIndex, setHourIndex] = useState(0);
  const [isPlaying, setIsPlaying] = useState(false);
  const [prefersReducedMotion, setPrefersReducedMotion] = useState(false);
  const [bootstrap, setBootstrap] = useState<AnalyticsBootstrap | null>(null);
  const [bootstrapState, setBootstrapState] = useState<LoadState>("loading");
  const [technicalOpen, setTechnicalOpen] = useState(false);
  const [liveEnvelope, setLiveEnvelope] = useState<LiveWeatherV2SummaryResponse | null>(null);
  const [liveDiagnostics, setLiveDiagnostics] = useState<LiveWeatherObservability | null>(null);
  const [liveState, setLiveState] = useState<LoadState>("loading");
  const [liveRefreshing, setLiveRefreshing] = useState(false);
  const [monitoring, setMonitoring] = useState<PublicMonitoringSummary | null>(null);
  const [monitoringState, setMonitoringState] = useState<LoadState>("loading");
  const [monitoringRefreshing, setMonitoringRefreshing] = useState(false);
  const [monitoringReadAt, setMonitoringReadAt] = useState<string | null>(null);
  const [now, setNow] = useState(Date.now());
  const liveEnvelopeRef = useRef<LiveWeatherV2SummaryResponse | null>(null);
  const liveRequestGenerationRef = useRef(0);
  const liveRequestControllerRef = useRef<AbortController | null>(null);

  useEffect(() => {
    const mediaQuery = window.matchMedia("(prefers-reduced-motion: reduce)");
    const updatePreference = () => setPrefersReducedMotion(mediaQuery.matches);
    updatePreference();
    mediaQuery.addEventListener("change", updatePreference);
    return () => mediaQuery.removeEventListener("change", updatePreference);
  }, []);

  useEffect(() => {
    let active = true;
    void fetch("/api/analytics/bootstrap", { cache: "no-store" })
      .then(async (response) => {
        if (!response.ok) throw new Error("ANALYTICS_UNAVAILABLE");
        return readJsonResponse(response, AnalyticsBootstrapSchema);
      })
      .then((parsed) => {
        if (!active) return;
        if (
          parsed.locations.locations.length !== 63 ||
          parsed.locations.target_times.length !== 168
        ) {
          throw new Error("ANALYTICS_DIMENSIONS_INVALID");
        }
        setBootstrap(parsed);
        setBootstrapState("ready");
      })
      .catch(() => {
        if (!active) return;
        setBootstrap(null);
        setBootstrapState("unavailable");
      });
    return () => {
      active = false;
    };
  }, []);

  const mapState = useProvinceMap(bootstrap?.locations.locations);
  const mapLocations = useMemo(() => {
    if (mapState.state !== "ready") return [];
    return mapState.entries;
  }, [mapState]);
  const analytics = useAnalyticsRows(
    bootstrap?.manifest.package_id,
    HISTORICAL_START_UTC,
    HISTORICAL_END_UTC,
    activeTab === "history" && bootstrapState === "ready",
  );
  const rows = analytics;

  useEffect(() => {
    if (!isPlaying || activeTab !== "history" || prefersReducedMotion) return;
    const timer = window.setInterval(() => {
      setHourIndex((current) => (current >= 167 ? 0 : current + 1));
    }, 850);
    return () => window.clearInterval(timer);
  }, [activeTab, isPlaying, prefersReducedMotion]);

  const refreshLive = useCallback(async (signal?: AbortSignal) => {
    if (signal?.aborted) return;
    liveRequestControllerRef.current?.abort();
    const requestController = new AbortController();
    const requestGeneration = ++liveRequestGenerationRef.current;
    liveRequestControllerRef.current = requestController;
    const abortForTabChange = () => requestController.abort();
    signal?.addEventListener("abort", abortForTabChange, { once: true });
    let timedOut = false;
    const timeout = window.setTimeout(() => {
      timedOut = true;
      requestController.abort();
    }, LIVE_WEATHER_REQUEST_TIMEOUT_MS);
    setLiveRefreshing(true);
    setLiveState((current) => (liveEnvelopeRef.current ? current : "loading"));
    try {
      const [forecastResponse, diagnosticsResponse] = await Promise.all([
        fetch("/api/live-weather/bounded", { cache: "no-store", signal: requestController.signal }),
        fetch("/api/live-weather/diagnostics", {
          cache: "no-store",
          signal: requestController.signal,
        }),
      ]);
      const forecastBody: unknown = await forecastResponse.json();
      const parsedEnvelope = LiveWeatherV2SummaryResponseSchema.parse(forecastBody);
      if (!forecastResponse.ok && parsedEnvelope.state !== "UNAVAILABLE") {
        throw new Error("LIVE_WEATHER_API_UNAVAILABLE");
      }
      if (requestGeneration !== liveRequestGenerationRef.current) return;
      if (timedOut) {
        liveEnvelopeRef.current = null;
        setLiveEnvelope(null);
        setLiveDiagnostics(null);
        setLiveState("unavailable");
        return;
      }
      if (requestController.signal.aborted) return;
      liveEnvelopeRef.current = parsedEnvelope;
      setLiveEnvelope(parsedEnvelope);
      if (diagnosticsResponse.ok) {
        const parsedDiagnostics = LiveWeatherObservabilitySchema.safeParse(
          await diagnosticsResponse.json(),
        );
        setLiveDiagnostics(parsedDiagnostics.success ? parsedDiagnostics.data : null);
      } else {
        setLiveDiagnostics(null);
      }
      setLiveState(parsedEnvelope.state === "UNAVAILABLE" ? "unavailable" : "ready");
    } catch {
      if (signal?.aborted || requestGeneration !== liveRequestGenerationRef.current) return;
      liveEnvelopeRef.current = null;
      setLiveEnvelope(null);
      setLiveDiagnostics(null);
      setLiveState("unavailable");
    } finally {
      window.clearTimeout(timeout);
      signal?.removeEventListener("abort", abortForTabChange);
      if (liveRequestControllerRef.current === requestController) {
        liveRequestControllerRef.current = null;
      }
      if (!signal?.aborted && requestGeneration === liveRequestGenerationRef.current) {
        setLiveRefreshing(false);
      }
    }
  }, []);

  useEffect(() => {
    if (activeTab !== "realtime") return;
    const controller = new AbortController();
    void refreshLive(controller.signal);
    const timer = window.setInterval(() => void refreshLive(controller.signal), 60_000);
    return () => {
      controller.abort();
      liveRequestControllerRef.current?.abort();
      liveRequestGenerationRef.current += 1;
      window.clearInterval(timer);
    };
  }, [activeTab, refreshLive]);

  const refreshMonitoring = useCallback(async (signal?: AbortSignal) => {
    setMonitoringRefreshing(true);
    try {
      const response = await fetch("/api/monitoring", { cache: "no-store", signal });
      const parsed = PublicMonitoringSummarySchema.safeParse(await response.json());
      if (!response.ok || !parsed.success) throw new Error("MONITORING_SUMMARY_UNAVAILABLE");
      setMonitoring(parsed.data);
      setMonitoringReadAt(new Date().toISOString());
      setMonitoringState(parsed.data.telemetry_status === "UNAVAILABLE" ? "unavailable" : "ready");
    } catch {
      if (signal?.aborted) return;
      setMonitoring(null);
      setMonitoringReadAt(new Date().toISOString());
      setMonitoringState("unavailable");
    } finally {
      if (!signal?.aborted) setMonitoringRefreshing(false);
    }
  }, []);

  useEffect(() => {
    if (activeTab !== "monitoring") return;
    const controller = new AbortController();
    void refreshMonitoring(controller.signal);
    const timer = window.setInterval(() => void refreshMonitoring(), 60_000);
    return () => {
      controller.abort();
      window.clearInterval(timer);
    };
  }, [activeTab, refreshMonitoring]);

  useEffect(() => {
    if (activeTab !== "realtime") return;
    const timer = window.setInterval(() => setNow(Date.now()), 30_000);
    return () => window.clearInterval(timer);
  }, [activeTab]);

  const setTab = (tab: PrimaryTab) => {
    setIsPlaying(false);
    setActiveTab(tab);
  };

  const showTabKeyboard = (event: React.KeyboardEvent<HTMLButtonElement>, current: PrimaryTab) => {
    const index = tabs.findIndex((tab) => tab.id === current);
    let nextIndex = index;
    if (event.key === "ArrowRight") nextIndex = (index + 1) % tabs.length;
    if (event.key === "ArrowLeft") nextIndex = (index - 1 + tabs.length) % tabs.length;
    if (nextIndex !== index) {
      event.preventDefault();
      const next = tabs[nextIndex];
      setTab(next.id);
      document.getElementById(`tab-${next.id}`)?.focus();
    }
  };

  const mapLocationsState: LoadState =
    mapState.state === "ready"
      ? "ready"
      : mapState.state === "unavailable" || bootstrapState === "unavailable"
        ? "unavailable"
        : "loading";

  return (
    <main className="weatherstream-app" id="ws-main-content">
      <a className="ws-skip-link" href="#ws-content-start">
        Bỏ qua điều hướng
      </a>
      <header className="ws-topbar">
        <a href="/" className="ws-brand" aria-label="WeatherStream, trang chính">
          <span className="ws-brand-mark">
            <CloudSun size={23} strokeWidth={1.8} />
          </span>
          <span>
            <strong>WeatherStream</strong>
            <small>Dự báo dựa trên dữ liệu</small>
          </span>
        </a>
        <div className="ws-header-meta">
          <MapPin size={15} aria-hidden="true" />
          <span>63 địa điểm dự báo theo địa giới hành chính trước năm 2025.</span>
        </div>
        <button
          type="button"
          className="ws-technical-trigger"
          aria-expanded={technicalOpen}
          aria-controls="technical-details"
          onClick={() => setTechnicalOpen((open) => !open)}
        >
          <FileSearch size={16} /> Xem thông tin kỹ thuật{" "}
          <ChevronDown size={15} className={technicalOpen ? "is-open" : ""} />
        </button>
      </header>

      <div className="ws-tabs" role="tablist" aria-label="Trải nghiệm WeatherStream">
        {tabs.map(({ id, label, icon: Icon }) => (
          <button
            type="button"
            role="tab"
            id={`tab-${id}`}
            aria-controls={`panel-${id}`}
            aria-selected={activeTab === id}
            tabIndex={activeTab === id ? 0 : -1}
            key={id}
            onClick={() => setTab(id)}
            onKeyDown={(event) => showTabKeyboard(event, id)}
          >
            <Icon aria-hidden="true" size={16} /> {label}
          </button>
        ))}
      </div>

      <div className="ws-content" id="ws-content-start" tabIndex={-1}>
        {activeTab === "history" && (
          <HistoricalExperience
            bootstrap={bootstrap}
            rows={rows.rows}
            rowsLoading={bootstrapState === "loading" || rows.loading}
            rowsError={bootstrapState === "unavailable" ? "ANALYTICS_UNAVAILABLE" : rows.error}
            mapState={mapLocationsState}
            mapLocations={mapLocations}
            selectedLocationId={selectedLocationId}
            onSelectLocation={setSelectedLocationId}
            hourIndex={hourIndex}
            onHourChange={(index) => setHourIndex(Math.max(0, Math.min(167, index)))}
            reducedMotion={prefersReducedMotion}
            isPlaying={isPlaying}
            onTogglePlay={() => setIsPlaying((playing) => !playing)}
          />
        )}
        {activeTab === "realtime" && (
          <LiveExperience
            envelope={liveEnvelope}
            diagnostics={liveDiagnostics}
            loadState={liveState}
            mapState={mapLocationsState}
            mapLocations={mapLocations}
            selectedLocationId={selectedLocationId}
            onSelectLocation={setSelectedLocationId}
            onRefresh={() => void refreshLive()}
            refreshing={liveRefreshing}
            now={now}
          />
        )}
        {activeTab === "monitoring" && (
          <MonitoringExperience
            summary={monitoring}
            loadState={monitoringState}
            onRefresh={() => void refreshMonitoring()}
            refreshing={monitoringRefreshing}
            readAt={monitoringReadAt}
          />
        )}
        <TechnicalDetails
          open={technicalOpen}
          onClose={() => setTechnicalOpen(false)}
          bootstrap={bootstrap}
          envelope={liveEnvelope}
          diagnostics={liveDiagnostics}
          monitoring={monitoring}
          mapState={mapLocationsState}
        />
      </div>
      <footer className="ws-footer">
        <span>WeatherStream · Dự báo nhiệt độ ECMWF IFS T+2h</span>
        <span>Dữ liệu lịch sử 10–17/10/2026 · 63 vị trí nghiên cứu</span>
      </footer>
    </main>
  );
}
