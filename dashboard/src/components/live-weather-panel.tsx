"use client";

import { useCallback, useEffect, useMemo, useRef, useState } from "react";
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

function formatUtc(value: string | null): string {
  if (!value) return "—";
  return `${new Intl.DateTimeFormat("vi-VN", {
    dateStyle: "medium",
    timeStyle: "short",
    timeZone: "UTC",
  }).format(new Date(value))} UTC`;
}

function formatUtcAndLocal(value: string | null): string {
  if (!value) return "Chưa có timestamp đáng tin cậy";
  const date = new Date(value);
  const utc = new Intl.DateTimeFormat("vi-VN", {
    dateStyle: "medium",
    timeStyle: "medium",
    timeZone: "UTC",
  }).format(date);
  const local = new Intl.DateTimeFormat("vi-VN", {
    dateStyle: "medium",
    timeStyle: "medium",
  }).format(date);
  const localZone = Intl.DateTimeFormat().resolvedOptions().timeZone || "local time";
  return `${utc} UTC · ${local} ${localZone}`;
}

function formatAge(value: number | null): string {
  if (value === null) return "Chưa có";
  if (value < 60) return `${Math.floor(value)} giây`;
  if (value < 3_600) return `${Math.floor(value / 60)} phút`;
  return `${(value / 3_600).toFixed(1)} giờ`;
}

function formatCountdown(target: string, nowMs: number): string {
  const differenceSeconds = Math.floor((Date.parse(target) - nowMs) / 1000);
  if (differenceSeconds <= 0) {
    const elapsedMinutes = Math.floor(Math.abs(differenceSeconds) / 60);
    return `Mục tiêu đã qua ${elapsedMinutes} phút`;
  }
  const hours = Math.floor(differenceSeconds / 3_600);
  const minutes = Math.floor((differenceSeconds % 3_600) / 60);
  return hours ? `Còn ${hours} giờ ${minutes} phút đến target` : `Còn ${minutes} phút đến target`;
}

function statusLabel(state: LiveWeatherV2SummaryResponse["state"]): string {
  if (state === "FRESH") return "FRESH";
  if (state === "STALE") return "STALE";
  if (state === "EMPTY") return "EMPTY";
  if (state === "UNKNOWN") return "UNKNOWN";
  return "UNAVAILABLE";
}

function observabilityLabel(state: string): string {
  const labels: Record<string, string> = {
    FRESH: "FRESH",
    SOURCE_STALE: "SOURCE_STALE",
    SNAPSHOT_STALE: "SNAPSHOT_STALE",
    EMPTY: "EMPTY",
    UNAVAILABLE: "UNAVAILABLE",
    UNKNOWN: "UNKNOWN",
    HEALTHY: "HEALTHY",
    DEGRADED: "DEGRADED",
    CURRENT: "CURRENT",
    DELIVERY_LAGGING: "DELIVERY_LAGGING",
    INTEGRITY_ERROR: "INTEGRITY_ERROR",
    PASS: "PASS",
  };
  return labels[state] ?? state;
}

function reasonLabel(reason: string): string {
  const sourceAge = reason.match(/^SOURCE_AGE_EXCEEDS_(\d+)_SECONDS$/u);
  if (sourceAge) return `Source observation hoặc retrieval vượt ngưỡng ${sourceAge[1]} giây.`;
  const snapshotAge = reason.match(/^SNAPSHOT_AGE_EXCEEDS_(\d+)_SECONDS$/u);
  if (snapshotAge) return `Snapshot age vượt ngưỡng ${snapshotAge[1]} giây.`;
  const labels: Record<string, string> = {
    SOURCE_AGE_EXCEEDS_5400_SECONDS: "Nguồn dữ liệu vượt ngưỡng freshness 90 phút.",
    SNAPSHOT_AGE_EXCEEDS_5400_SECONDS: "Snapshot chưa được xuất lại trong 90 phút.",
    SOURCE_AGE_EXCEEDS_CONFIGURED_THRESHOLD: "Dữ liệu nguồn hoặc retrieval vượt ngưỡng freshness.",
    SNAPSHOT_AGE_EXCEEDS_CONFIGURED_THRESHOLD: "Snapshot vượt ngưỡng freshness hiện hành.",
    FRESHNESS_CLOCK_SKEW: "Timestamp tương lai vượt mức cho phép; freshness là UNKNOWN.",
    FRESHNESS_TELEMETRY_MISSING: "Thiếu timestamp cần thiết để kết luận freshness.",
    FRESHNESS_THRESHOLD_INVALID: "Cấu hình ngưỡng freshness không hợp lệ.",
    V2_POINTER_CLOCK_SKEW: "Timestamp publication của V2 pointer có clock skew.",
    V2_POINTER_AHEAD_OF_STATUS: "Status telemetry chưa xác nhận Delta version của V2 pointer.",
    STATUS_NOT_PUBLISHED: "Chưa có status heartbeat; pipeline health là UNKNOWN.",
    STATUS_REPORTING_EXPIRED: "Publisher status đã quá TTL; không suy ra pipeline vẫn khỏe.",
    TELEMETRY_EXPIRED: "Telemetry component đã quá TTL.",
    PRODUCER_TELEMETRY_MISSING: "Không có producer poll telemetry gần đây.",
    SAFE_HOUR_ALREADY_CACHED:
      "Producer đang chờ safe hour kế tiếp; provider API chưa được poll trong chu kỳ này.",
    INFERENCE_BATCH_MISSING:
      "Inference container có thể đang chạy nhưng chưa có batch telemetry gần đây.",
    INFERENCE_BATCH_HAS_NO_SOURCE_ROWS: "Batch mới nhất không chứng minh có dữ liệu đầu vào.",
    PUBLISHER_ATTEMPT_FAILED: "Lượt publisher gần nhất có lỗi.",
    OBSERVED_DELTA_AHEAD_OF_R2_POINTER: "Delta đã quan sát mới hơn R2 current pointer.",
    INCOMPLETE_LOCATION_SLOT_BATCH: "Batch gần nhất không chứng minh đủ 63 location slots.",
    SNAPSHOT_INTEGRITY_FAILURE: "Snapshot không qua kiểm tra checksum hoặc schema.",
    STATUS_INTEGRITY_FAILURE: "Status sidecar không qua kiểm tra checksum hoặc schema.",
    TELEMETRY_NOT_COLLECTED: "Lượt delivery không thu thập được component telemetry.",
    COMPLETENESS_NOT_PROVABLE_FROM_CURRENT_TELEMETRY:
      "Telemetry hiện có chưa đủ để chứng minh completeness.",
    NO_NEW_PRODUCER_EVENTS_IN_LATEST_CYCLE:
      "Producer hợp lệ nhưng không phát lại safe hour đã cache.",
  };
  return labels[reason] ?? reason.replaceAll("_", " ").toLowerCase();
}

function unavailableReasonLabel(reason: string | null): string {
  const labels: Record<string, string> = {
    SNAPSHOT_NOT_PUBLISHED: "Chưa có V2 current pointer được xuất bản.",
    INTEGRITY_FAILURE: "Artifact V2 thiếu hoặc không qua xác minh integrity.",
    SOURCE_CONFIGURATION_INVALID: "Cấu hình source của dashboard không hợp lệ.",
    R2_CREDENTIALS_NOT_CONFIGURED: "R2 reader chưa được cấu hình credentials phía server.",
    R2_CONFIGURATION_INVALID: "R2 endpoint hoặc bucket cấu hình không hợp lệ.",
    R2_UNAUTHORIZED: "R2 từ chối quyền đọc snapshot.",
    R2_TIMEOUT: "R2 không phản hồi trong thời gian cho phép.",
    R2_UNAVAILABLE: "R2 hiện không khả dụng.",
  };
  return reason ? (labels[reason] ?? reasonLabel(reason)) : "Chưa có lý do chi tiết từ nguồn.";
}

export function LiveWeatherPanel() {
  const [liveData, setLiveData] = useState<LiveWeatherV2SummaryResponse | null>(null);
  const [diagnostics, setDiagnostics] = useState<LiveWeatherObservability | null>(null);
  const [diagnosticsUnavailable, setDiagnosticsUnavailable] = useState(false);
  const [loading, setLoading] = useState(true);
  const [refreshing, setRefreshing] = useState(false);
  const [selectedLocation, setSelectedLocation] = useState("");
  const [nowMs, setNowMs] = useState(() => Date.now());
  const [requestError, setRequestError] = useState(false);
  const [timelinePage, setTimelinePage] = useState<LiveWeatherV2TimelineResponse | null>(null);
  const [timelineRows, setTimelineRows] = useState<LiveWeatherForecast[]>([]);
  const [timelineLoading, setTimelineLoading] = useState(false);
  const [timelineLoadingOlder, setTimelineLoadingOlder] = useState(false);
  const [timelineError, setTimelineError] = useState(false);
  const [timelineRetry, setTimelineRetry] = useState(0);
  const timelineRequestSequence = useRef(0);
  const selectedLocationRef = useRef("");
  const snapshotIdRef = useRef("");

  const refresh = useCallback(async () => {
    setRefreshing(true);
    const results = await Promise.allSettled([
      fetch("/api/live-weather/bounded", {
        cache: "no-store",
        headers: { Accept: "application/json" },
      }),
      fetch("/api/live-weather/diagnostics", {
        cache: "no-store",
        headers: { Accept: "application/json" },
      }),
    ]);
    const [snapshotResult, diagnosticsResult] = results;
    if (snapshotResult.status === "fulfilled") {
      try {
        setLiveData(LiveWeatherV2SummaryResponseSchema.parse(await snapshotResult.value.json()));
        setRequestError(false);
      } catch {
        setLiveData(null);
        setRequestError(true);
      }
    } else {
      setLiveData(null);
      setRequestError(true);
    }
    if (diagnosticsResult.status === "fulfilled") {
      try {
        setDiagnostics(LiveWeatherObservabilitySchema.parse(await diagnosticsResult.value.json()));
        setDiagnosticsUnavailable(false);
      } catch {
        setDiagnostics(null);
        setDiagnosticsUnavailable(true);
      }
    } else {
      setDiagnostics(null);
      setDiagnosticsUnavailable(true);
    }
    setLoading(false);
    setRefreshing(false);
  }, []);

  useEffect(() => {
    void refresh();
    const refreshTimer = window.setInterval(() => void refresh(), 60_000);
    const clockTimer = window.setInterval(() => setNowMs(Date.now()), 30_000);
    return () => {
      window.clearInterval(refreshTimer);
      window.clearInterval(clockTimer);
    };
  }, [refresh]);

  const summary = liveData?.state !== "UNAVAILABLE" ? (liveData?.summary ?? null) : null;
  const locations = summary?.location_ids ?? [];
  const locationId = locations.includes(selectedLocation) ? selectedLocation : (locations[0] ?? "");
  selectedLocationRef.current = locationId;
  snapshotIdRef.current = liveData?.snapshot?.snapshot_id ?? "";
  const latestLocationForecasts = useMemo(
    () =>
      summary?.latest_cycle.forecasts.filter((forecast) => forecast.location_id === locationId) ??
      [],
    [summary, locationId],
  );
  const nextForecast =
    latestLocationForecasts.find((forecast) => Date.parse(forecast.target_time_utc) >= nowMs) ??
    latestLocationForecasts.at(-1) ??
    null;

  // biome-ignore lint/correctness/useExhaustiveDependencies: retry state intentionally re-runs this fetch effect.
  useEffect(() => {
    if (!locationId || !liveData?.snapshot?.snapshot_id) {
      setTimelinePage(null);
      setTimelineRows([]);
      setTimelineError(false);
      setTimelineLoading(false);
      return;
    }
    const sequence = ++timelineRequestSequence.current;
    const controller = new AbortController();
    const snapshotId = liveData.snapshot.snapshot_id;
    setTimelinePage(null);
    setTimelineRows([]);
    setTimelineError(false);
    setTimelineLoading(true);
    const params = new URLSearchParams({ location_id: locationId });
    void fetch(`/api/live-weather/bounded/timeline?${params}`, {
      cache: "no-store",
      headers: { Accept: "application/json" },
      signal: controller.signal,
    })
      .then(async (response) => {
        if (!response.ok) throw new Error("timeline request failed");
        return LiveWeatherV2TimelineResponseSchema.parse(await response.json());
      })
      .then((page) => {
        if (
          sequence !== timelineRequestSequence.current ||
          selectedLocationRef.current !== locationId ||
          snapshotIdRef.current !== snapshotId
        )
          return;
        setTimelinePage(page);
        setTimelineRows(page.forecasts);
      })
      .catch(() => {
        if (!controller.signal.aborted && sequence === timelineRequestSequence.current)
          setTimelineError(true);
      })
      .finally(() => {
        if (sequence === timelineRequestSequence.current) setTimelineLoading(false);
      });
    return () => controller.abort();
  }, [locationId, liveData?.snapshot?.snapshot_id, timelineRetry]);

  const loadOlderTimeline = useCallback(async () => {
    if (!timelinePage?.next_cursor || timelineLoadingOlder) return;
    const location = locationId;
    const snapshotId = timelinePage.snapshot_id;
    const sequence = timelineRequestSequence.current;
    setTimelineLoadingOlder(true);
    setTimelineError(false);
    try {
      const params = new URLSearchParams({
        location_id: location,
        cursor: timelinePage.next_cursor,
      });
      const response = await fetch(`/api/live-weather/bounded/timeline?${params}`, {
        cache: "no-store",
        headers: { Accept: "application/json" },
      });
      if (!response.ok) throw new Error("older timeline request failed");
      const page = LiveWeatherV2TimelineResponseSchema.parse(await response.json());
      if (
        sequence !== timelineRequestSequence.current ||
        selectedLocationRef.current !== location ||
        snapshotIdRef.current !== snapshotId
      )
        return;
      setTimelineRows((existing) => {
        const ids = new Set(existing.map((forecast) => forecast.forecast_id));
        return [
          ...page.forecasts.filter((forecast) => !ids.has(forecast.forecast_id)),
          ...existing,
        ];
      });
      setTimelinePage(page);
    } catch {
      setTimelineError(true);
    } finally {
      setTimelineLoadingOlder(false);
    }
  }, [locationId, timelineLoadingOlder, timelinePage]);

  return (
    <div className="content-stack live-weather-page">
      <div className="page-heading">
        <div>
          <span className="eyebrow">Azure Delta snapshot · read-only</span>
          <h1>Live Weather Forecasts</h1>
          <p>
            Dự báo T+2h được lưu trong snapshot Delta đã xác minh. Đây là dữ liệu mô hình từ
            Open-Meteo ECMWF IFS, không phải quan trắc tại trạm.
          </p>
        </div>
        <button
          className="live-refresh-button"
          onClick={() => void refresh()}
          disabled={refreshing}
          type="button"
        >
          {refreshing ? "Đang cập nhật…" : "Làm mới snapshot"}
        </button>
      </div>

      {loading && !liveData ? (
        <section className="live-status-banner unavailable" role="status">
          <strong>Đang kiểm tra snapshot live</strong>
          <span>
            Dashboard chỉ đọc snapshot đã xuất bản; không kết nối Azure trực tiếp từ trình duyệt.
          </span>
        </section>
      ) : requestError && !liveData ? (
        <section className="live-status-banner unavailable" role="status">
          <strong>UNAVAILABLE · Không lấy được phản hồi từ dashboard API</strong>
          <span>Không giữ trạng thái FRESH cũ và không tạo dữ liệu thay thế.</span>
        </section>
      ) : liveData?.state === "UNAVAILABLE" ? (
        <section className="live-status-banner unavailable" role="status">
          <strong>UNAVAILABLE · Chưa có V2 snapshot khả dụng</strong>
          <span>
            {unavailableReasonLabel(liveData.reason)} Source mode: {liveData.source_mode}. Không
            hiển thị dữ liệu thay thế và không suy ra health của pipeline.
          </span>
        </section>
      ) : liveData?.state === "EMPTY" ? (
        <section className="live-status-banner empty" role="status">
          <strong>EMPTY · Delta version hiện tại không có forecast</strong>
          <span>Snapshot đã xác minh nhưng không chứa forecast record nào.</span>
        </section>
      ) : liveData?.state === "STALE" ? (
        <section className="live-status-banner stale" role="status">
          <strong>STALE · Source hoặc snapshot vượt ngưỡng freshness hiện hành</strong>
          <span>
            Dữ liệu cũ được giữ để kiểm tra provenance và được đánh dấu rõ, không xem là live hiện
            tại. {liveData.reason ? reasonLabel(liveData.reason) : "Dữ liệu không được xem là mới."}
          </span>
        </section>
      ) : liveData?.state === "FRESH" ? (
        <section className="live-status-banner fresh" role="status">
          <strong>FRESH · Snapshot và source timestamps còn trong giới hạn 90 phút</strong>
          <span>
            Freshness phản ánh tuổi snapshot cùng tuổi dữ liệu nguồn; không phải health check của
            container.
          </span>
        </section>
      ) : liveData?.state === "UNKNOWN" ? (
        <section className="live-status-banner unavailable" role="status">
          <strong>UNKNOWN · Chưa đủ bằng chứng về độ mới</strong>
          <span>
            {liveData.reason
              ? reasonLabel(liveData.reason)
              : "Không thể kết luận freshness từ timestamp hiện có."}
          </span>
        </section>
      ) : null}

      <section
        className="panel live-observability-panel"
        aria-labelledby="live-observability-heading"
      >
        <div className="panel-head">
          <div>
            <h2 className="panel-title" id="live-observability-heading">
              Data Freshness & Pipeline Health
            </h2>
            <p className="panel-subtitle">
              Nguồn dữ liệu, delivery, trạng thái thành phần và integrity được đánh giá riêng. STALE
              không tự nó có nghĩa pipeline bị down.
            </p>
          </div>
          <span
            className={`live-state-chip ${(diagnostics?.pipeline.state ?? "UNKNOWN").toLowerCase()}`}
          >
            {observabilityLabel(diagnostics?.pipeline.state ?? "UNKNOWN")}
          </span>
        </div>
        <div className="live-observability-grid">
          <article className="live-observability-card">
            <span className="live-summary-label">Data Freshness</span>
            <strong
              className={`status-text ${(diagnostics?.data_freshness.state ?? "UNKNOWN").toLowerCase()}`}
            >
              {observabilityLabel(diagnostics?.data_freshness.state ?? "UNKNOWN")}
            </strong>
            <small>
              Source age {formatAge(diagnostics?.data_freshness.source_age_seconds ?? null)} ·
              retrieval age{" "}
              {formatAge(diagnostics?.data_freshness.source_retrieval_age_seconds ?? null)}
            </small>
            <small>
              Freshness policy: {diagnostics?.data_freshness.max_age_seconds ?? "UNKNOWN"} giây; API
              v1 vẫn dùng cố định 5.400 giây.
            </small>
            <small>
              {diagnostics?.data_freshness.reason_codes.map(reasonLabel).join(" ") ||
                (diagnostics
                  ? "Tuổi snapshot và source nằm trong ngưỡng 5.400 giây."
                  : "Chưa tải diagnostics.")}
            </small>
          </article>
          <article className="live-observability-card">
            <span className="live-summary-label">Delivery · Delta → R2</span>
            <strong
              className={`status-text ${(diagnostics?.delivery.state ?? "UNKNOWN").toLowerCase()}`}
            >
              {observabilityLabel(diagnostics?.delivery.state ?? "UNKNOWN")}
            </strong>
            <small>
              Delta observed v{diagnostics?.delivery.observed_delta_version ?? "?"} · R2 pointer v
              {diagnostics?.delivery.published_delta_version ?? "?"}
            </small>
            <small>
              Xác nhận pointer:{" "}
              {formatUtcAndLocal(diagnostics?.delivery.last_pointer_confirmed_at_utc ?? null)}
            </small>
            <small>
              Lần publish thành công:{" "}
              {formatUtcAndLocal(diagnostics?.delivery.last_successful_delivery_at_utc ?? null)}
            </small>
          </article>
          <article className="live-observability-card">
            <span className="live-summary-label">Pipeline Health</span>
            <strong
              className={`status-text ${(diagnostics?.pipeline.state ?? "UNKNOWN").toLowerCase()}`}
            >
              {diagnostics ? observabilityLabel(diagnostics.pipeline.state) : "UNKNOWN"}
            </strong>
            <small>
              Producer {observabilityLabel(diagnostics?.pipeline.producer.state ?? "UNKNOWN")} ·
              provider{" "}
              {observabilityLabel(diagnostics?.pipeline.producer.provider_status ?? "UNKNOWN")} ·
              inference batch{" "}
              {observabilityLabel(diagnostics?.pipeline.inference.state ?? "UNKNOWN")} · container{" "}
              {diagnostics?.pipeline.inference.container_status ?? "UNKNOWN"} · publisher{" "}
              {observabilityLabel(diagnostics?.pipeline.publisher.state ?? "UNKNOWN")}
            </small>
            <small>
              {diagnostics?.pipeline.reason_codes.map(reasonLabel).join(" ") ||
                (diagnosticsUnavailable
                  ? "Monitoring API không khả dụng; health giữ UNKNOWN."
                  : "Không dùng trạng thái container đơn lẻ để kết luận HEALTHY.")}
            </small>
            <small>
              Status report: {formatUtcAndLocal(diagnostics?.pipeline.reported_at_utc ?? null)} ·
              age {formatAge(diagnostics?.pipeline.reporting_age_seconds ?? null)}
            </small>
          </article>
          <article className="live-observability-card">
            <span className="live-summary-label">Integrity · Completeness</span>
            <strong
              className={`status-text ${(diagnostics?.integrity.state ?? "UNKNOWN").toLowerCase()}`}
            >
              Integrity {observabilityLabel(diagnostics?.integrity.state ?? "UNKNOWN")}
            </strong>
            <small>
              {diagnostics?.integrity.record_count ?? "?"} forecasts · completeness{" "}
              {observabilityLabel(diagnostics?.completeness.state ?? "UNKNOWN")} · expected 63
              locations
            </small>
            <small>
              {diagnostics?.completeness.reason_code
                ? reasonLabel(diagnostics.completeness.reason_code)
                : diagnostics?.integrity.reason_code
                  ? reasonLabel(diagnostics.integrity.reason_code)
                  : "Checksum/schema đã xác minh; completeness chỉ PASS khi telemetry chứng minh đủ slots."}
            </small>
          </article>
        </div>
      </section>

      {liveData && liveData.state !== "UNAVAILABLE" && summary && liveData.snapshot && (
        <>
          <div className="live-summary-grid">
            <section className="live-summary-card">
              <span className="live-summary-label">Forecast ở target gần nhất</span>
              <strong>
                {nextForecast ? `${nextForecast.prediction_temperature_c.toFixed(1)} °C` : "—"}
              </strong>
              <small>
                {nextForecast
                  ? `${locationId} · target ${formatUtc(nextForecast.target_time_utc)}`
                  : "Chưa có forecast để tóm tắt"}
              </small>
            </section>
            <section className="live-summary-card">
              <span className="live-summary-label">T+2h forecast horizon</span>
              <strong>2 giờ</strong>
              <small>Khoảng feature_time → target_time trong model contract</small>
            </section>
            <section className="live-summary-card">
              <span className="live-summary-label">Thời gian còn lại đến target</span>
              <strong>
                {nextForecast ? formatCountdown(nextForecast.target_time_utc, nowMs) : "—"}
              </strong>
              <small>Đếm từ đồng hồ hiện tại; có thể khác horizon T+2h</small>
            </section>
            <section className="live-summary-card">
              <span className="live-summary-label">Snapshot Delta</span>
              <strong>
                v{liveData.snapshot.delta_table_version} ·{" "}
                {liveData.snapshot.historical_forecast_count} forecast
              </strong>
              <small>{liveData.snapshot.snapshot_id}</small>
            </section>
          </div>

          <section className="panel live-provenance-panel">
            <div className="panel-head">
              <div>
                <h2 className="panel-title">Source freshness & model provenance</h2>
                <p className="panel-subtitle">
                  Snapshot integrity được kiểm tra server-side trước khi trả cho dashboard.
                </p>
              </div>
              <span className={`live-state-chip ${liveData.state.toLowerCase()}`}>
                {statusLabel(liveData.state)}
              </span>
            </div>
            <div className="evidence-grid">
              <Evidence label="Dashboard source mode" value={liveData.source_mode} />
              <Evidence
                label="Snapshot exported UTC"
                value={formatUtcAndLocal(liveData.snapshot.snapshot_exported_at_utc)}
              />
              <Evidence
                label="V2 pointer published UTC"
                value={formatUtcAndLocal(liveData.snapshot.pointer_published_at_utc)}
              />
              <Evidence
                label="Delta commit UTC / local"
                value={formatUtcAndLocal(liveData.snapshot.delta_commit_at_utc)}
              />
              <Evidence
                label="Latest source timestamp UTC"
                value={formatUtcAndLocal(summary.freshness.latest_source_timestamp_utc)}
              />
              <Evidence
                label="Latest source retrieval UTC"
                value={formatUtcAndLocal(summary.freshness.latest_source_retrieved_at_utc)}
              />
              <Evidence
                label="Dashboard read UTC / local"
                value={formatUtcAndLocal(liveData.received_at_utc)}
              />
              <Evidence
                label="Snapshot age"
                value={formatAge(liveData.freshness?.snapshot_age_seconds ?? null)}
              />
              <Evidence
                label="Source data age"
                value={formatAge(liveData.freshness?.source_age_seconds ?? null)}
              />
              <Evidence
                label="Source retrieval age"
                value={formatAge(liveData.freshness?.source_retrieval_age_seconds ?? null)}
              />
              <Evidence
                label="Delta commit age"
                value={formatAge(liveData.freshness?.delta_commit_age_seconds ?? null)}
              />
              <Evidence
                label="Provider / model"
                value={`${summary.source.provider} · ${summary.source.provider_model}`}
              />
              <Evidence label="Run ID" value={summary.run_id} mono />
              <Evidence label="Input topic" value={summary.source.topic} mono />
              <Evidence label="Provider endpoint" value={summary.source.provider_endpoint} mono />
              <Evidence label="Execution origin" value={summary.source.execution_origin} />
              <Evidence label="Reference semantics" value={summary.source.reference_semantics} />
              <Evidence label="Model SHA-256" value={summary.model_contract.model_sha256} mono />
              <Evidence
                label="Feature list SHA-256"
                value={summary.model_contract.feature_list_sha256}
                mono
              />
              <Evidence
                label="Pointer SHA-256"
                value={liveData.integrity.pointer_sha256 ?? "—"}
                mono
              />
              <Evidence
                label="Manifest SHA-256"
                value={liveData.integrity.manifest_sha256 ?? "—"}
                mono
              />
              <Evidence
                label="Summary SHA-256"
                value={liveData.integrity.summary_sha256 ?? "—"}
                mono
              />
              <Evidence
                label="Latest cycle completeness"
                value={`${summary.latest_cycle.state} · ${summary.latest_cycle.observed_location_count}/${summary.latest_cycle.expected_location_count}`}
              />
            </div>
          </section>

          {locations.length > 0 && (
            <section className="panel live-timeline-panel">
              <div className="panel-head live-location-head">
                <div>
                  <h2 className="panel-title">Forecast timeline theo địa điểm</h2>
                  <p className="panel-subtitle">
                    Đã tải {timelineRows.length} trên {timelinePage?.historical_record_count ?? 0}{" "}
                    forecast lịch sử đã xác minh; có thể tải tiếp các trang cũ.
                  </p>
                </div>
                <label className="live-location-select">
                  <span>Location ID</span>
                  <select
                    value={locationId}
                    onChange={(event) => setSelectedLocation(event.target.value)}
                  >
                    {locations.map((id) => (
                      <option key={id} value={id}>
                        {id}
                      </option>
                    ))}
                  </select>
                </label>
              </div>
              {timelineLoading && (
                <p className="panel-subtitle" role="status">
                  Đang tải trang timeline đã xác minh…
                </p>
              )}
              {timelineError && (
                <div className="live-status-banner unavailable" role="alert">
                  <strong>Không tải được timeline</strong>
                  <span>
                    Snapshot có thể đã đổi hoặc R2 chưa phản hồi. Hãy tải lại trang mới nhất để đồng
                    bộ phiên bản.
                  </span>
                  <button type="button" onClick={() => setTimelineRetry((value) => value + 1)}>
                    Thử lại trang mới nhất
                  </button>
                </div>
              )}
              {!timelineLoading && !timelineError && timelineRows.length === 0 && (
                <p className="panel-subtitle">
                  Chưa có forecast lịch sử cho địa điểm này trong snapshot đã xác minh.
                </p>
              )}
              <ol className="live-timeline">
                {timelineRows.map((forecast) => (
                  <ForecastTimelineItem
                    key={forecast.forecast_id}
                    forecast={forecast}
                    nowMs={nowMs}
                  />
                ))}
              </ol>
              {timelinePage?.next_cursor && !timelineError && (
                <button
                  className="live-refresh-button"
                  type="button"
                  onClick={() => void loadOlderTimeline()}
                  disabled={timelineLoadingOlder}
                >
                  {timelineLoadingOlder ? "Đang tải lịch sử cũ…" : "Tải forecast cũ hơn"}
                </button>
              )}
            </section>
          )}
        </>
      )}
    </div>
  );
}

function ForecastTimelineItem({
  forecast,
  nowMs,
}: {
  forecast: LiveWeatherForecast;
  nowMs: number;
}) {
  return (
    <li className="live-timeline-item">
      <div className="live-timeline-marker" />
      <article className="live-forecast-card">
        <header className="live-forecast-head">
          <div>
            <span className="eyebrow">Target time · {formatUtc(forecast.target_time_utc)}</span>
            <h3>{forecast.prediction_temperature_c.toFixed(1)} °C</h3>
          </div>
          <span className="live-countdown">{formatCountdown(forecast.target_time_utc, nowMs)}</span>
        </header>
        <p className="live-horizon-note">
          T+{forecast.forecast_horizon_hours}h từ feature đến target · lead time lúc inference{" "}
          {Math.round(forecast.forecast_lead_seconds / 60)} phút
        </p>
        <div className="evidence-grid compact-evidence">
          <Evidence label="Feature time UTC" value={formatUtc(forecast.feature_time_utc)} />
          <Evidence label="Inference UTC" value={formatUtc(forecast.inference_time_utc)} />
          <Evidence label="Persisted UTC" value={formatUtc(forecast.forecast_persisted_at_utc)} />
          <Evidence
            label="Source retrieved UTC"
            value={formatUtc(forecast.source_retrieved_at_utc)}
          />
          <Evidence label="Forecast ID" value={forecast.forecast_id} mono />
          <Evidence label="Source event ID" value={forecast.source_event_id} mono />
          <Evidence label="Persistence receipt" value={forecast.persistence_receipt_kind} />
          <Evidence
            label="Receipt record SHA-256"
            value={forecast.persistence_record_sha256}
            mono
          />
        </div>
      </article>
    </li>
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
