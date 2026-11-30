"use client";

import { useCallback, useEffect, useMemo, useState } from "react";
import {
  type LiveWeatherObservability,
  LiveWeatherObservabilitySchema,
} from "@/lib/live-weather-observability-schema";
import {
  type LiveWeatherEnvelope,
  LiveWeatherEnvelopeSchema,
  type LiveWeatherForecast,
} from "@/lib/live-weather-schema";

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

function statusLabel(state: LiveWeatherEnvelope["state"]): string {
  if (state === "FRESH") return "FRESH";
  if (state === "STALE") return "STALE";
  if (state === "EMPTY") return "EMPTY";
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

function unavailableReasonLabel(
  reason: Extract<LiveWeatherEnvelope, { state: "UNAVAILABLE" }>["reason"],
): string {
  switch (reason) {
    case "SNAPSHOT_NOT_PUBLISHED":
      return "Chưa có current snapshot được xuất bản.";
    case "INTEGRITY_FAILURE":
      return "Snapshot thiếu hoặc không qua xác minh integrity.";
    case "SOURCE_CONFIGURATION_INVALID":
      return "Cấu hình source của dashboard không hợp lệ.";
    case "R2_CREDENTIALS_NOT_CONFIGURED":
      return "R2 source chưa được cấu hình credentials phía server.";
    case "R2_CONFIGURATION_INVALID":
      return "R2 endpoint hoặc bucket cấu hình không hợp lệ.";
    case "R2_UNAUTHORIZED":
      return "R2 từ chối quyền đọc snapshot.";
    case "R2_TIMEOUT":
      return "R2 không phản hồi trong thời gian cho phép.";
    case "R2_UNAVAILABLE":
      return "R2 hiện không khả dụng.";
  }
}

export function LiveWeatherPanel() {
  const [envelope, setEnvelope] = useState<LiveWeatherEnvelope | null>(null);
  const [diagnostics, setDiagnostics] = useState<LiveWeatherObservability | null>(null);
  const [diagnosticsUnavailable, setDiagnosticsUnavailable] = useState(false);
  const [loading, setLoading] = useState(true);
  const [refreshing, setRefreshing] = useState(false);
  const [selectedLocation, setSelectedLocation] = useState("");
  const [nowMs, setNowMs] = useState(() => Date.now());
  const [requestError, setRequestError] = useState(false);

  const refresh = useCallback(async () => {
    setRefreshing(true);
    const results = await Promise.allSettled([
      fetch("/api/live-weather", {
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
        setEnvelope(LiveWeatherEnvelopeSchema.parse(await snapshotResult.value.json()));
        setRequestError(false);
      } catch {
        setEnvelope(null);
        setRequestError(true);
      }
    } else {
      setEnvelope(null);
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

  const forecasts = envelope && envelope.state !== "UNAVAILABLE" ? envelope.snapshot.forecasts : [];
  const locations = useMemo(
    () => [...new Set(forecasts.map((forecast) => forecast.location_id))].sort(),
    [forecasts],
  );
  const locationId = locations.includes(selectedLocation) ? selectedLocation : (locations[0] ?? "");
  const locationForecasts = useMemo(
    () =>
      forecasts
        .filter((forecast) => forecast.location_id === locationId)
        .slice()
        .sort((a, b) => Date.parse(a.target_time_utc) - Date.parse(b.target_time_utc)),
    [forecasts, locationId],
  );
  const nextForecast =
    locationForecasts.find((forecast) => Date.parse(forecast.target_time_utc) >= nowMs) ??
    locationForecasts.at(-1) ??
    null;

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

      {loading && !envelope ? (
        <section className="live-status-banner unavailable" role="status">
          <strong>Đang kiểm tra snapshot live</strong>
          <span>
            Dashboard chỉ đọc snapshot đã xuất bản; không kết nối Azure trực tiếp từ trình duyệt.
          </span>
        </section>
      ) : requestError && !envelope ? (
        <section className="live-status-banner unavailable" role="status">
          <strong>UNAVAILABLE · Không lấy được phản hồi từ dashboard API</strong>
          <span>Không giữ trạng thái FRESH cũ và không tạo dữ liệu thay thế.</span>
        </section>
      ) : envelope?.state === "UNAVAILABLE" ? (
        <section className="live-status-banner unavailable" role="status">
          <strong>UNAVAILABLE · Chưa có snapshot live khả dụng</strong>
          <span>
            {unavailableReasonLabel(envelope.reason)} Source mode: {envelope.source_mode}. Không
            hiển thị dữ liệu thay thế và không suy ra health của pipeline.
          </span>
        </section>
      ) : envelope?.state === "EMPTY" ? (
        <section className="live-status-banner empty" role="status">
          <strong>EMPTY · Delta version hiện tại không có forecast</strong>
          <span>Snapshot đã xác minh nhưng không chứa forecast record nào.</span>
        </section>
      ) : envelope?.state === "STALE" ? (
        <section className="live-status-banner stale" role="status">
          <strong>STALE · Snapshot hoặc nguồn dữ liệu đã quá 90 phút</strong>
          <span>
            Dữ liệu cũ được giữ để kiểm tra provenance và được đánh dấu rõ, không xem là live hiện
            tại.
          </span>
        </section>
      ) : envelope?.state === "FRESH" ? (
        <section className="live-status-banner fresh" role="status">
          <strong>FRESH · Snapshot và source timestamps còn trong giới hạn 90 phút</strong>
          <span>
            Freshness phản ánh tuổi snapshot cùng tuổi dữ liệu nguồn; không phải health check của
            container.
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

      {envelope && envelope.state !== "UNAVAILABLE" && (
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
                v{envelope.snapshot.delta_table_version} · {envelope.snapshot.record_count} forecast
              </strong>
              <small>{envelope.snapshot.snapshot_id}</small>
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
              <span className={`live-state-chip ${envelope.state.toLowerCase()}`}>
                {statusLabel(envelope.state)}
              </span>
            </div>
            <div className="evidence-grid">
              <Evidence label="Dashboard source mode" value={envelope.source_mode} />
              <Evidence
                label="Snapshot exported UTC"
                value={formatUtcAndLocal(envelope.snapshot.snapshot_exported_at_utc)}
              />
              <Evidence
                label="Delta commit UTC / local"
                value={formatUtcAndLocal(envelope.snapshot.delta_commit_at_utc)}
              />
              <Evidence
                label="Latest source timestamp UTC"
                value={formatUtcAndLocal(envelope.snapshot.latest_source_timestamp_utc)}
              />
              <Evidence
                label="Latest source retrieval UTC"
                value={formatUtcAndLocal(envelope.snapshot.latest_source_retrieved_at_utc)}
              />
              <Evidence
                label="Dashboard read UTC / local"
                value={formatUtcAndLocal(envelope.received_at_utc)}
              />
              <Evidence
                label="Snapshot age"
                value={formatAge(envelope.freshness.snapshot_age_seconds)}
              />
              <Evidence
                label="Source data age"
                value={formatAge(envelope.freshness.source_age_seconds)}
              />
              <Evidence
                label="Source retrieval age"
                value={formatAge(envelope.freshness.source_retrieval_age_seconds)}
              />
              <Evidence
                label="Provider / model"
                value={`${envelope.snapshot.source.provider} · ${envelope.snapshot.source.provider_model}`}
              />
              <Evidence label="Run ID" value={envelope.snapshot.run_id} mono />
              <Evidence label="Input topic" value={envelope.snapshot.source.topic} mono />
              <Evidence
                label="Provider endpoint"
                value={envelope.snapshot.source.provider_endpoint}
                mono
              />
              <Evidence
                label="Execution origin"
                value={envelope.snapshot.source.execution_origin}
              />
              <Evidence
                label="Reference semantics"
                value={envelope.snapshot.source.reference_semantics}
              />
              <Evidence
                label="Model SHA-256"
                value={envelope.snapshot.model_contract.model_sha256}
                mono
              />
              <Evidence
                label="Feature list SHA-256"
                value={envelope.snapshot.model_contract.feature_list_sha256}
                mono
              />
              <Evidence label="Snapshot SHA-256" value={envelope.integrity.snapshot_sha256} mono />
              <Evidence label="Manifest SHA-256" value={envelope.integrity.manifest_sha256} mono />
            </div>
          </section>

          {locations.length > 0 && (
            <section className="panel live-timeline-panel">
              <div className="panel-head live-location-head">
                <div>
                  <h2 className="panel-title">Forecast timeline theo địa điểm</h2>
                  <p className="panel-subtitle">
                    Chỉ liệt kê forecast có trong snapshot. Location ID giữ nguyên định danh nguồn.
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
              <ol className="live-timeline">
                {locationForecasts.map((forecast) => (
                  <ForecastTimelineItem
                    key={forecast.forecast_id}
                    forecast={forecast}
                    nowMs={nowMs}
                  />
                ))}
              </ol>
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
