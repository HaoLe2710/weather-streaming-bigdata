"use client";

import {
  Activity,
  AlertTriangle,
  CheckCircle2,
  CircleHelp,
  Clock3,
  Database,
  RefreshCw,
} from "lucide-react";
import { useCallback, useEffect, useState } from "react";
import { Button } from "@/components/ui/button";
import {
  type PublicMonitoringSummary,
  PublicMonitoringSummarySchema,
} from "@/lib/public-monitoring-schema";

type ReadState = "loading" | "ready" | "unavailable";

function tone(value: string): string {
  if (["HEALTHY", "FRESH", "CURRENT", "PASS", "AVAILABLE"].includes(value)) return "healthy";
  if (["DEGRADED", "SOURCE_STALE", "SNAPSHOT_STALE", "DELIVERY_LAGGING"].includes(value))
    return "warning";
  if (["UNAVAILABLE", "INTEGRITY_ERROR", "FAIL"].includes(value)) return "error";
  return "unknown";
}

function label(value: string): string {
  const labels: Record<string, string> = {
    HEALTHY: "Khỏe theo telemetry",
    DEGRADED: "Suy giảm",
    UNKNOWN: "Chưa xác định",
    FRESH: "Mới",
    SOURCE_STALE: "Nguồn dữ liệu cũ",
    SNAPSHOT_STALE: "Snapshot cũ",
    EMPTY: "Không có forecast",
    UNAVAILABLE: "Không khả dụng",
    CURRENT: "Đã đồng bộ",
    DELIVERY_LAGGING: "Đang chậm phát hành",
    PASS: "Đạt kiểm tra integrity",
    INTEGRITY_ERROR: "Lỗi integrity",
    AVAILABLE: "Có telemetry",
  };
  return labels[value] ?? value;
}

function stamp(value: string | null): string {
  if (!value) return "Chưa có bằng chứng";
  const date = new Date(value);
  if (!Number.isFinite(date.getTime())) return "Thời điểm không hợp lệ";
  return `${date.toLocaleString("vi-VN", { timeZone: "UTC", hour12: false })} UTC`;
}

function age(value: number | null): string {
  if (value === null) return "Chưa có bằng chứng";
  if (value < 60) return `${Math.floor(value)} giây`;
  if (value < 3600) return `${Math.floor(value / 60)} phút`;
  return `${(value / 3600).toFixed(1)} giờ`;
}

function safeCount(value: number | null): string {
  return value === null ? "—" : value.toLocaleString("en-US");
}

function StatePill({ value }: { value: string }) {
  return <span className={`status-pill ${tone(value)}`}>{label(value)}</span>;
}

function ComponentStatus({
  title,
  state,
  reason,
  observedAt,
  ageSeconds,
  note,
}: {
  title: string;
  state: string;
  reason: string | null;
  observedAt: string | null;
  ageSeconds: number | null;
  note?: string;
}) {
  return (
    <div className="panel public-monitoring-component">
      <div className="panel-head">
        <h3 className="panel-title">{title}</h3>
        <StatePill value={state} />
      </div>
      <p className="panel-subtitle">
        Quan sát: {stamp(observedAt)} · tuổi telemetry {age(ageSeconds)}
      </p>
      {reason && <code className="public-monitoring-reason">{reason}</code>}
      {note && <p className="public-monitoring-detail">{note}</p>}
    </div>
  );
}

export function MonitoringPanel() {
  const [summary, setSummary] = useState<PublicMonitoringSummary | null>(null);
  const [readState, setReadState] = useState<ReadState>("loading");
  const [refreshing, setRefreshing] = useState(false);
  const [readAt, setReadAt] = useState<string | null>(null);

  const refresh = useCallback(async (signal?: AbortSignal) => {
    setRefreshing(true);
    try {
      const response = await fetch("/api/monitoring", { cache: "no-store", signal });
      const parsed = PublicMonitoringSummarySchema.safeParse(await response.json());
      if (!parsed.success) throw new Error("PUBLIC_MONITORING_RESPONSE_INVALID");
      setSummary(parsed.data);
      setReadAt(new Date().toISOString());
      setReadState("ready");
    } catch {
      if (!signal?.aborted) {
        setSummary(null);
        setReadAt(new Date().toISOString());
        setReadState("unavailable");
      }
    } finally {
      if (!signal?.aborted) setRefreshing(false);
    }
  }, []);

  useEffect(() => {
    const controller = new AbortController();
    void refresh(controller.signal);
    const timer = window.setInterval(() => void refresh(), 60_000);
    return () => {
      controller.abort();
      window.clearInterval(timer);
    };
  }, [refresh]);

  const retry = () => void refresh();

  return (
    <div className="content-stack">
      <div className="page-heading">
        <div>
          <span className="eyebrow">Public read-only · R2 delivery sidecar</span>
          <h1>System Monitoring</h1>
          <p>
            Tóm tắt telemetry được xác minh từ snapshot và status sidecar. Freshness dữ liệu,
            delivery, component health và integrity được hiển thị riêng; container RUNNING không tự
            chứng minh pipeline khỏe.
          </p>
        </div>
        <div className="heading-actions">
          <Button variant="outline" onClick={retry} disabled={refreshing}>
            <RefreshCw size={14} className={refreshing ? "spin" : ""} />
            Làm mới
          </Button>
        </div>
      </div>

      {readState === "loading" && (
        <div className="empty-state" role="status">
          <span className="empty-icon">
            <RefreshCw className="spin" size={17} />
          </span>
          <p>Đang đọc monitoring summary công khai…</p>
        </div>
      )}

      {readState === "unavailable" && (
        <section className="empty-state" role="status">
          <span className="empty-icon">
            <CircleHelp size={18} />
          </span>
          <h2>Monitoring chưa khả dụng</h2>
          <p>
            Không đọc được summary từ nguồn telemetry. Trạng thái pipeline được giữ là UNKNOWN;
            không suy diễn từ trạng thái Worker hoặc dữ liệu forecast cũ.
          </p>
          {readAt && <span className="table-meta">Lần thử đọc UTC: {stamp(readAt)}</span>}
          <Button variant="outline" onClick={retry} disabled={refreshing}>
            Thử lại
          </Button>
        </section>
      )}

      {summary && (
        <>
          {summary.telemetry_status !== "AVAILABLE" && (
            <section className="public-monitoring-notice" role="status">
              {summary.telemetry_status === "UNAVAILABLE" ? (
                <AlertTriangle size={16} aria-hidden="true" />
              ) : (
                <CircleHelp size={16} aria-hidden="true" />
              )}
              <span>
                Telemetry: <StatePill value={summary.telemetry_status} />
                {summary.telemetry_reason_code && (
                  <>
                    {" "}
                    · lý do <code>{summary.telemetry_reason_code}</code>
                  </>
                )}
              </span>
            </section>
          )}

          <section className="public-monitoring-grid" aria-label="Tóm tắt trạng thái">
            <article className="panel public-monitoring-card">
              <div className="panel-head">
                <h2 className="panel-title">
                  <Clock3 size={15} /> Data freshness
                </h2>
                <StatePill value={summary.data_freshness.state} />
              </div>
              <p className="panel-subtitle">
                Tuổi source {age(summary.data_freshness.source_age_seconds)} · snapshot{" "}
                {age(summary.data_freshness.snapshot_age_seconds)}
              </p>
              <div className="public-monitoring-reasons">
                {summary.data_freshness.reason_codes.map((code) => (
                  <code key={code}>{code}</code>
                ))}
                {summary.data_freshness.reason_codes.length === 0 && (
                  <span>Không có lý do cảnh báo từ freshness.</span>
                )}
              </div>
              <p className="public-monitoring-detail">
                Ngưỡng hiện hành:{" "}
                {summary.data_freshness.max_age_seconds === null
                  ? "chưa xác định"
                  : `${summary.data_freshness.max_age_seconds} giây`}
                .
              </p>
            </article>

            <article className="panel public-monitoring-card">
              <div className="panel-head">
                <h2 className="panel-title">
                  <Activity size={15} /> Pipeline health
                </h2>
                <StatePill value={summary.pipeline.state} />
              </div>
              <p className="panel-subtitle">
                Telemetry report: {stamp(summary.pipeline.reported_at_utc)} · tuổi{" "}
                {age(summary.pipeline.reporting_age_seconds)}
              </p>
              <div className="public-monitoring-reasons">
                {summary.pipeline.reason_codes.map((code) => (
                  <code key={code}>{code}</code>
                ))}
                {summary.pipeline.reason_codes.length === 0 && (
                  <span>Không có diagnostic reason từ pipeline.</span>
                )}
              </div>
            </article>

            <article className="panel public-monitoring-card">
              <div className="panel-head">
                <h2 className="panel-title">
                  <Database size={15} /> Forecast delivery
                </h2>
                <StatePill value={summary.delivery.state} />
              </div>
              <div className="public-monitoring-kv">
                <span>Delta quan sát / R2</span>
                <strong>
                  {safeCount(summary.delivery.observed_delta_version)} /{" "}
                  {safeCount(summary.delivery.published_delta_version)}
                </strong>
                <span>Forecast records</span>
                <strong>{safeCount(summary.integrity.record_count)}</strong>
                <span>Giao thành công gần nhất</span>
                <strong>{stamp(summary.delivery.last_successful_delivery_at_utc)}</strong>
                <span>Xác nhận pointer gần nhất</span>
                <strong>{stamp(summary.delivery.last_pointer_confirmed_at_utc)}</strong>
              </div>
            </article>

            <article className="panel public-monitoring-card">
              <div className="panel-head">
                <h2 className="panel-title">
                  <CheckCircle2 size={15} /> Data integrity
                </h2>
                <StatePill value={summary.integrity.state} />
              </div>
              <p className="panel-subtitle">
                Completeness: <StatePill value={summary.completeness.state} /> ·{" "}
                {safeCount(summary.completeness.producer_unique_location_hour_keys)} /{" "}
                {summary.completeness.expected_locations} location-hour keys
              </p>
              <div className="public-monitoring-kv">
                <span>Events delivered</span>
                <strong>{safeCount(summary.completeness.producer_events_delivered)}</strong>
                <span>Inference / new forecasts</span>
                <strong>
                  {safeCount(summary.completeness.inference_counts.predicted_rows)} /{" "}
                  {safeCount(summary.completeness.inference_counts.new_forecast_rows)}
                </strong>
              </div>
              {summary.integrity.reason_code && (
                <code className="public-monitoring-reason">{summary.integrity.reason_code}</code>
              )}
            </article>
          </section>

          <section className="public-monitoring-components" aria-label="Trạng thái thành phần">
            <ComponentStatus
              title="Producer"
              state={summary.pipeline.producer.state}
              reason={summary.pipeline.producer.reason_code}
              observedAt={summary.pipeline.producer.observed_at_utc}
              ageSeconds={summary.pipeline.producer.age_seconds}
            />
            <ComponentStatus
              title="Provider"
              state={summary.pipeline.producer.provider_status}
              reason={summary.pipeline.producer.provider_reason_code}
              observedAt={summary.pipeline.producer.observed_at_utc}
              ageSeconds={summary.pipeline.producer.age_seconds}
              note={
                summary.pipeline.producer.provider_status === "UNKNOWN"
                  ? "Không có bằng chứng poll mới; safe-hour cache skip không được coi là lỗi provider."
                  : undefined
              }
            />
            <ComponentStatus
              title="Spark inference"
              state={summary.pipeline.inference.state}
              reason={summary.pipeline.inference.reason_code}
              observedAt={summary.pipeline.inference.observed_at_utc}
              ageSeconds={summary.pipeline.inference.age_seconds}
              note={`Container: ${summary.pipeline.inference.container_status}. Trạng thái container không thay thế bằng chứng batch.`}
            />
            <ComponentStatus
              title="Snapshot publisher"
              state={summary.pipeline.publisher.state}
              reason={summary.pipeline.publisher.reason_code}
              observedAt={summary.pipeline.publisher.observed_at_utc}
              ageSeconds={summary.pipeline.publisher.age_seconds}
            />
          </section>

          <section className="public-monitoring-notice">
            <AlertTriangle size={16} aria-hidden="true" />
            <span>
              Nguồn hiện tại không phát alert records riêng (
              <code>{summary.alert_records_status}</code>). Các reason code ở trên là diagnostics đã
              allowlist, không phải danh sách alert events.
            </span>
          </section>

          <p className="table-meta">
            Dashboard đọc lúc {stamp(summary.observed_at_utc)} · run <code>{summary.run_id}</code> ·
            refresh mỗi 60 giây.
          </p>
        </>
      )}
    </div>
  );
}
