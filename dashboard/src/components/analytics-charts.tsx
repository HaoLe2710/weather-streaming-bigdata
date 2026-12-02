"use client";

import type { EChartsOption } from "echarts";
import dynamic from "next/dynamic";
import { useCallback, useEffect, useMemo, useState } from "react";
import { formatNumber, formatUtc } from "@/lib/analytics";
import type { AnalyticsBootstrap, AnalyticsRow, LocationRecord } from "@/lib/analytics-schema";

const CHART_INITIALIZATION_TIMEOUT_MS = 20_000;

const EChart = dynamic(
  () => import("@/components/safe-echarts").then((module) => module.SafeECharts),
  {
    ssr: false,
    loading: () => (
      <div className="chart-loading" role="status">
        Đang dựng biểu đồ…
      </div>
    ),
  },
);

const palette = {
  blue: "#286cb6",
  teal: "#11847e",
  amber: "#c68a2a",
  ink: "#556c84",
  red: "#bd5257",
};

export function ChartPanel({
  title,
  subtitle,
  option,
  className = "",
  height = "chart-box",
  alt,
  onEvents,
  action,
}: {
  title: string;
  subtitle?: string;
  option: EChartsOption;
  className?: string;
  height?: string;
  alt: string;
  onEvents?: Record<string, (event: unknown) => void>;
  action?: React.ReactNode;
}) {
  const series = Array.isArray(option.series)
    ? option.series
    : option.series
      ? [option.series]
      : [];
  const hasData = series.some(
    (item) =>
      typeof item === "object" &&
      item !== null &&
      "data" in item &&
      Array.isArray(item.data) &&
      item.data.length > 0,
  );
  const visibleOption: EChartsOption = useMemo(
    () =>
      hasData
        ? option
        : {
            ...option,
            title: {
              text: "Không có dữ liệu trong phạm vi hiện tại",
              left: "center",
              top: "middle",
              textStyle: { color: "#8795a5", fontSize: 12, fontWeight: 500 },
            },
          },
    [hasData, option],
  );
  const [chartReady, setChartReady] = useState(false);
  const [chartTimedOut, setChartTimedOut] = useState(false);
  const markChartReady = useCallback(() => {
    setChartReady(true);
    setChartTimedOut(false);
  }, []);

  useEffect(() => {
    if (chartReady) return;
    const timeout = window.setTimeout(
      () => setChartTimedOut(true),
      CHART_INITIALIZATION_TIMEOUT_MS,
    );
    return () => window.clearTimeout(timeout);
  }, [chartReady]);

  return (
    <section className={`panel ${className}`}>
      <div className="panel-head">
        <div>
          <h2 className="panel-title">{title}</h2>
          {subtitle && <p className="panel-subtitle">{subtitle}</p>}
        </div>
        {action && <div className="panel-action">{action}</div>}
      </div>
      <div className={height}>
        {chartTimedOut ? (
          <div className="chart-loading" role="status">
            Không thể khởi tạo biểu đồ. Dữ liệu vẫn được giữ nguyên; vui lòng thử tải lại trang.
          </div>
        ) : (
          <EChart
            option={visibleOption}
            onEvents={onEvents}
            onChartReady={markChartReady}
            onChartError={() => setChartTimedOut(true)}
            style={{ height: "100%", width: "100%" }}
          />
        )}
      </div>
      <p className="chart-alt">Mô tả dữ liệu: {alt}</p>
    </section>
  );
}

function baseOption(): EChartsOption {
  return {
    animation: false,
    textStyle: {
      color: "#72849a",
      fontFamily: "Inter, ui-sans-serif, system-ui, sans-serif",
      fontSize: 10,
    },
    grid: { left: 48, right: 18, top: 28, bottom: 42, containLabel: false },
    tooltip: {
      trigger: "axis",
      confine: true,
      borderColor: "#dce5ef",
      backgroundColor: "#fff",
      textStyle: { color: "#263c55", fontSize: 11 },
    },
    aria: { enabled: true },
  };
}

function groupEvaluated(rows: AnalyticsRow[]): Map<string, AnalyticsRow[]> {
  const grouped = new Map<string, AnalyticsRow[]>();
  for (const row of rows) {
    if (row.status !== "EVALUATED") continue;
    const key = row.target_time;
    const values = grouped.get(key) ?? [];
    values.push(row);
    grouped.set(key, values);
  }
  return grouped;
}

function average(values: number[]): number | null {
  return values.length ? values.reduce((sum, value) => sum + value, 0) / values.length : null;
}

export function temperatureTimelineOption(rows: AnalyticsRow[]): EChartsOption {
  const grouped = groupEvaluated(rows);
  const hours = [...grouped.keys()].sort();
  const means = (field: "model_prediction_c" | "persistence_prediction_c" | "reference_c") =>
    hours.map((hour) => average((grouped.get(hour) ?? []).map((row) => row[field])));
  return {
    ...baseOption(),
    legend: { top: 0, right: 4, itemWidth: 12, itemHeight: 7, textStyle: { fontSize: 10 } },
    xAxis: {
      type: "category",
      data: hours,
      boundaryGap: false,
      axisLabel: {
        formatter: (value: string) => value.slice(5, 16).replace("T", " "),
        interval: Math.max(0, Math.floor(hours.length / 7) - 1),
        rotate: 18,
      },
    },
    yAxis: {
      type: "value",
      name: "°C",
      scale: true,
      axisLabel: { formatter: (value: number) => `${value.toFixed(0)}°` },
      splitLine: { lineStyle: { color: "#edf1f5" } },
    },
    series: [
      {
        name: "XGBoost",
        type: "line",
        data: means("model_prediction_c"),
        showSymbol: false,
        lineStyle: { width: 2.2, color: palette.blue },
        itemStyle: { color: palette.blue },
      },
      {
        name: "Persistence",
        type: "line",
        data: means("persistence_prediction_c"),
        showSymbol: false,
        lineStyle: { width: 1.8, color: palette.ink },
        itemStyle: { color: palette.ink },
      },
      {
        name: "ECMWF IFS reference",
        type: "line",
        data: means("reference_c"),
        showSymbol: false,
        lineStyle: { width: 1.7, type: "dashed", color: palette.teal },
        itemStyle: { color: palette.teal },
      },
    ],
  };
}

export function hourlyErrorOption(rows: AnalyticsRow[]): EChartsOption {
  const grouped = groupEvaluated(rows);
  const hours = [...grouped.keys()].sort();
  const mae = (field: "model_abs_error_c" | "persistence_abs_error_c") =>
    hours.map((hour) => average((grouped.get(hour) ?? []).map((row) => row[field])));
  return {
    ...baseOption(),
    legend: { top: 0, right: 4, itemWidth: 12, itemHeight: 7, textStyle: { fontSize: 10 } },
    xAxis: {
      type: "category",
      data: hours,
      axisLabel: {
        formatter: (value: string) => value.slice(5, 16).replace("T", " "),
        interval: Math.max(0, Math.floor(hours.length / 7) - 1),
        rotate: 18,
      },
    },
    yAxis: {
      type: "value",
      name: "MAE °C",
      min: 0,
      splitLine: { lineStyle: { color: "#edf1f5" } },
    },
    series: [
      {
        name: "XGBoost MAE",
        type: "line",
        data: mae("model_abs_error_c"),
        showSymbol: false,
        lineStyle: { color: palette.blue, width: 2 },
      },
      {
        name: "Persistence MAE",
        type: "line",
        data: mae("persistence_abs_error_c"),
        showSymbol: false,
        lineStyle: { color: palette.ink, width: 2 },
      },
    ],
  };
}

function histogram(values: number[], binWidth = 0.5) {
  if (!values.length) return { labels: [] as string[], counts: [] as number[] };
  const min = Math.floor(Math.min(...values) / binWidth) * binWidth;
  const max = Math.ceil(Math.max(...values) / binWidth) * binWidth;
  const count = Math.max(1, Math.round((max - min) / binWidth));
  const bins = new Array(count).fill(0) as number[];
  for (const value of values) {
    const index = Math.min(count - 1, Math.max(0, Math.floor((value - min) / binWidth)));
    bins[index] += 1;
  }
  return {
    labels: bins.map(
      (_, index) =>
        `${(min + index * binWidth).toFixed(1)}–${(min + (index + 1) * binWidth).toFixed(1)}`,
    ),
    counts: bins,
  };
}

export function errorDistributionOption(rows: AnalyticsRow[]): EChartsOption {
  const sample = rows.filter((row) => row.status === "EVALUATED");
  const model = histogram(sample.map((row) => row.model_error_c));
  const persistence = histogram(sample.map((row) => row.persistence_error_c));
  const labels = [...new Set([...model.labels, ...persistence.labels])].sort(
    (a, b) => Number(a.split("–")[0]) - Number(b.split("–")[0]),
  );
  const mapCounts = (dist: typeof model) =>
    new Map(dist.labels.map((label, index) => [label, dist.counts[index]]));
  const modelCounts = mapCounts(model);
  const baselineCounts = mapCounts(persistence);
  return {
    ...baseOption(),
    legend: { top: 0, right: 4, itemWidth: 12, itemHeight: 7, textStyle: { fontSize: 10 } },
    tooltip: { trigger: "axis", axisPointer: { type: "shadow" }, confine: true },
    xAxis: {
      type: "category",
      name: "Sai số dự báo (°C)",
      data: labels,
      axisLabel: { interval: Math.max(0, Math.floor(labels.length / 9) - 1), rotate: 28 },
    },
    yAxis: {
      type: "value",
      name: "Số slot",
      minInterval: 1,
      splitLine: { lineStyle: { color: "#edf1f5" } },
    },
    series: [
      {
        name: "XGBoost",
        type: "bar",
        data: labels.map((label) => modelCounts.get(label) ?? 0),
        itemStyle: { color: palette.blue, borderRadius: [3, 3, 0, 0] },
      },
      {
        name: "Persistence",
        type: "bar",
        data: labels.map((label) => baselineCounts.get(label) ?? 0),
        itemStyle: { color: palette.ink, borderRadius: [3, 3, 0, 0] },
      },
    ],
  };
}

export function scatterOption(rows: AnalyticsRow[]): EChartsOption {
  const sample = rows.filter((row) => row.status === "EVALUATED");
  const maximum = sample.length
    ? Math.max(
        ...sample.map((row) =>
          Math.max(row.reference_c, row.model_prediction_c, row.persistence_prediction_c),
        ),
      )
    : 1;
  const minimum = sample.length
    ? Math.min(
        ...sample.map((row) =>
          Math.min(row.reference_c, row.model_prediction_c, row.persistence_prediction_c),
        ),
      )
    : 0;
  return {
    ...baseOption(),
    grid: { left: 54, right: 18, top: 25, bottom: 48 },
    tooltip: {
      trigger: "item",
      confine: true,
      formatter: (params: unknown) => {
        const item = params as {
          seriesName?: string;
          value?: [number, number, string, string, string];
        };
        return `${item.seriesName ?? "Dự báo"}<br/>Reference: ${formatNumber(item.value?.[0])} °C<br/>Dự báo: ${formatNumber(item.value?.[1])} °C<br/>${item.value?.[2] ?? ""} · ${item.value?.[3] ?? ""}`;
      },
    },
    xAxis: {
      type: "value",
      name: "Reference (°C)",
      min: Math.floor(minimum - 1),
      max: Math.ceil(maximum + 1),
      splitLine: { lineStyle: { color: "#edf1f5" } },
    },
    yAxis: {
      type: "value",
      name: "Prediction (°C)",
      min: Math.floor(minimum - 1),
      max: Math.ceil(maximum + 1),
      splitLine: { lineStyle: { color: "#edf1f5" } },
    },
    series: [
      {
        name: "XGBoost",
        type: "scatter",
        large: true,
        symbolSize: 5,
        data: sample.map((row) => [
          row.reference_c,
          row.model_prediction_c,
          row.location_id,
          formatUtc(row.target_time),
          row.target_time,
        ]) as [number, number, string, string, string][],
        itemStyle: { color: palette.blue, opacity: 0.4 },
      },
      {
        name: "Persistence",
        type: "scatter",
        large: true,
        symbolSize: 4,
        data: sample.map((row) => [
          row.reference_c,
          row.persistence_prediction_c,
          row.location_id,
          formatUtc(row.target_time),
          row.target_time,
        ]) as [number, number, string, string, string][],
        itemStyle: { color: palette.ink, opacity: 0.25 },
      },
      {
        name: "Perfect fit",
        type: "line",
        data: [
          [minimum - 1, minimum - 1],
          [maximum + 1, maximum + 1],
        ],
        symbol: "none",
        lineStyle: { color: palette.teal, type: "dashed", width: 1.5 },
      },
    ],
  };
}

export function locationSkillOption(
  rows: AnalyticsRow[],
  locations: LocationRecord[],
): EChartsOption {
  const byId = new Map(locations.map((location) => [location.location_id, location]));
  const grouped = new Map<string, AnalyticsRow[]>();
  for (const row of rows) {
    if (row.status !== "EVALUATED") continue;
    const current = grouped.get(row.location_id) ?? [];
    current.push(row);
    grouped.set(row.location_id, current);
  }
  const values = [...grouped.entries()]
    .map(([id, sample]) => ({
      id,
      name: byId.get(id)?.name ?? id,
      model: average(sample.map((row) => row.model_abs_error_c)) ?? 0,
      persistence: average(sample.map((row) => row.persistence_abs_error_c)) ?? 0,
      n: sample.length,
    }))
    .sort((a, b) => b.persistence - b.model - (a.persistence - a.model))
    .slice(0, 18);
  return {
    ...baseOption(),
    grid: { left: 125, right: 18, top: 18, bottom: 34, containLabel: false },
    legend: { top: 0, right: 4, itemWidth: 12, itemHeight: 7, textStyle: { fontSize: 10 } },
    tooltip: { trigger: "axis", axisPointer: { type: "shadow" }, confine: true },
    xAxis: {
      type: "value",
      name: "MAE °C",
      min: 0,
      splitLine: { lineStyle: { color: "#edf1f5" } },
    },
    yAxis: {
      type: "category",
      data: values.map((value) => value.name).reverse(),
      axisLabel: { width: 112, overflow: "truncate" },
    },
    series: [
      {
        name: "XGBoost",
        type: "bar",
        data: values.map((value) => value.model).reverse(),
        itemStyle: { color: palette.blue, borderRadius: [0, 3, 3, 0] },
      },
      {
        name: "Persistence",
        type: "bar",
        data: values.map((value) => value.persistence).reverse(),
        itemStyle: { color: palette.ink, borderRadius: [0, 3, 3, 0] },
      },
    ],
  };
}

export function latencyOption(rows: AnalyticsRow[], targetSeconds: number): EChartsOption {
  const grouped = groupEvaluated(rows);
  const hours = [...grouped.keys()].sort();
  const percentile95 = (values: number[]) => {
    if (!values.length) return null;
    const ordered = [...values].sort((a, b) => a - b);
    return ordered[Math.max(0, Math.ceil(ordered.length * 0.95) - 1)];
  };
  return {
    ...baseOption(),
    legend: { top: 0, right: 4, itemWidth: 12, itemHeight: 7, textStyle: { fontSize: 10 } },
    xAxis: {
      type: "category",
      data: hours,
      axisLabel: {
        formatter: (value: string) => value.slice(5, 16).replace("T", " "),
        interval: Math.max(0, Math.floor(hours.length / 7) - 1),
        rotate: 18,
      },
    },
    yAxis: { type: "value", name: "Giây", min: 0, splitLine: { lineStyle: { color: "#edf1f5" } } },
    series: [
      {
        name: "Issuance p95",
        type: "line",
        data: hours.map((hour) =>
          percentile95((grouped.get(hour) ?? []).map((row) => row.issuance_latency_s)),
        ),
        showSymbol: false,
        lineStyle: { color: palette.blue, width: 2 },
        areaStyle: { color: "rgba(40,108,182,.08)" },
      },
      {
        name: `SLO ${targetSeconds}s`,
        type: "line",
        data: hours.map(() => targetSeconds),
        symbol: "none",
        lineStyle: { color: palette.red, type: "dashed", width: 1.5 },
      },
    ],
  };
}

export function lagDistributionOption(rows: AnalyticsRow[]): EChartsOption {
  const sample = rows.filter((row) => row.status === "EVALUATED");
  const ref = histogram(
    sample.map((row) => row.reference_arrival_lag_s / 60),
    5,
  );
  const evaluation = histogram(
    sample.map((row) => row.evaluation_lag_s / 60),
    5,
  );
  const labels = [...new Set([...ref.labels, ...evaluation.labels])].sort(
    (a, b) => Number(a.split("–")[0]) - Number(b.split("–")[0]),
  );
  const toMap = (result: typeof ref) =>
    new Map(result.labels.map((label, index) => [label, result.counts[index]]));
  const refMap = toMap(ref);
  const evalMap = toMap(evaluation);
  return {
    ...baseOption(),
    legend: { top: 0, right: 4, itemWidth: 12, itemHeight: 7, textStyle: { fontSize: 10 } },
    xAxis: {
      type: "category",
      name: "Phút sau target",
      data: labels,
      axisLabel: { interval: Math.max(0, Math.floor(labels.length / 8) - 1), rotate: 25 },
    },
    yAxis: { type: "value", name: "Số slot", minInterval: 1 },
    series: [
      {
        name: "Reference arrival lag",
        type: "bar",
        data: labels.map((label) => refMap.get(label) ?? 0),
        itemStyle: { color: palette.teal },
      },
      {
        name: "Evaluation lag",
        type: "bar",
        data: labels.map((label) => evalMap.get(label) ?? 0),
        itemStyle: { color: palette.amber },
      },
    ],
  };
}

const statusCode: Record<string, number> = {
  EVALUATED: 1,
  FORECAST_MISSING: 2,
  MISSING_REFERENCE: 3,
  REFERENCE_CONFLICT: 4,
  INVALID: 5,
};

export function coverageHeatmapOption(
  bootstrap: AnalyticsBootstrap,
  rows: AnalyticsRow[],
  selectedLocationIds: string[],
  from: string,
  to: string,
  selectedStatus: string,
  onCell: (locationId: string, targetTime: string) => void,
): { option: EChartsOption; onEvents: Record<string, (event: unknown) => void> } {
  const ids = new Set(selectedLocationIds);
  const rowMap = new Map(rows.map((row) => [`${row.location_id}|${row.target_time}`, row.status]));
  const allTimes = bootstrap.locations.target_times;
  const fromAt = Date.parse(from);
  const toAt = Date.parse(to);
  const visibleTimeIndices = allTimes
    .map((value, index) => ({ value, index }))
    .filter(({ value }) => Date.parse(value) >= fromAt && Date.parse(value) <= toAt);
  const locations = bootstrap.locations.locations.filter(
    (location) => ids.size === 0 || ids.has(location.location_id),
  );
  const data = locations.flatMap((location, locIndex) =>
    visibleTimeIndices.map(({ value, index }) => {
      const status =
        rowMap.get(`${location.location_id}|${value}`) ?? location.status_by_hour[index];
      const code =
        selectedStatus !== "ALL" && status !== selectedStatus ? 0 : (statusCode[status] ?? 5);
      return {
        value: [index, locIndex, code],
        locationId: location.location_id,
        targetTime: value,
        status,
      };
    }),
  );
  const xNames = allTimes;
  const yNames = locations.map((location) => location.name);
  const chartOption: EChartsOption = {
    animation: false,
    tooltip: {
      position: "top",
      confine: true,
      formatter: (params: unknown) => {
        const item = params as {
          data?: { locationId: string; targetTime: string; status: string };
        };
        return item.data
          ? `${item.data.locationId}<br/>${formatUtc(item.data.targetTime)} UTC<br/>${item.data.status}`
          : "";
      },
    },
    grid: { left: 120, right: 28, top: 22, bottom: 78, containLabel: false },
    xAxis: {
      type: "category",
      data: xNames,
      splitArea: { show: false },
      axisLabel: {
        interval: 23,
        formatter: (value: string) => value.slice(5, 16).replace("T", " "),
        rotate: 34,
      },
    },
    yAxis: {
      type: "category",
      data: yNames,
      inverse: true,
      splitArea: { show: false },
      axisLabel: { width: 108, overflow: "truncate" },
    },
    visualMap: {
      type: "piecewise",
      dimension: 2,
      orient: "horizontal",
      left: "center",
      bottom: 0,
      itemWidth: 10,
      itemHeight: 10,
      itemGap: 10,
      textStyle: { fontSize: 9 },
      pieces: [
        { value: 0, label: "Ngoài bộ lọc", color: "#e9edf2" },
        { value: 1, label: "EVALUATED", color: "#5a98c9" },
        { value: 2, label: "FORECAST_MISSING", color: "#d59a43" },
        { value: 3, label: "MISSING_REFERENCE", color: "#a98ac0" },
        { value: 4, label: "REFERENCE_CONFLICT", color: "#bf5d63" },
        { value: 5, label: "INVALID / unknown", color: "#606c7b" },
      ],
    },
    series: [
      {
        name: "Coverage status",
        type: "heatmap",
        data,
        progressive: 5000,
        itemStyle: { borderColor: "#fff", borderWidth: 0.25 },
        emphasis: { itemStyle: { borderColor: "#173d64", borderWidth: 1 } },
      },
    ],
    aria: { enabled: true },
  };
  return {
    option: chartOption,
    onEvents: {
      click: (event: unknown) => {
        const item = event as { data?: { locationId: string; targetTime: string } };
        if (item.data) onCell(item.data.locationId, item.data.targetTime);
      },
    },
  };
}

export function coverageDayOption(rows: AnalyticsRow[]): EChartsOption {
  const byDay = new Map<string, number>();
  for (const row of rows) {
    if (row.status === "EVALUATED")
      byDay.set(row.target_time.slice(0, 10), (byDay.get(row.target_time.slice(0, 10)) ?? 0) + 1);
  }
  const days = [...byDay.keys()].sort();
  return {
    ...baseOption(),
    xAxis: { type: "category", data: days, axisLabel: { rotate: 20 } },
    yAxis: {
      type: "value",
      name: "Evaluated slots",
      minInterval: 1,
      splitLine: { lineStyle: { color: "#edf1f5" } },
    },
    series: [
      {
        name: "EVALUATED",
        type: "bar",
        data: days.map((day) => byDay.get(day) ?? 0),
        itemStyle: { color: palette.teal, borderRadius: [4, 4, 0, 0] },
        label: { show: true, position: "top", fontSize: 9 },
      },
    ],
  };
}
