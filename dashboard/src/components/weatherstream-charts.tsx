"use client";

import type { EChartsOption } from "echarts";
import { useMemo } from "react";
import {
  ChartPanel,
  hourlyErrorOption,
  locationSkillOption,
  temperatureTimelineOption,
} from "@/components/analytics-charts";
import type { AnalyticsRow, LocationRecord } from "@/lib/analytics-schema";
import type { LiveWeatherForecast } from "@/lib/live-weather-schema";

export type WeatherStreamChartRequest =
  | { kind: "history-timeline"; rows: AnalyticsRow[]; locationName: string }
  | { kind: "history-hourly"; rows: AnalyticsRow[] }
  | { kind: "history-locations"; rows: AnalyticsRow[]; locations: LocationRecord[] }
  | { kind: "live-timeline"; forecasts: LiveWeatherForecast[]; locationName: string };

const EMPTY_ROWS: AnalyticsRow[] = [];
const EMPTY_LOCATIONS: LocationRecord[] = [];
const EMPTY_FORECASTS: LiveWeatherForecast[] = [];

function liveForecastOption(forecasts: LiveWeatherForecast[]): EChartsOption {
  const ordered = [...forecasts].sort(
    (left, right) => Date.parse(left.target_time_utc) - Date.parse(right.target_time_utc),
  );
  return {
    animation: false,
    grid: { left: 42, right: 18, top: 18, bottom: 48 },
    tooltip: {
      trigger: "axis",
      valueFormatter: (value) =>
        typeof value === "number" ? `${value.toFixed(1)} °C` : String(value ?? "—"),
    },
    xAxis: {
      type: "time",
      axisLabel: {
        formatter: (value: number) =>
          new Intl.DateTimeFormat("vi-VN", {
            month: "2-digit",
            day: "2-digit",
            hour: "2-digit",
            minute: "2-digit",
            hour12: false,
            timeZone: "Asia/Ho_Chi_Minh",
          }).format(new Date(value)),
      },
      splitLine: { show: false },
    },
    yAxis: {
      type: "value",
      name: "°C",
      scale: true,
      splitLine: { lineStyle: { color: "#e8eff1" } },
    },
    series: [
      {
        name: "Dự báo T+2h",
        type: "line",
        data: ordered.map((forecast) => [
          Date.parse(forecast.target_time_utc),
          forecast.prediction_temperature_c,
        ]),
        showSymbol: true,
        symbolSize: 7,
        connectNulls: false,
        lineStyle: { color: "#167c91", width: 2 },
        itemStyle: { color: "#167c91" },
      },
    ],
  };
}

export function WeatherStreamChart(request: WeatherStreamChartRequest) {
  const rows = "rows" in request ? request.rows : EMPTY_ROWS;
  const locations = request.kind === "history-locations" ? request.locations : EMPTY_LOCATIONS;
  const forecasts = request.kind === "live-timeline" ? request.forecasts : EMPTY_FORECASTS;
  const option = useMemo(() => {
    if (request.kind === "history-timeline") return temperatureTimelineOption(rows);
    if (request.kind === "history-hourly") return hourlyErrorOption(rows);
    if (request.kind === "history-locations") return locationSkillOption(rows, locations);
    return liveForecastOption(forecasts);
  }, [request.kind, rows, locations, forecasts]);

  if (request.kind === "history-timeline") {
    return (
      <ChartPanel
        title={`Diễn biến nhiệt độ · ${request.locationName}`}
        subtitle="Các điểm là giờ mục tiêu thật trong cohort; không nội suy khoảng trống. Reference là dự báo ECMWF IFS, không phải đo tại trạm."
        option={option}
        className="ws-chart-shell"
        height="ws-chart-box"
        alt="Biểu đồ dự báo XGBoost, Persistence và reference ECMWF IFS theo giờ đã đánh giá"
      />
    );
  }

  if (request.kind === "history-hourly") {
    return (
      <ChartPanel
        title="Sai số trung bình theo giờ"
        subtitle="So sánh XGBoost và Persistence trên cùng các target hour."
        option={option}
        className="ws-chart-shell panel"
        height="ws-chart-box"
        alt="MAE theo giờ của XGBoost và Persistence trong cohort lịch sử"
      />
    );
  }

  if (request.kind === "history-locations") {
    return (
      <ChartPanel
        title="So sánh theo địa điểm"
        subtitle="Tối đa 18 địa điểm có kết quả; mỗi thanh thể hiện MAE thực tế."
        option={option}
        className="ws-chart-shell panel"
        height="ws-chart-box"
        alt="MAE XGBoost và Persistence theo địa điểm trong cohort lịch sử"
      />
    );
  }

  return (
    <ChartPanel
      title={`Lịch sử target T+2h · ${request.locationName}`}
      subtitle="Mỗi điểm tương ứng một target time thực trong snapshot. Không nội suy hoặc ngoại suy dữ liệu còn thiếu."
      option={option}
      className="ws-chart-shell"
      height="ws-chart-box"
      alt="Các forecast T+2h đã xác minh theo target time thực"
    />
  );
}
