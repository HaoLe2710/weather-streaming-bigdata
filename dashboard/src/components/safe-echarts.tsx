"use client";

import type { ECharts, EChartsOption } from "echarts";
import { useEffect, useRef } from "react";

type ChartEvent = (event: unknown, chart: ECharts) => void;

export function SafeECharts({
  option,
  onEvents,
  onChartReady,
  onChartError,
  style,
}: {
  option: EChartsOption;
  onEvents?: Record<string, ChartEvent>;
  onChartReady?: (chart: ECharts) => void;
  onChartError?: () => void;
  style?: React.CSSProperties;
}) {
  const hostRef = useRef<HTMLDivElement>(null);
  const chartRef = useRef<ECharts | null>(null);
  const eventHandlersRef = useRef(new Map<string, (event: unknown) => void>());
  const latestPropsRef = useRef({ option, onEvents, onChartReady, onChartError });
  latestPropsRef.current = { option, onEvents, onChartReady, onChartError };

  useEffect(() => {
    let cancelled = false;
    let instance: ECharts | null = null;
    let resizeObserver: ResizeObserver | null = null;
    const fallbackResize = () => {
      if (!cancelled && instance && !instance.isDisposed()) instance.resize();
    };

    const bindEvents = (chart: ECharts, events: Record<string, ChartEvent> | undefined) => {
      for (const [eventName, handler] of eventHandlersRef.current) {
        chart.off(eventName, handler);
      }
      eventHandlersRef.current.clear();
      if (chart.isDisposed()) return;
      for (const eventName of Object.keys(events ?? {})) {
        const handler = (event: unknown) => {
          if (cancelled || !instance || instance.isDisposed()) return;
          latestPropsRef.current.onEvents?.[eventName]?.(event, instance);
        };
        chart.on(eventName, handler);
        eventHandlersRef.current.set(eventName, handler);
      }
    };

    const initialize = async () => {
      try {
        const echarts = await import("echarts");
        const host = hostRef.current;
        if (cancelled || !host) return;

        instance = echarts.init(host, undefined, { renderer: "canvas" });
        chartRef.current = instance;
        instance.setOption(latestPropsRef.current.option, { notMerge: true, lazyUpdate: false });
        bindEvents(instance, latestPropsRef.current.onEvents);
        latestPropsRef.current.onChartReady?.(instance);

        if (typeof ResizeObserver !== "undefined") {
          resizeObserver = new ResizeObserver(fallbackResize);
          resizeObserver.observe(host);
        } else {
          window.addEventListener("resize", fallbackResize);
        }
      } catch {
        if (instance && !instance.isDisposed()) instance.dispose();
        instance = null;
        chartRef.current = null;
        if (!cancelled) latestPropsRef.current.onChartError?.();
      }
    };

    void initialize();
    return () => {
      cancelled = true;
      resizeObserver?.disconnect();
      window.removeEventListener("resize", fallbackResize);
      if (instance && !instance.isDisposed()) {
        for (const [eventName, handler] of eventHandlersRef.current) {
          instance.off(eventName, handler);
        }
        instance.dispose();
      }
      eventHandlersRef.current.clear();
      if (chartRef.current === instance) chartRef.current = null;
    };
  }, []);

  useEffect(() => {
    const chart = chartRef.current;
    if (chart && !chart.isDisposed()) {
      chart.setOption(option, { notMerge: true, lazyUpdate: false });
    }
  }, [option]);

  useEffect(() => {
    const chart = chartRef.current;
    if (!chart || chart.isDisposed()) return;
    for (const [eventName, handler] of eventHandlersRef.current) {
      chart.off(eventName, handler);
    }
    eventHandlersRef.current.clear();
    for (const eventName of Object.keys(onEvents ?? {})) {
      const handler = (event: unknown) => {
        if (chart.isDisposed()) return;
        latestPropsRef.current.onEvents?.[eventName]?.(event, chart);
      };
      chart.on(eventName, handler);
      eventHandlersRef.current.set(eventName, handler);
    }
  }, [onEvents]);

  return <div ref={hostRef} className="echarts-for-react" style={style} />;
}
