import { render, waitFor } from "@testing-library/react";
import { beforeEach, describe, expect, it, vi } from "vitest";

const { init } = vi.hoisted(() => ({ init: vi.fn() }));

vi.mock("echarts", () => ({ init }));

import { SafeECharts } from "@/components/safe-echarts";

function createChart() {
  let disposed = false;
  return {
    isDisposed: vi.fn(() => disposed),
    setOption: vi.fn(() => {
      if (disposed) throw new Error("setOption called after disposal");
    }),
    on: vi.fn(),
    off: vi.fn(),
    resize: vi.fn(),
    dispose: vi.fn(() => {
      disposed = true;
    }),
  };
}

describe("SafeECharts lifecycle", () => {
  beforeEach(() => init.mockReset());

  it("updates a live instance and removes handlers before disposing on unmount", async () => {
    const chart = createChart();
    init.mockReturnValue(chart);
    const firstHandler = vi.fn();
    const secondHandler = vi.fn();
    const { rerender, unmount } = render(
      <SafeECharts
        option={{ series: [{ type: "line", data: [1, 2] }] }}
        onEvents={{ click: firstHandler }}
      />,
    );

    await waitFor(() => expect(chart.setOption).toHaveBeenCalledTimes(1));
    rerender(
      <SafeECharts
        option={{ series: [{ type: "line", data: [2, 3] }] }}
        onEvents={{ click: secondHandler }}
      />,
    );
    await waitFor(() => expect(chart.setOption).toHaveBeenCalledTimes(2));
    expect(chart.off).toHaveBeenCalledWith("click", expect.any(Function));

    unmount();

    expect(chart.dispose).toHaveBeenCalledTimes(1);
    expect(chart.isDisposed()).toBe(true);
    expect(chart.off).toHaveBeenCalledWith("click", expect.any(Function));
  });

  it("disposes a partially initialized chart and reports an explicit error", async () => {
    const chart = createChart();
    chart.setOption.mockImplementation(() => {
      throw new Error("invalid chart option");
    });
    init.mockReturnValue(chart);
    const onChartError = vi.fn();
    const { unmount } = render(<SafeECharts option={{ series: [] }} onChartError={onChartError} />);

    await waitFor(() => expect(onChartError).toHaveBeenCalledTimes(1));

    expect(chart.dispose).toHaveBeenCalledTimes(1);
    expect(chart.isDisposed()).toBe(true);
    unmount();
    expect(chart.dispose).toHaveBeenCalledTimes(1);
  });
});
