import { act, cleanup, render, screen } from "@testing-library/react";
import { afterEach, describe, expect, it, vi } from "vitest";

vi.mock("next/dynamic", () => ({
  default: () =>
    function PendingChart({ option }: { option?: { title?: { text?: string } | string } }) {
      const title = typeof option?.title === "string" ? option.title : (option?.title?.text ?? "");
      return (
        <div role="status" data-chart-title={title}>
          Đang dựng biểu đồ…
        </div>
      );
    },
}));

import { ChartPanel } from "@/components/analytics-charts";

afterEach(() => {
  cleanup();
  vi.useRealTimers();
});

describe("ChartPanel initialization state", () => {
  it("replaces a chart that never initializes with an explicit status", async () => {
    vi.useFakeTimers();
    render(
      <ChartPanel
        title="Kiểm tra"
        alt="Chart kiểm thử"
        option={{ series: [{ type: "line", data: [] }] }}
      />,
    );

    const loadingStatus = screen.getByText("Đang dựng biểu đồ…");
    expect(loadingStatus).toBeInTheDocument();
    expect(loadingStatus).toHaveAttribute(
      "data-chart-title",
      "Không có dữ liệu trong phạm vi hiện tại",
    );

    await act(async () => {
      await vi.advanceTimersByTimeAsync(20_000);
    });

    expect(screen.queryByText("Đang dựng biểu đồ…")).not.toBeInTheDocument();
    expect(screen.getByText(/Không thể khởi tạo biểu đồ/u)).toBeInTheDocument();
  });
});
