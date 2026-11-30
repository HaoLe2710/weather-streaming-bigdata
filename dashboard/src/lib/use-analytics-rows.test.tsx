import { act, cleanup, renderHook, waitFor } from "@testing-library/react";
import { afterEach, describe, expect, it, vi } from "vitest";
import { useAnalyticsRows } from "@/lib/use-analytics-rows";

afterEach(() => {
  cleanup();
  vi.useRealTimers();
  vi.unstubAllGlobals();
});

describe("useAnalyticsRows request lifecycle", () => {
  it("leaves loading and reports timeout when a partition request never responds", async () => {
    vi.useFakeTimers();
    const fetchMock = vi.fn(
      (_input: RequestInfo | URL, init?: RequestInit) =>
        new Promise<Response>((_resolve, reject) => {
          init?.signal?.addEventListener(
            "abort",
            () => reject(new DOMException("Aborted", "AbortError")),
            { once: true },
          );
        }),
    );
    vi.stubGlobal("fetch", fetchMock);

    const { result, unmount } = renderHook(() =>
      useAnalyticsRows("package-id", "2026-10-10T12:00:00Z", "2026-10-10T23:00:00Z", true),
    );
    expect(result.current.loading).toBe(true);

    await act(async () => {
      await vi.advanceTimersByTimeAsync(30_000);
    });

    expect(result.current.loading).toBe(false);
    expect(result.current.rows).toEqual([]);
    expect(result.current.error).toContain("Quá thời gian chờ");
    unmount();
  });

  it("does not let a late response from an aborted range overwrite the current error", async () => {
    let resolveOldRequest: ((response: Response) => void) | undefined;
    const fetchMock = vi.fn((input: RequestInfo | URL) => {
      const url = String(input);
      if (url.includes("2026-10-10.json")) {
        return new Promise<Response>((resolve) => {
          resolveOldRequest = resolve;
        });
      }
      return Promise.resolve(Response.json({}, { status: 503 }));
    });
    vi.stubGlobal("fetch", fetchMock);

    const { result, rerender } = renderHook(
      ({ from, to }: { from: string; to: string }) =>
        useAnalyticsRows("package-id", from, to, true),
      {
        initialProps: {
          from: "2026-10-10T12:00:00Z",
          to: "2026-10-10T23:00:00Z",
        },
      },
    );
    await waitFor(() => expect(fetchMock).toHaveBeenCalledTimes(1));

    rerender({ from: "2026-10-11T12:00:00Z", to: "2026-10-11T23:00:00Z" });
    await waitFor(() => expect(fetchMock).toHaveBeenCalledTimes(2));
    await waitFor(() => expect(result.current.error).toContain("503"));

    await act(async () => {
      resolveOldRequest?.(Response.json({ target_date_utc: "2026-10-10", row_count: 0, rows: [] }));
    });

    expect(result.current.loading).toBe(false);
    expect(result.current.rows).toEqual([]);
    expect(result.current.error).toContain("503");
  });
});
