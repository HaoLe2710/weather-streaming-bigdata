"use client";

import { useEffect, useMemo, useState } from "react";
import { type AnalyticsRow, PartitionSchema } from "@/lib/analytics-schema";

const ANALYTICS_ROWS_TIMEOUT_MS = 30_000;

export type AnalyticsRowsState = {
  rows: AnalyticsRow[];
  loading: boolean;
  error: string | null;
};

function utcPartitionDates(from: string, to: string): string[] {
  const first = new Date(from);
  const last = new Date(to);
  if (!Number.isFinite(first.getTime()) || !Number.isFinite(last.getTime()) || last < first)
    return [];
  const dates: string[] = [];
  const cursor = new Date(
    Date.UTC(first.getUTCFullYear(), first.getUTCMonth(), first.getUTCDate()),
  );
  const end = Date.UTC(last.getUTCFullYear(), last.getUTCMonth(), last.getUTCDate());
  while (cursor.getTime() <= end && dates.length < 8) {
    dates.push(cursor.toISOString().slice(0, 10));
    cursor.setUTCDate(cursor.getUTCDate() + 1);
  }
  return dates;
}

export function useAnalyticsRows(
  packageId: string | undefined,
  from: string,
  to: string,
  enabled: boolean,
): AnalyticsRowsState {
  const dates = useMemo(() => utcPartitionDates(from, to), [from, to]);
  const [state, setState] = useState<AnalyticsRowsState>({ rows: [], loading: false, error: null });

  useEffect(() => {
    if (!enabled || !packageId) {
      setState({ rows: [], loading: false, error: null });
      return;
    }
    if (dates.length === 0) {
      setState({ rows: [], loading: false, error: "Khoảng UTC không hợp lệ." });
      return;
    }

    const controller = new AbortController();
    let timedOut = false;
    const timeout = window.setTimeout(() => {
      timedOut = true;
      controller.abort();
    }, ANALYTICS_ROWS_TIMEOUT_MS);
    setState({ rows: [], loading: true, error: null });
    const requests = dates.map(async (date) => {
      const response = await fetch(`/api/analytics/${packageId}/partitions/${date}.json`, {
        cache: "no-store",
        signal: controller.signal,
      });
      if (!response.headers.get("content-type")?.toLocaleLowerCase().includes("application/json")) {
        throw new Error(`Phản hồi phân vùng ${date} không phải JSON công khai hợp lệ.`);
      }
      if (!response.ok) throw new Error(`Không đọc được phân vùng ${date} (${response.status}).`);
      const partition = PartitionSchema.parse(await response.json());
      if (partition.target_date_utc !== date || partition.row_count !== partition.rows.length) {
        throw new Error(`Phân vùng ${date} không khớp metadata.`);
      }
      return partition.rows;
    });

    void Promise.all(requests)
      .then((parts) => {
        if (timedOut) {
          setState({
            rows: [],
            loading: false,
            error: "Quá thời gian chờ khi đọc package lịch sử đã xác minh.",
          });
          return;
        }
        if (controller.signal.aborted) return;
        const rows = parts.flat();
        const unique = new Set(rows.map((row) => `${row.location_id}|${row.target_time}`));
        if (unique.size !== rows.length)
          throw new Error("Dữ liệu phân vùng có logical slot trùng.");
        setState({ rows, loading: false, error: null });
      })
      .catch((error: unknown) => {
        if (controller.signal.aborted && !timedOut) return;
        setState({
          rows: [],
          loading: false,
          error: timedOut
            ? "Quá thời gian chờ khi đọc package lịch sử đã xác minh."
            : error instanceof Error
              ? error.message
              : "Không thể nạp dữ liệu chi tiết.",
        });
      });

    return () => {
      window.clearTimeout(timeout);
      controller.abort();
    };
  }, [dates, enabled, packageId]);

  return state;
}
