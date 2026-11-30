"use client";

import {
  createColumnHelper,
  createPaginatedRowModel,
  createSortedRowModel,
  rowPaginationFeature,
  rowSortingFeature,
  tableFeatures,
  useTable,
} from "@tanstack/react-table";
import { ChevronDown, ChevronsUpDown, ChevronUp, Search } from "lucide-react";
import { useMemo, useState } from "react";
import { Button } from "@/components/ui/button";
import { formatNumber, formatUtc } from "@/lib/analytics";
import type { AnalyticsRow } from "@/lib/analytics-schema";

const features = tableFeatures({
  rowSortingFeature,
  sortedRowModel: createSortedRowModel(),
  rowPaginationFeature,
  paginatedRowModel: createPaginatedRowModel(),
});

const column = createColumnHelper<typeof features, AnalyticsRow>();
const columns = column.columns([
  column.accessor("target_time", {
    header: "Target (UTC)",
    cell: (info) => formatUtc(info.getValue()),
  }),
  column.accessor("location_id", { header: "Location", cell: (info) => info.getValue() }),
  column.accessor("status", { header: "Status", cell: (info) => info.getValue() }),
  column.accessor("reference_c", {
    header: "Reference °C",
    cell: (info) => formatNumber(info.getValue()),
  }),
  column.accessor("model_prediction_c", {
    header: "XGBoost °C",
    cell: (info) => formatNumber(info.getValue()),
  }),
  column.accessor("persistence_prediction_c", {
    header: "Persistence °C",
    cell: (info) => formatNumber(info.getValue()),
  }),
  column.accessor("model_error_c", {
    header: "Model error °C",
    cell: (info) => formatNumber(info.getValue()),
  }),
  column.accessor("persistence_error_c", {
    header: "Baseline error °C",
    cell: (info) => formatNumber(info.getValue()),
  }),
  column.accessor("issuance_latency_s", {
    header: "Issuance s",
    cell: (info) => formatNumber(info.getValue(), 1),
  }),
]);

export function EvaluationTable({
  rows,
  onInspect,
}: {
  rows: AnalyticsRow[];
  onInspect: (row: AnalyticsRow) => void;
}) {
  const [search, setSearch] = useState("");
  const data = useMemo(() => {
    const query = search.trim().toLocaleLowerCase();
    if (!query) return rows;
    return rows.filter((row) =>
      [row.location_id, row.status, row.target_time, row.evaluation_id, row.forecast_id]
        .join(" ")
        .toLocaleLowerCase()
        .includes(query),
    );
  }, [rows, search]);
  const table = useTable({
    features,
    columns,
    data,
    getRowId: (row) => `${row.location_id}|${row.target_time}`,
    initialState: { pagination: { pageIndex: 0, pageSize: 25 } },
    enableMultiSort: false,
  });

  return (
    <div>
      <div className="table-toolbar">
        <label className="table-search-wrap">
          <Search aria-hidden="true" size={14} />
          <span className="sr-only">Tìm location, trạng thái hoặc evaluation ID</span>
          <input
            className="table-search"
            onChange={(event) => setSearch(event.currentTarget.value)}
            placeholder="Tìm location, status, ID…"
            value={search}
          />
        </label>
        <span className="table-meta">
          {data.length.toLocaleString("en-US")} dòng trong phạm vi bộ lọc
        </span>
      </div>
      <section className="table-wrap" aria-label="Bảng các cặp dự báo đã đánh giá">
        <table className="data-table">
          <thead>
            {table.getHeaderGroups().map((group) => (
              <tr key={group.id}>
                {group.headers.map((header) => {
                  const sorted = header.column.getIsSorted();
                  const Icon =
                    sorted === "asc" ? ChevronUp : sorted === "desc" ? ChevronDown : ChevronsUpDown;
                  return (
                    <th
                      key={header.id}
                      aria-sort={
                        sorted === "asc" ? "ascending" : sorted === "desc" ? "descending" : "none"
                      }
                    >
                      {header.isPlaceholder ? null : (
                        <button onClick={header.column.getToggleSortingHandler()} type="button">
                          <table.FlexRender header={header} />
                          <Icon aria-hidden="true" size={12} />
                        </button>
                      )}
                    </th>
                  );
                })}
                <th>Chi tiết</th>
              </tr>
            ))}
          </thead>
          <tbody>
            {table.getRowModel().rows.map((row) => (
              <tr key={row.id}>
                {row.getAllCells().map((cell) => (
                  <td key={cell.id}>
                    <table.FlexRender cell={cell} />
                  </td>
                ))}
                <td>
                  <button
                    className="row-button"
                    onClick={() => onInspect(row.original)}
                    type="button"
                  >
                    Mở hồ sơ
                  </button>
                </td>
              </tr>
            ))}
            {data.length === 0 && (
              <tr>
                <td className="table-empty" colSpan={columns.length + 1}>
                  Không có dòng phù hợp với phạm vi hiện tại.
                </td>
              </tr>
            )}
          </tbody>
        </table>
      </section>
      <div className="pagination">
        <span>
          Trang {table.state.pagination.pageIndex + 1} / {Math.max(1, table.getPageCount())}
        </span>
        <div className="pagination-actions">
          <Button onClick={() => table.previousPage()} disabled={!table.getCanPreviousPage()}>
            Trước
          </Button>
          <Button onClick={() => table.nextPage()} disabled={!table.getCanNextPage()}>
            Tiếp
          </Button>
        </div>
      </div>
    </div>
  );
}
