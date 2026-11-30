"use client";

import { Minus, Plus, RotateCcw, Search } from "lucide-react";
import type { PointerEvent as ReactPointerEvent } from "react";
import { useEffect, useMemo, useRef, useState } from "react";
import type { ProvinceGeometry, ProvinceMapLocation } from "@/lib/province-map";

const WIDTH = 700;
const HEIGHT = 680;
const ISLAND_VIEW_BOX = "700 270 300 340";

type Point = { x: number; y: number };
type Frame = {
  x: number;
  y: number;
  width: number;
  height: number;
  minLongitude: number;
  maxLongitude: number;
  minLatitude: number;
  maxLatitude: number;
};

const MAIN_FRAME: Frame = {
  x: 22,
  y: 18,
  width: 650,
  height: 644,
  minLongitude: 101.7,
  maxLongitude: 111,
  minLatitude: 6.8,
  maxLatitude: 23.8,
};

const ISLAND_FRAME: Frame = {
  x: 708,
  y: 285,
  width: 270,
  height: 310,
  minLongitude: 110.5,
  maxLongitude: 118.2,
  minLatitude: 6.7,
  maxLatitude: 17.6,
};

function createProject(frame: Frame) {
  const centerLatitude = ((frame.maxLatitude + frame.minLatitude) / 2) * (Math.PI / 180);
  const longitudeScale = Math.cos(centerLatitude);
  const projectedWidth = (frame.maxLongitude - frame.minLongitude) * longitudeScale;
  const projectedHeight = frame.maxLatitude - frame.minLatitude;
  const scale = Math.min(frame.width / projectedWidth, frame.height / projectedHeight);
  const offsetX = frame.x + (frame.width - projectedWidth * scale) / 2;
  const offsetY = frame.y + (frame.height - projectedHeight * scale) / 2;
  return (longitude: number, latitude: number): Point => ({
    x: offsetX + (longitude - frame.minLongitude) * longitudeScale * scale,
    y: offsetY + (frame.maxLatitude - latitude) * scale,
  });
}

function clampCamera(camera: { scale: number; x: number; y: number }) {
  const scale = Math.max(1, Math.min(3.2, camera.scale));
  const minX = (MAIN_FRAME.x + MAIN_FRAME.width) * (1 - scale);
  const maxX = MAIN_FRAME.x * (1 - scale);
  const minY = (MAIN_FRAME.y + MAIN_FRAME.height) * (1 - scale);
  const maxY = MAIN_FRAME.y * (1 - scale);
  return {
    scale,
    x: Math.max(minX, Math.min(maxX, camera.x)),
    y: Math.max(minY, Math.min(maxY, camera.y)),
  };
}

function zoomAt(camera: { scale: number; x: number; y: number }, scale: number, point: Point) {
  const nextScale = Math.max(1, Math.min(3.2, scale));
  const ratio = nextScale / camera.scale;
  return clampCamera({
    scale: nextScale,
    x: point.x - (point.x - camera.x) * ratio,
    y: point.y - (point.y - camera.y) * ratio,
  });
}

function polygonPath(
  geometry: ProvinceGeometry,
  project: (longitude: number, latitude: number) => Point,
) {
  const polygons = geometry.type === "Polygon" ? [geometry.coordinates] : geometry.coordinates;
  return polygons
    .flatMap((rings) =>
      rings.map((ring) => {
        const points = ring.map(([longitude, latitude]) => project(longitude, latitude));
        if (!points.length) return "";
        return `M${points.map((point) => `${point.x.toFixed(2)},${point.y.toFixed(2)}`).join("L")}Z`;
      }),
    )
    .filter(Boolean)
    .join("");
}

function rgb(hex: string): [number, number, number] {
  const value = Number.parseInt(hex.slice(1), 16);
  return [(value >> 16) & 255, (value >> 8) & 255, value & 255];
}

function temperatureColor(value: number | null, minimum: number, maximum: number): string {
  if (value === null) return "#dce6e9";
  const stops = [rgb("#76c7dc"), rgb("#5cb39e"), rgb("#e9a653")];
  const fraction =
    maximum === minimum ? 0.5 : Math.max(0, Math.min(1, (value - minimum) / (maximum - minimum)));
  const segment = fraction <= 0.5 ? 0 : 1;
  const localFraction = fraction <= 0.5 ? fraction * 2 : (fraction - 0.5) * 2;
  const start = stops[segment];
  const end = stops[segment + 1];
  const channels = start.map((channel, index) =>
    Math.round(channel + (end[index] - channel) * localFraction),
  );
  return `rgb(${channels[0]}, ${channels[1]}, ${channels[2]})`;
}

function valueText(value: number | null | undefined): string {
  return typeof value === "number" && Number.isFinite(value)
    ? `${value.toFixed(1)} °C`
    : "Chưa có dữ liệu";
}

export function VietnamMap({
  locations,
  valueByLocation,
  selectedLocationId,
  onSelectLocation,
  valueLabel,
}: {
  locations: ProvinceMapLocation[];
  valueByLocation: Map<string, number | null>;
  selectedLocationId: string;
  onSelectLocation: (locationId: string) => void;
  valueLabel: string;
}) {
  const [search, setSearch] = useState("");
  const [camera, setCamera] = useState({ scale: 1, x: 0, y: 0 });
  const [drag, setDrag] = useState<{
    pointerId: number;
    clientX: number;
    clientY: number;
    x: number;
    y: number;
  } | null>(null);
  const mapRef = useRef<SVGSVGElement>(null);

  const mainProject = useMemo(() => createProject(MAIN_FRAME), []);
  const islandProject = useMemo(() => createProject(ISLAND_FRAME), []);
  const projectedLocations = useMemo(
    () =>
      locations.map((entry) => ({
        ...entry,
        mainPath: polygonPath(entry.feature.geometry, mainProject),
        islandPath: polygonPath(entry.feature.geometry, islandProject),
        marker: mainProject(entry.location.longitude, entry.location.latitude),
      })),
    [islandProject, locations, mainProject],
  );
  const values = [...valueByLocation.values()].filter(
    (value): value is number => typeof value === "number" && Number.isFinite(value),
  );
  const minimum = values.length ? Math.min(...values) : null;
  const maximum = values.length ? Math.max(...values) : null;
  const normalizedSearch = search.trim().toLocaleLowerCase("vi-VN");
  const suggestions = normalizedSearch
    ? locations
        .filter((entry) =>
          `${entry.location.name} ${entry.location.province_name}`
            .toLocaleLowerCase("vi-VN")
            .includes(normalizedSearch),
        )
        .slice(0, 5)
    : [];

  const selectLocation = (locationId: string) => {
    onSelectLocation(locationId);
    setSearch("");
    const marker = projectedLocations.find(
      (entry) => entry.location.location_id === locationId,
    )?.marker;
    if (marker) {
      const scale = 1.45;
      setCamera(
        clampCamera({
          scale,
          x: MAIN_FRAME.x + MAIN_FRAME.width / 2 - marker.x * scale,
          y: MAIN_FRAME.y + MAIN_FRAME.height / 2 - marker.y * scale,
        }),
      );
    }
  };

  const zoom = (direction: 1 | -1) => {
    const center = {
      x: MAIN_FRAME.x + MAIN_FRAME.width / 2,
      y: MAIN_FRAME.y + MAIN_FRAME.height / 2,
    };
    setCamera((current) => zoomAt(current, current.scale * (direction === 1 ? 1.25 : 0.8), center));
  };

  useEffect(() => {
    const map = mapRef.current;
    if (!map) return;

    const onWheel = (event: WheelEvent) => {
      event.preventDefault();
      const bounds = map.getBoundingClientRect();
      if (bounds.width <= 0 || bounds.height <= 0) return;
      const pointerX = ((event.clientX - bounds.left) / bounds.width) * WIDTH;
      const pointerY = ((event.clientY - bounds.top) / bounds.height) * HEIGHT;
      setCamera((current) =>
        zoomAt(current, current.scale * (event.deltaY < 0 ? 1.1 : 0.91), {
          x: pointerX,
          y: pointerY,
        }),
      );
    };

    map.addEventListener("wheel", onWheel, { passive: false });
    return () => map.removeEventListener("wheel", onWheel);
  }, []);

  const onPointerDown = (event: ReactPointerEvent<SVGSVGElement>) => {
    const target = event.target;
    if (target instanceof Element && target.closest("[data-map-hit='true']")) return;
    event.currentTarget.setPointerCapture(event.pointerId);
    setDrag({
      pointerId: event.pointerId,
      clientX: event.clientX,
      clientY: event.clientY,
      x: camera.x,
      y: camera.y,
    });
  };

  const onPointerMove = (event: ReactPointerEvent<SVGSVGElement>) => {
    if (!drag || drag.pointerId !== event.pointerId) return;
    const bounds = event.currentTarget.getBoundingClientRect();
    const scaleX = WIDTH / Math.max(bounds.width, 1);
    const scaleY = HEIGHT / Math.max(bounds.height, 1);
    setCamera((current) =>
      clampCamera({
        ...current,
        x: drag.x + (event.clientX - drag.clientX) * scaleX,
        y: drag.y + (event.clientY - drag.clientY) * scaleY,
      }),
    );
  };

  const onPointerEnd = (event: ReactPointerEvent<SVGSVGElement>) => {
    if (drag?.pointerId === event.pointerId) setDrag(null);
  };

  const onFeatureKeyDown = (event: React.KeyboardEvent<SVGPathElement>, locationId: string) => {
    if (event.key === "Enter" || event.key === " ") {
      event.preventDefault();
      selectLocation(locationId);
    }
  };

  return (
    <section className="ws-map-card" aria-labelledby="ws-map-title">
      <div className="ws-map-heading">
        <div>
          <span className="ws-kicker">BẢN ĐỒ TƯƠNG TÁC · 63 ĐỊA ĐIỂM</span>
          <h2 id="ws-map-title">Nhiệt độ tại điểm nghiên cứu</h2>
          <p>
            Mỗi tỉnh được tô theo một điểm đại diện có trong dữ liệu, không phải nhiệt độ trung bình
            của toàn tỉnh.
          </p>
        </div>
        <div className="ws-map-search">
          <label className="ws-sr-only" htmlFor="ws-location-search">
            Tìm tỉnh, thành phố
          </label>
          <Search aria-hidden="true" size={17} />
          <input
            id="ws-location-search"
            type="search"
            role="combobox"
            placeholder="Tìm tỉnh, thành phố"
            value={search}
            aria-autocomplete="list"
            aria-expanded={Boolean(search && suggestions.length)}
            aria-controls={suggestions.length ? "ws-location-suggestions" : undefined}
            onChange={(event) => setSearch(event.currentTarget.value)}
            onKeyDown={(event) => {
              if (event.key === "Enter" && suggestions[0]) {
                event.preventDefault();
                selectLocation(suggestions[0].location.location_id);
              }
            }}
            autoComplete="off"
          />
          {search && suggestions.length > 0 && (
            <div
              className="ws-map-suggestions"
              id="ws-location-suggestions"
              role="listbox"
              aria-label="Kết quả địa điểm"
            >
              {suggestions.map((entry) => (
                <button
                  type="button"
                  role="option"
                  aria-selected={entry.location.location_id === selectedLocationId}
                  key={entry.location.location_id}
                  onClick={() => selectLocation(entry.location.location_id)}
                >
                  <span>{entry.location.province_name}</span>
                  <small>{entry.location.name}</small>
                </button>
              ))}
            </div>
          )}
          {search && suggestions.length === 0 && (
            <div className="ws-map-suggestions ws-search-empty" role="status">
              Không tìm thấy địa điểm trong danh mục 63 tỉnh, thành.
            </div>
          )}
        </div>
      </div>

      <div className="ws-map-canvas-wrap">
        {locations.length === 63 ? (
          <div className="ws-map-visual">
            {/* biome-ignore lint/a11y/useSemanticElements: The SVG group wraps interactive province paths and keeps their geographic shapes intact. */}
            <svg
              ref={mapRef}
              className="ws-vietnam-map"
              viewBox={`0 0 ${WIDTH} ${HEIGHT}`}
              role="group"
              aria-label="Bản đồ tương tác 63 tỉnh, thành theo địa giới trước năm 2025"
              data-map-zoom={camera.scale.toFixed(2)}
              onPointerDown={onPointerDown}
              onPointerMove={onPointerMove}
              onPointerUp={onPointerEnd}
              onPointerCancel={onPointerEnd}
            >
              <title>Bản đồ tương tác 63 tỉnh, thành theo địa giới trước năm 2025</title>
              <desc>
                Dùng Tab để chọn một tỉnh hoặc thành phố, tìm kiếm theo tên, hoặc dùng thao tác kéo
                và thu phóng bản đồ.
              </desc>
              <defs>
                <clipPath id="ws-main-map-clip">
                  <rect
                    x={MAIN_FRAME.x}
                    y={MAIN_FRAME.y}
                    width={MAIN_FRAME.width}
                    height={MAIN_FRAME.height}
                    rx="22"
                  />
                </clipPath>
              </defs>
              <rect className="ws-map-ocean" x="0" y="0" width={WIDTH} height={HEIGHT} rx="20" />
              <g className="ws-map-grid">
                {[170, 270, 370, 470, 570].map((y) => (
                  <path key={y} d={`M20 ${y} H680`} />
                ))}
                {[180, 340, 500, 660].map((x) => (
                  <path key={x} d={`M${x} 20 V660`} />
                ))}
              </g>
              <g clipPath="url(#ws-main-map-clip)">
                <g
                  className="ws-map-geography"
                  transform={`translate(${camera.x} ${camera.y}) scale(${camera.scale})`}
                >
                  {projectedLocations.map((entry) => {
                    const value = valueByLocation.get(entry.location.location_id) ?? null;
                    const fill =
                      minimum === null || maximum === null
                        ? "#dce6e9"
                        : temperatureColor(value, minimum, maximum);
                    const label = `${entry.location.province_name} · ${valueLabel}: ${valueText(value)}`;
                    return (
                      // biome-ignore lint/a11y/useSemanticElements: Province polygons are the real clickable map geometry; an HTML button would not preserve their shapes.
                      <path
                        key={`${entry.location.location_id}-main`}
                        className={
                          entry.location.location_id === selectedLocationId
                            ? "ws-province-shape is-selected"
                            : "ws-province-shape"
                        }
                        d={entry.mainPath}
                        fill={fill}
                        fillRule="evenodd"
                        data-map-hit="true"
                        data-map-feature="true"
                        data-map-region="main"
                        data-location-id={entry.location.location_id}
                        data-province-code={entry.feature.properties.ADM1_PCODE}
                        role="button"
                        tabIndex={0}
                        aria-label={label}
                        aria-pressed={entry.location.location_id === selectedLocationId}
                        onClick={() => selectLocation(entry.location.location_id)}
                        onKeyDown={(event) => onFeatureKeyDown(event, entry.location.location_id)}
                      >
                        <title>{label}</title>
                      </path>
                    );
                  })}
                  {projectedLocations.map((entry) => {
                    const value = valueByLocation.get(entry.location.location_id) ?? null;
                    const selected = entry.location.location_id === selectedLocationId;
                    return (
                      <circle
                        key={`${entry.location.location_id}-marker`}
                        className={selected ? "ws-map-marker is-selected" : "ws-map-marker"}
                        cx={entry.marker.x}
                        cy={entry.marker.y}
                        r={selected ? 7 : 4}
                        fill={
                          minimum === null || maximum === null
                            ? "#90a5af"
                            : temperatureColor(value, minimum, maximum)
                        }
                        pointerEvents="none"
                      />
                    );
                  })}
                </g>
              </g>
              <text className="ws-map-north" x="49" y="50">
                BẮC
              </text>
            </svg>

            <aside className="ws-map-islands" aria-labelledby="ws-islands-title">
              <div>
                <span className="ws-map-inset-kicker">ĐẢO XA BỜ</span>
                <span className="ws-map-inset-caption">Địa giới nghiên cứu trước năm 2025</span>
              </div>
              <svg viewBox={ISLAND_VIEW_BOX} role="img" aria-labelledby="ws-islands-title">
                <title id="ws-islands-title">Đảo xa bờ trong bộ địa giới 63 đơn vị</title>
                <defs>
                  <clipPath id="ws-island-map-clip">
                    <rect
                      x={ISLAND_FRAME.x}
                      y={ISLAND_FRAME.y}
                      width={ISLAND_FRAME.width}
                      height={ISLAND_FRAME.height}
                      rx="18"
                    />
                  </clipPath>
                </defs>
                <rect
                  className="ws-map-inset-frame"
                  x={ISLAND_FRAME.x}
                  y={ISLAND_FRAME.y}
                  width={ISLAND_FRAME.width}
                  height={ISLAND_FRAME.height}
                  rx="18"
                />
                <g clipPath="url(#ws-island-map-clip)">
                  {projectedLocations.map((entry) => {
                    const value = valueByLocation.get(entry.location.location_id) ?? null;
                    return (
                      <path
                        key={`${entry.location.location_id}-island`}
                        className="ws-province-shape ws-island-shape"
                        d={entry.islandPath}
                        fill={
                          minimum === null || maximum === null
                            ? "#dce6e9"
                            : temperatureColor(value, minimum, maximum)
                        }
                        fillRule="evenodd"
                      />
                    );
                  })}
                </g>
              </svg>
            </aside>

            <fieldset className="ws-zoom-controls" aria-label="Điều khiển bản đồ">
              <legend className="ws-sr-only">Điều khiển bản đồ</legend>
              <button type="button" aria-label="Phóng to bản đồ" onClick={() => zoom(1)}>
                <Plus size={16} />
              </button>
              <button type="button" aria-label="Thu nhỏ bản đồ" onClick={() => zoom(-1)}>
                <Minus size={16} />
              </button>
              <button
                type="button"
                aria-label="Đặt lại vị trí bản đồ"
                onClick={() => setCamera({ scale: 1, x: 0, y: 0 })}
              >
                <RotateCcw size={15} />
              </button>
            </fieldset>
          </div>
        ) : (
          <div className="ws-map-unavailable" role="status">
            <strong>Chưa thể hiển thị bản đồ đã xác minh</strong>
            <span>
              Dữ liệu địa giới hoặc danh mục 63 địa điểm chưa tải đầy đủ. Bản đồ không thay bằng
              hình minh họa.
            </span>
          </div>
        )}
      </div>

      <div className="ws-map-footer">
        <section className="ws-temperature-legend" aria-labelledby="ws-temperature-legend-title">
          <span id="ws-temperature-legend-title">{valueLabel}</span>
          {minimum !== null && maximum !== null ? (
            <>
              <small>{minimum.toFixed(1)} °C</small>
              <div className="ws-legend-gradient" aria-hidden="true" />
              <small>{maximum.toFixed(1)} °C</small>
            </>
          ) : (
            <span className="ws-missing-legend">
              <i /> Chưa có dữ liệu xác minh
            </span>
          )}
        </section>
        <p>
          63 địa điểm dự báo theo địa giới hành chính trước năm 2025. Màu tỉnh lấy từ điểm nghiên
          cứu đại diện, không phải số đo trung bình cấp tỉnh. Nguồn ranh giới: Government of Viet
          Nam · OCHA ROAP / HDX COD-AB v01 · CC BY 3.0 IGO.
        </p>
      </div>
    </section>
  );
}
