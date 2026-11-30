import { Suspense } from "react";
import { WeatherStreamApp } from "@/components/weatherstream-app";

export const dynamic = "force-dynamic";

export default function Home() {
  return (
    <Suspense fallback={<div className="app-loading">Đang nạp dashboard…</div>}>
      <WeatherStreamApp />
    </Suspense>
  );
}
