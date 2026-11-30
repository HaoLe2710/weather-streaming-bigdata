import { Suspense } from "react";
import { DashboardApp } from "@/components/dashboard-app";

export const dynamic = "force-dynamic";

export default function Home() {
  return (
    <Suspense fallback={<div className="app-loading">Đang nạp dashboard…</div>}>
      <DashboardApp bootstrap={null} integrityError={false} />
    </Suspense>
  );
}
