import { NextResponse } from "next/server";
import { loadLiveWeatherObservability } from "@/lib/live-weather-observability.server";

export const dynamic = "force-dynamic";

export async function GET() {
  const result = await loadLiveWeatherObservability();
  return NextResponse.json(result, {
    status: 200,
    headers: {
      "Cache-Control": "no-store, max-age=0",
      Pragma: "no-cache",
      Vary: "Accept-Encoding",
    },
  });
}
