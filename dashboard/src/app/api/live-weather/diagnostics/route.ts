import { NextResponse } from "next/server";
import { loadLiveWeatherV2Observability } from "@/lib/live-weather-v2-observability.server";

export const dynamic = "force-dynamic";

export async function GET() {
  const result = await loadLiveWeatherV2Observability();
  return NextResponse.json(result, {
    status: 200,
    headers: {
      "Cache-Control": "no-store, max-age=0",
      Pragma: "no-cache",
      Vary: "Accept-Encoding",
    },
  });
}
