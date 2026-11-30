import { NextResponse } from "next/server";
import { loadLiveWeatherSnapshot } from "@/lib/live-weather.server";

export const dynamic = "force-dynamic";

export async function GET() {
  const result = await loadLiveWeatherSnapshot();
  return NextResponse.json(result, {
    status: result.state === "UNAVAILABLE" ? 503 : 200,
    headers: {
      "Cache-Control": "no-store, max-age=0",
      Pragma: "no-cache",
      Vary: "Accept-Encoding",
    },
  });
}
