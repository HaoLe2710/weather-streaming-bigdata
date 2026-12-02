import { NextResponse } from "next/server";
import { loadLiveWeatherV2Summary } from "@/lib/live-weather-v2.server";

export const dynamic = "force-dynamic";

export async function GET(request: Request) {
  if (new URL(request.url).searchParams.size > 0) {
    return NextResponse.json({ error: "SUMMARY_QUERY_NOT_SUPPORTED" }, { status: 400 });
  }
  const result = await loadLiveWeatherV2Summary();
  return NextResponse.json(result, {
    status: result.state === "UNAVAILABLE" ? 503 : 200,
    headers: {
      "Cache-Control": "no-store, max-age=0",
      Pragma: "no-cache",
      Vary: "Accept-Encoding",
    },
  });
}
