import { NextResponse } from "next/server";
import { LiveWeatherV2ReadError, loadLiveWeatherV2Timeline } from "@/lib/live-weather-v2.server";

export const dynamic = "force-dynamic";

const publicHeaders = {
  "Cache-Control": "no-store, max-age=0",
  "X-Content-Type-Options": "nosniff",
  "Referrer-Policy": "no-referrer",
  Vary: "Accept-Encoding",
};

export async function GET(request: Request): Promise<Response> {
  const params = new URL(request.url).searchParams;
  const locationId = params.get("location_id");
  const cursor = params.get("cursor");
  if (!locationId || [...params.keys()].some((key) => !["location_id", "cursor"].includes(key))) {
    return NextResponse.json(
      { error: "TIMELINE_QUERY_INVALID" },
      { status: 400, headers: publicHeaders },
    );
  }
  try {
    const result = await loadLiveWeatherV2Timeline(locationId, cursor);
    return NextResponse.json(result, { status: 200, headers: publicHeaders });
  } catch (error) {
    if (error instanceof LiveWeatherV2ReadError) {
      return NextResponse.json(
        { error: error.code },
        { status: error.status, headers: publicHeaders },
      );
    }
    return NextResponse.json(
      { error: "TIMELINE_UNAVAILABLE" },
      { status: 503, headers: publicHeaders },
    );
  }
}
