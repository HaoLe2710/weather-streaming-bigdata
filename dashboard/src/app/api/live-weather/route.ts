import { NextResponse } from "next/server";

export const dynamic = "force-dynamic";

export async function GET(): Promise<Response> {
  return NextResponse.json(
    {
      error: "LIVE_WEATHER_V1_ROUTE_RETIRED",
      replacement: "/api/live-weather/bounded",
    },
    {
      status: 410,
      headers: {
        "Cache-Control": "no-store, max-age=0",
        Pragma: "no-cache",
        Vary: "Accept-Encoding",
      },
    },
  );
}
