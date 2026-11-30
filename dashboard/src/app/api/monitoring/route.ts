import { NextResponse } from "next/server";
import {
  loadPublicMonitoringSummary,
  unavailablePublicMonitoringSummary,
} from "@/lib/public-monitoring.server";

export const dynamic = "force-dynamic";

const publicHeaders = {
  "Cache-Control": "public, no-store, max-age=0",
  "X-Content-Type-Options": "nosniff",
  "Referrer-Policy": "no-referrer",
  Vary: "Accept-Encoding",
};

export async function GET(request: Request): Promise<Response> {
  if (new URL(request.url).searchParams.size > 0) {
    return NextResponse.json(
      { error: "Monitoring summary does not accept query parameters." },
      { status: 400, headers: publicHeaders },
    );
  }

  try {
    const result = await loadPublicMonitoringSummary();
    return NextResponse.json(result, { status: 200, headers: publicHeaders });
  } catch {
    return NextResponse.json(unavailablePublicMonitoringSummary(), {
      status: 503,
      headers: publicHeaders,
    });
  }
}
