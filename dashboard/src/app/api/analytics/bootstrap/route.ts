import { AnalyticsIntegrityError, loadAnalyticsBootstrap } from "@/lib/analytics.server";

export const dynamic = "force-dynamic";

export async function GET(): Promise<Response> {
  try {
    const result = await loadAnalyticsBootstrap();
    if (!result) {
      return Response.json(
        { error: "VERIFIED_ANALYTICS_UNAVAILABLE" },
        { status: 503, headers: { "Cache-Control": "no-store" } },
      );
    }
    return Response.json(result, {
      headers: {
        "Cache-Control": "no-store, max-age=0",
        "X-Content-Type-Options": "nosniff",
        "Referrer-Policy": "no-referrer",
      },
    });
  } catch (error) {
    return Response.json(
      {
        error:
          error instanceof AnalyticsIntegrityError
            ? "VERIFIED_ANALYTICS_INTEGRITY_FAILURE"
            : "ANALYTICS_SOURCE_UNAVAILABLE",
      },
      { status: 503, headers: { "Cache-Control": "no-store" } },
    );
  }
}
