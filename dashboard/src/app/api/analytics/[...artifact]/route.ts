import {
  AnalyticsIntegrityError,
  AnalyticsSourceUnavailableError,
  readAnalyticsArtifactById,
} from "@/lib/analytics.server";

export const dynamic = "force-dynamic";

type RouteContext = {
  params: Promise<{ artifact: string[] }>;
};

export async function GET(_request: Request, context: RouteContext): Promise<Response> {
  const { artifact } = await context.params;
  if (artifact.length < 2) {
    return Response.json({ error: "Artifact not found." }, { status: 404 });
  }
  const [packageId, ...pathParts] = artifact;
  const artifactName = pathParts.join("/");
  try {
    const bytes = await readAnalyticsArtifactById(packageId, artifactName);
    return new Response(new Uint8Array(bytes), {
      headers: {
        "Content-Type": "application/json; charset=utf-8",
        "Cache-Control": "no-store, max-age=0",
        "X-Content-Type-Options": "nosniff",
        "Referrer-Policy": "no-referrer",
      },
    });
  } catch (error) {
    const integrityFailure = error instanceof AnalyticsIntegrityError;
    const sourceUnavailable = error instanceof AnalyticsSourceUnavailableError;
    const message = integrityFailure
      ? "Verified analytics artifact is unavailable or failed integrity validation."
      : "Analytics artifact could not be read.";
    return Response.json(
      { error: message },
      {
        status: integrityFailure ? 404 : sourceUnavailable ? 503 : 500,
        headers: {
          "Cache-Control": "no-store",
          "X-Content-Type-Options": "nosniff",
          "Referrer-Policy": "no-referrer",
        },
      },
    );
  }
}
