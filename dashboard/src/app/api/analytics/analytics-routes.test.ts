import { beforeEach, describe, expect, it, vi } from "vitest";

const { bootstrapMock, artifactMock } = vi.hoisted(() => ({
  bootstrapMock: vi.fn(),
  artifactMock: vi.fn(),
}));

vi.mock("@/lib/analytics.server", () => ({
  AnalyticsIntegrityError: class AnalyticsIntegrityError extends Error {},
  AnalyticsSourceUnavailableError: class AnalyticsSourceUnavailableError extends Error {},
  loadAnalyticsBootstrap: bootstrapMock,
  readAnalyticsArtifactById: artifactMock,
}));

import { GET as getAnalyticsArtifact } from "@/app/api/analytics/[...artifact]/route";
import { GET as getAnalyticsBootstrap } from "@/app/api/analytics/bootstrap/route";
import { AnalyticsIntegrityError, AnalyticsSourceUnavailableError } from "@/lib/analytics.server";

beforeEach(() => {
  bootstrapMock.mockReset();
  artifactMock.mockReset();
});

describe("public read-only analytics routes", () => {
  it("serves verified package data without a session or authorization header", async () => {
    bootstrapMock.mockResolvedValue({ manifest: { package_id: "b4c8e5e2f7ed6ca8b07b" } });
    artifactMock.mockResolvedValue(new TextEncoder().encode('{"rows":[]}'));
    const request = new Request("https://dashboard.example.invalid/api/analytics/bootstrap");

    const bootstrap = await getAnalyticsBootstrap();
    const artifact = await getAnalyticsArtifact(request, {
      params: Promise.resolve({ artifact: ["b4c8e5e2f7ed6ca8b07b", "summary.json"] }),
    });

    expect(bootstrap.status).toBe(200);
    expect(bootstrap.headers.get("cache-control")).toContain("no-store");
    expect(artifact.status).toBe(200);
    expect(artifact.headers.get("cache-control")).toContain("no-store");
    expect(artifactMock).toHaveBeenCalledWith("b4c8e5e2f7ed6ca8b07b", "summary.json");
  });

  it("does not synthesize an absent package and preserves integrity failure behavior", async () => {
    bootstrapMock.mockResolvedValue(null);
    const bootstrap = await getAnalyticsBootstrap();
    expect(bootstrap.status).toBe(503);
    expect(await bootstrap.json()).toEqual({ error: "VERIFIED_ANALYTICS_UNAVAILABLE" });

    artifactMock.mockRejectedValue(new AnalyticsIntegrityError("bad digest"));
    const artifact = await getAnalyticsArtifact(
      new Request("https://dashboard.example.invalid/api/analytics/x/summary.json"),
      { params: Promise.resolve({ artifact: ["b4c8e5e2f7ed6ca8b07b", "summary.json"] }) },
    );
    expect(artifact.status).toBe(404);
    expect(artifact.headers.get("cache-control")).toContain("no-store");
  });

  it("returns unavailable for source access failures without exposing the exception", async () => {
    const privateMessage = "private R2 access denied";
    bootstrapMock.mockRejectedValue(new AnalyticsSourceUnavailableError(privateMessage));
    artifactMock.mockRejectedValue(new AnalyticsSourceUnavailableError(privateMessage));

    const bootstrap = await getAnalyticsBootstrap();
    const artifact = await getAnalyticsArtifact(
      new Request(
        "https://dashboard.example.invalid/api/analytics/b4c8e5e2f7ed6ca8b07b/summary.json",
      ),
      { params: Promise.resolve({ artifact: ["b4c8e5e2f7ed6ca8b07b", "summary.json"] }) },
    );

    expect(bootstrap.status).toBe(503);
    expect(await bootstrap.json()).toEqual({ error: "ANALYTICS_SOURCE_UNAVAILABLE" });
    expect(artifact.status).toBe(503);
    const body = await artifact.text();
    expect(body).toContain("Analytics artifact could not be read.");
    expect(body).not.toContain(privateMessage);
  });
});
