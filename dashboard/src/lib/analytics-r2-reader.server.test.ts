import { afterEach, describe, expect, it, vi } from "vitest";
import { readAnalyticsR2Object } from "@/lib/analytics-r2-reader.server";

const TEST_ENV = {
  DASHBOARD_LIVE_WEATHER_R2_ENDPOINT:
    "https://0123456789abcdef0123456789abcdef.r2.cloudflarestorage.com/",
  DASHBOARD_LIVE_WEATHER_R2_BUCKET: "weather-live-forecasts",
  DASHBOARD_LIVE_WEATHER_R2_ACCESS_KEY_ID: "test-reader-access-key",
  DASHBOARD_LIVE_WEATHER_R2_SECRET_ACCESS_KEY: "test-reader-secret-key-never-log",
};
const OBJECT_KEY = "dashboard-analytics/b4c8e5e2f7ed6ca8b07b/summary.json";
const FIXED_NOW = new Date("2026-11-29T17:18:20.000Z");

afterEach(() => {
  vi.restoreAllMocks();
});

describe("Worker-compatible analytics R2 reader", () => {
  it("signs a fixed private object GET with Web Crypto and returns bounded bytes", async () => {
    const fetcher = vi.fn(
      async (_input: RequestInfo | URL, _init?: RequestInit) =>
        new Response('{"verified":true}', {
          status: 200,
          headers: { "content-length": "17" },
        }),
    );

    const bytes = await readAnalyticsR2Object(OBJECT_KEY, 128, {
      env: TEST_ENV,
      fetcher,
      now: FIXED_NOW,
    });

    expect(new TextDecoder().decode(bytes)).toBe('{"verified":true}');
    expect(fetcher).toHaveBeenCalledTimes(1);
    const [requestUrl, requestInit] = fetcher.mock.calls[0] as [URL, RequestInit];
    expect(requestUrl.toString()).toBe(
      "https://0123456789abcdef0123456789abcdef.r2.cloudflarestorage.com/" +
        "weather-live-forecasts/dashboard-analytics/b4c8e5e2f7ed6ca8b07b/summary.json",
    );
    const headers = new Headers(requestInit.headers);
    expect(headers.get("x-amz-date")).toBe("20261129T171820Z");
    expect(headers.get("x-amz-content-sha256")).toBe(
      "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
    );
    expect(headers.get("authorization")).toMatch(
      /^AWS4-HMAC-SHA256 Credential=test-reader-access-key\/20261129\/auto\/s3\/aws4_request, SignedHeaders=host;x-amz-content-sha256;x-amz-date, Signature=[a-f0-9]{64}$/u,
    );
    expect(headers.get("authorization")).toContain(
      "Signature=3517c27163e465ca95a95289cbb1463d64d1384507fd16ff1b467775e4fe3b04",
    );
    expect(headers.get("authorization")).not.toContain(
      TEST_ENV.DASHBOARD_LIVE_WEATHER_R2_SECRET_ACCESS_KEY,
    );
  });

  it("rejects non-package keys before making a network request", async () => {
    const fetcher = vi.fn();
    await expect(
      readAnalyticsR2Object("dashboard-analytics/other-package/summary.json", 128, {
        env: TEST_ENV,
        fetcher,
        now: FIXED_NOW,
      }),
    ).rejects.toThrow("fixed package allowlist");
    expect(fetcher).not.toHaveBeenCalled();
  });

  it("rejects non-HTTPS and wrong-bucket configuration before fetching", async () => {
    const fetcher = vi.fn();
    await expect(
      readAnalyticsR2Object(OBJECT_KEY, 128, {
        env: {
          ...TEST_ENV,
          DASHBOARD_LIVE_WEATHER_R2_ENDPOINT: "http://localhost:9000",
        },
        fetcher,
        now: FIXED_NOW,
      }),
    ).rejects.toThrow("configuration is invalid");
    await expect(
      readAnalyticsR2Object(OBJECT_KEY, 128, {
        env: { ...TEST_ENV, DASHBOARD_LIVE_WEATHER_R2_BUCKET: "another-bucket" },
        fetcher,
        now: FIXED_NOW,
      }),
    ).rejects.toThrow("configuration is invalid");
    expect(fetcher).not.toHaveBeenCalled();
  });

  it("maps a missing R2 object to the safe not-found classification", async () => {
    const fetcher = vi.fn(
      async (_input: RequestInfo | URL, _init?: RequestInit) => new Response(null, { status: 404 }),
    );
    await expect(
      readAnalyticsR2Object(OBJECT_KEY, 128, { env: TEST_ENV, fetcher, now: FIXED_NOW }),
    ).rejects.toMatchObject({ name: "NoSuchKey", $metadata: { httpStatusCode: 404 } });
  });

  it("enforces declared and streamed byte limits", async () => {
    const declaredTooLarge = vi.fn(
      async (_input: RequestInfo | URL, _init?: RequestInit) =>
        new Response("{}", { status: 200, headers: { "content-length": "129" } }),
    );
    await expect(
      readAnalyticsR2Object(OBJECT_KEY, 128, {
        env: TEST_ENV,
        fetcher: declaredTooLarge,
        now: FIXED_NOW,
      }),
    ).rejects.toThrow("byte limit");

    const streamedTooLarge = vi.fn(
      async (_input: RequestInfo | URL, _init?: RequestInit) =>
        new Response("x".repeat(129), { status: 200 }),
    );
    await expect(
      readAnalyticsR2Object(OBJECT_KEY, 128, {
        env: TEST_ENV,
        fetcher: streamedTooLarge,
        now: FIXED_NOW,
      }),
    ).rejects.toThrow("byte limit");
  });

  it("does not return raw fetch exceptions", async () => {
    const fetcher = vi.fn(async (_input: RequestInfo | URL, _init?: RequestInit) => {
      throw new Error("sensitive upstream detail");
    });
    await expect(
      readAnalyticsR2Object(OBJECT_KEY, 128, { env: TEST_ENV, fetcher, now: FIXED_NOW }),
    ).rejects.toThrow("R2 analytics object request failed");
  });
});
