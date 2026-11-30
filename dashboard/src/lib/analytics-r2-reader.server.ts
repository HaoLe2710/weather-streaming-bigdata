import "server-only";

const EXPECTED_PACKAGE_ID = "b4c8e5e2f7ed6ca8b07b";
const PACKAGE_PREFIX = `dashboard-analytics/${EXPECTED_PACKAGE_ID}`;
const EXPECTED_BUCKET = "weather-live-forecasts";
const MAX_R2_OBJECT_BYTES = 4_000_000;
const EMPTY_SHA256 = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855";
const ALLOWED_OBJECTS = new Set([
  "manifest.json",
  "checksums.json",
  "error-distributions.json",
  "hourly.json",
  "integrity.json",
  "locations.json",
  "summary.json",
  ...Array.from(
    { length: 8 },
    (_, index) => `partitions/2026-10-${String(index + 10).padStart(2, "0")}.json`,
  ),
]);

type Environment = Readonly<Record<string, string | undefined>>;
type ReaderOptions = {
  env?: Environment;
  fetcher?: typeof fetch;
  now?: Date;
};

export class AnalyticsR2ReadError extends Error {
  readonly $metadata: { httpStatusCode: number };

  constructor(status: number) {
    super(status === 404 ? "R2 analytics object not found" : "R2 analytics object unavailable");
    this.name = status === 404 ? "NoSuchKey" : "AnalyticsR2ReadError";
    this.$metadata = { httpStatusCode: status };
  }
}

function toHex(bytes: Uint8Array): string {
  return [...bytes].map((value) => value.toString(16).padStart(2, "0")).join("");
}

function toArrayBuffer(bytes: Uint8Array): ArrayBuffer {
  return bytes.slice().buffer as ArrayBuffer;
}

async function sha256Hex(value: string): Promise<string> {
  return toHex(
    new Uint8Array(
      await crypto.subtle.digest("SHA-256", toArrayBuffer(new TextEncoder().encode(value))),
    ),
  );
}

async function hmac(key: Uint8Array, value: string): Promise<Uint8Array> {
  const imported = await crypto.subtle.importKey(
    "raw",
    toArrayBuffer(key),
    { name: "HMAC", hash: "SHA-256" },
    false,
    ["sign"],
  );
  return new Uint8Array(
    await crypto.subtle.sign("HMAC", imported, toArrayBuffer(new TextEncoder().encode(value))),
  );
}

function awsEncode(value: string): string {
  return encodeURIComponent(value).replace(
    /[!'()*]/gu,
    (character) => `%${character.charCodeAt(0).toString(16).toUpperCase()}`,
  );
}

function readSettings(env: Environment) {
  const endpoint = env.DASHBOARD_LIVE_WEATHER_R2_ENDPOINT ?? "";
  const bucket = env.DASHBOARD_LIVE_WEATHER_R2_BUCKET ?? "";
  const accessKeyId = env.DASHBOARD_LIVE_WEATHER_R2_ACCESS_KEY_ID ?? "";
  const secretAccessKey = env.DASHBOARD_LIVE_WEATHER_R2_SECRET_ACCESS_KEY ?? "";
  if (!endpoint || !bucket || !accessKeyId || !secretAccessKey) {
    throw new Error("R2 analytics reader configuration is unavailable.");
  }

  let parsed: URL;
  try {
    parsed = new URL(endpoint);
  } catch {
    throw new Error("R2 analytics reader configuration is invalid.");
  }
  if (
    parsed.protocol !== "https:" ||
    !/^[a-f0-9]{32}\.r2\.cloudflarestorage\.com$/iu.test(parsed.hostname) ||
    !["", "/"].includes(parsed.pathname) ||
    parsed.port ||
    parsed.username ||
    parsed.password ||
    parsed.search ||
    parsed.hash ||
    bucket !== EXPECTED_BUCKET
  ) {
    throw new Error("R2 analytics reader configuration is invalid.");
  }
  return { endpoint: parsed.origin, bucket, accessKeyId, secretAccessKey, hostname: parsed.host };
}

function objectPath(key: string, maxBytes: number): string {
  const prefix = `${PACKAGE_PREFIX}/`;
  const relative = key.startsWith(prefix) ? key.slice(prefix.length) : "";
  if (
    !ALLOWED_OBJECTS.has(relative) ||
    !Number.isSafeInteger(maxBytes) ||
    maxBytes <= 0 ||
    maxBytes > MAX_R2_OBJECT_BYTES
  ) {
    throw new Error("R2 analytics object is outside the fixed package allowlist.");
  }
  return `/${awsEncode(EXPECTED_BUCKET)}/${[PACKAGE_PREFIX, relative]
    .map((part) => part.split("/").map(awsEncode).join("/"))
    .join("/")}`;
}

async function readBoundedBody(response: Response, maxBytes: number): Promise<Uint8Array> {
  const declaredLength = response.headers.get("content-length");
  if (declaredLength !== null) {
    const parsedLength = Number(declaredLength);
    if (!Number.isSafeInteger(parsedLength) || parsedLength < 0 || parsedLength > maxBytes) {
      throw new Error("R2 analytics object exceeds its byte limit.");
    }
  }

  if (!response.body) return new Uint8Array();
  const reader = response.body.getReader();
  const chunks: Uint8Array[] = [];
  let length = 0;
  try {
    while (true) {
      const { done, value } = await reader.read();
      if (done) break;
      length += value.byteLength;
      if (length > maxBytes) {
        await reader.cancel();
        throw new Error("R2 analytics object exceeds its byte limit.");
      }
      chunks.push(value);
    }
  } finally {
    reader.releaseLock();
  }
  const bytes = new Uint8Array(length);
  let offset = 0;
  for (const chunk of chunks) {
    bytes.set(chunk, offset);
    offset += chunk.byteLength;
  }
  if (declaredLength !== null && Number(declaredLength) !== bytes.byteLength) {
    throw new Error("R2 analytics object length does not match its response metadata.");
  }
  return bytes;
}

/** Read one allowlisted immutable package object using Worker Web APIs only. */
export async function readAnalyticsR2Object(
  key: string,
  maxBytes: number,
  options: ReaderOptions = {},
): Promise<Uint8Array> {
  const path = objectPath(key, maxBytes);
  const settings = readSettings(options.env ?? process.env);
  const now = options.now ?? new Date();
  const amzDate = now.toISOString().replace(/[:-]|\.\d{3}/gu, "");
  const shortDate = amzDate.slice(0, 8);
  const scope = `${shortDate}/auto/s3/aws4_request`;
  const url = new URL(`${settings.endpoint}${path}`);
  const signedHeaders = "host;x-amz-content-sha256;x-amz-date";
  const canonicalHeaders = [
    `host:${settings.hostname}`,
    `x-amz-content-sha256:${EMPTY_SHA256}`,
    `x-amz-date:${amzDate}`,
  ].join("\n");
  const canonicalRequest = [
    "GET",
    url.pathname,
    "",
    `${canonicalHeaders}\n`,
    signedHeaders,
    EMPTY_SHA256,
  ].join("\n");
  const stringToSign = ["AWS4-HMAC-SHA256", amzDate, scope, await sha256Hex(canonicalRequest)].join(
    "\n",
  );

  const dateKey = await hmac(
    new TextEncoder().encode(`AWS4${settings.secretAccessKey}`),
    shortDate,
  );
  const regionKey = await hmac(dateKey, "auto");
  const serviceKey = await hmac(regionKey, "s3");
  const signingKey = await hmac(serviceKey, "aws4_request");
  const signature = toHex(await hmac(signingKey, stringToSign));
  const authorization =
    `AWS4-HMAC-SHA256 Credential=${settings.accessKeyId}/${scope}, ` +
    `SignedHeaders=${signedHeaders}, Signature=${signature}`;

  let response: Response;
  try {
    response = await (options.fetcher ?? fetch)(url, {
      method: "GET",
      headers: {
        Authorization: authorization,
        "x-amz-content-sha256": EMPTY_SHA256,
        "x-amz-date": amzDate,
      },
      signal: AbortSignal.timeout(10_000),
      cache: "no-store",
    });
  } catch {
    throw new Error("R2 analytics object request failed.");
  }
  if (!response.ok) throw new AnalyticsR2ReadError(response.status);
  return readBoundedBody(response, maxBytes);
}
