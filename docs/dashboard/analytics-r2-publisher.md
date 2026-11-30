# Frozen dashboard analytics R2 publication

This workflow publishes only the verified October 2026 T+2h package to the
private `weather-live-forecasts` bucket under the immutable prefix
`dashboard-analytics/b4c8e5e2f7ed6ca8b07b/`. It does not update the Live Weather
snapshot or its `current.json` pointer.

## Gates before publication

1. Confirm the source archive SHA-256 is
   `5162d960c89f9b944dc09c3e5ee46626ae766c5da8e26fe850f64d781eed0768` and use
   the existing exporter to produce the package.
2. Confirm the package manifest SHA-256 is
   `c623b2bbff462780506e8605d2518c3f8fcd0245a94fb22c46d753a0f8b8b4fe`, with
   cohort `prospective-t2h-20261010T120000Z`, run
   `20261010T111433Z-prospective-live-t2h-v1`, and 10,584/10,584 evaluated slots.
3. Issue a dedicated R2 credential with the minimum required permissions for
   the `weather-live-forecasts` bucket. Keep it separate from the dashboard's
   read-only key. The publisher itself is pinned to the immutable analytics
   prefix; never use the dashboard reader credential or a broad account token.
4. Confirm the public Worker has the documented server-side R2 read-only
   credential. Analytics and monitoring are public read-only endpoints; neither
   uses Cloudflare Access, login, JWT, or a monitoring API token.

## Publish and verify

When the package needs to be (re)generated from the archived official
evidence, use the existing exporter; it verifies the frozen cohort and will
refuse to replace an immutable package with different content:

```powershell
\.venv\Scripts\python.exe -m analysis.dashboard_export `
  --archive 'D:\HK1-2026-2027\Nhom11_BigData\weather-evidence-archive\cohort-evidence-cold.tar.gz' `
  --output-root data/runtime/dashboard-export
```

Install the pinned S3 SDK dependency in a local Python environment if needed:

```powershell
\.venv\Scripts\python.exe -m pip install -r analysis/dashboard_r2_publisher_requirements.txt
```

Provide these values through a secret manager or the current shell environment;
do not put credentials in source files, command arguments, or logs:

```text
DASHBOARD_ANALYTICS_PUBLISH_ACCESS_KEY_ID
DASHBOARD_ANALYTICS_PUBLISH_SECRET_ACCESS_KEY
DASHBOARD_ANALYTICS_R2_ENDPOINT
DASHBOARD_ANALYTICS_R2_BUCKET=weather-live-forecasts
```

Then run from the repository root:

```powershell
\.venv\Scripts\python.exe -m analysis.dashboard_r2_publisher
```

The publisher validates the pinned manifest, every artifact checksum, the
checksums manifest, paths, sizes, cohort identity, and dimensions before any
network call. Existing objects are never overwritten: identical objects are
read back and verified, while conflicting bytes fail closed. The manifest is
uploaded last as the package discovery marker, so readers do not see a new
package before every artifact passes remote read-back verification. A successful
first publication reports `PUBLISHED_VERIFIED`; an idempotent repeat reports
`NO_CHANGE`. Both outcomes verify remote bytes. The publisher never writes a
pointer or deletes an object.

## Dashboard deployment and rollback

Deploy the Dashboard only after publication, the public summary contract,
Worker compatibility, and the full release gates have passed. Record the
pre-deployment Worker version from Cloudflare before changing traffic. Verify
the production homepage, public Live Weather and diagnostics routes, public
analytics bootstrap/artifacts, and public monitoring summary. If verification fails, restore the recorded Worker version. Keep
the immutable analytics package in R2; rollback does not delete evidence.

## Current verification boundary

The publisher implementation is tested locally with an isolated in-memory R2
client and the authoritative local package is validated without network
access. Production publication and deployment have not been performed by this workflow.
