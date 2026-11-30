# WeatherStream Analytics Dashboard

The dashboard is a public, read-only Cloudflare Worker application backed by the verified frozen 168-hour cohort and the existing sanitized Live Weather R2 telemetry. It does not query Delta, Kafka, Spark, or Azure. No login, JWT, session, or Cloudflare Access is required. The Python exporter is the only publisher of scientific artifacts; the Worker reads checksummed JSON partitions through a fixed allowlist.

## Local setup

From the repository root in PowerShell:

```powershell
.venv\Scripts\python.exe -m analysis.dashboard_export --archive 'D:\HK1-2026-2027\Nhom11_BigData\weather-evidence-archive\cohort-evidence-cold.tar.gz' --output-root data/runtime/dashboard-export
pnpm --dir dashboard install --frozen-lockfile
pnpm --dir dashboard dev
```

Open `http://localhost:3000`. The default loader searches `data/runtime/dashboard-export/<package-id>`. To use another server-side package directory, set `DASHBOARD_ANALYTICS_DIR`; the directory must contain the pinned cohort package and valid artifact hashes. A package that fails validation closes analytics views rather than showing partial or fabricated numbers.

The Live Weather and public monitoring adapters read from the existing private `weather-live-forecasts` R2 bucket using server-side read-only credentials. Configure the documented `DASHBOARD_LIVE_WEATHER_R2_*` values in the Worker secret store. They are never sent to the browser. System Monitoring reads the current sanitized status sidecar and reports pipeline health, source freshness, delivery, completeness, and integrity independently. It does not query the Monitoring Worker or D1; alert records are reported as not provided because the sidecar does not contain alert events.

## Quality commands

```powershell
pnpm --dir dashboard test
pnpm --dir dashboard typecheck
pnpm --dir dashboard lint
pnpm --dir dashboard build
pnpm --dir dashboard test:e2e
.venv\Scripts\python.exe -m pytest -q tests/test_dashboard_export.py
git diff --check
```

See [architecture and security](architecture-and-security.md), [analytics contract](analytics-contract.md), [monitoring integration](monitoring-integration.md), and [operations and test evidence](operations-and-tests.md).

The separate Live Weather snapshot delivery and private R2 adapter are documented in [Phase 3C.3](live-weather-phase3c3.md). The Azure timer and R2 publication are not installed or verified.

## Release boundary

Historical package publication and the final Worker deployment are separate production operations. The dashboard serves only the pinned package and fixed run-scoped live snapshot; it never changes Azure pipelines or writes to R2. Keep publisher credentials separate from the Worker read-only key. See the [analytics publication runbook](analytics-r2-publisher.md) and [public monitoring contract](monitoring-integration.md) before release.
