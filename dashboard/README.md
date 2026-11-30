# WeatherStream Analytics

Public read-only interactive analytics for the verified T+2h LIVE_PROSPECTIVE 168-hour cohort. No login, JWT, session, or Cloudflare Access is required. See [`../docs/dashboard/README.md`](../docs/dashboard/README.md) for setup, architecture, security boundaries, quality gates, and the release runbook.

The separate **Live Weather** section reads a versioned, checksummed snapshot through a server-only adapter. It supports backward-compatible `local` mode and server-only private R2 mode; its delivery protocol, Azure systemd templates, integrity boundaries, and cloud verification steps are in [`../docs/dashboard/live-weather-phase3c3.md`](../docs/dashboard/live-weather-phase3c3.md). The supplied Delta v12 snapshot exists locally and its pointer/manifest/snapshot hashes reconcile. Azure continuous operation and R2 publication have not been verified.

## Run locally

From repository root in PowerShell:

```powershell
.venv\Scripts\python.exe -m analysis.dashboard_export --archive 'D:\HK1-2026-2027\Nhom11_BigData\weather-evidence-archive\cohort-evidence-cold.tar.gz' --output-root data/runtime/dashboard-export
pnpm --dir dashboard install --frozen-lockfile
pnpm --dir dashboard dev
```

Open `http://localhost:3000`. The package loader defaults to `data/runtime/dashboard-export/` and will only serve the frozen run/cohort and pinned source archive SHA.

For local mode, copy the complete real snapshot run directory to `data/runtime/live-weather/20261128T184335Z-dashboard-live-t2h/` or set the server-only `DASHBOARD_LIVE_WEATHER_DIR` variable. For a deployed Next.js server, set `DASHBOARD_LIVE_WEATHER_SOURCE=r2` and provide private R2 read credentials only through its server secret store. The Live Weather panel shows `UNAVAILABLE` until it can verify a pointer, manifest, and snapshot. Tests use temporary fixtures; no synthetic live dataset is included.

System Monitoring reads the existing sanitized, checksummed delivery status sidecar from the same private R2 bucket through a fixed server-side reader. The API exposes only a strict allowlisted summary. It does not proxy the Cloudflare Monitoring backend, access D1, or require a monitoring token. Missing or expired telemetry remains `UNKNOWN`/`UNAVAILABLE`; source staleness is reported separately from pipeline health.

## Commands

```powershell
pnpm --dir dashboard test
pnpm --dir dashboard typecheck
pnpm --dir dashboard lint
pnpm --dir dashboard build
pnpm --dir dashboard test:e2e
```
