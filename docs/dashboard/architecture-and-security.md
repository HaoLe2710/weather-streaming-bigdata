# Architecture and security

```text
Frozen archive (read-only)
  -> analysis/dashboard_export.py (verify, reconcile, recompute)
  -> immutable JSON package under ignored data/runtime/dashboard-export/<id>
  -> Next.js Server Component verifies manifest and artifact hashes
  -> allowlisted analytics Route Handler
  -> browser filters, ECharts, TanStack tables and CSV/print

Browser -> public monitoring Route Handler -> allowlisted projection of checksummed R2 status sidecar
Azure Delta (pinned, read-only) -> scheduled local snapshot -> verified private R2 -> server-only Live Weather adapter
```

The static package is pinned to run `20261010T111433Z-prospective-live-t2h-v1`, cohort `prospective-t2h-20261010T120000Z`, and the exact source archive SHA. It contains cohort summary, 168 hourly summaries, 63 location summaries, integrity details, error distributions, and eight UTC-date row partitions. Route paths accept only package IDs and manifest-listed artifacts; each response is checked against byte length and SHA-256.

The analytics loader is server-only. Client components receive only the verified bootstrap and user-selected row partitions. No raw archive, local results path, Delta path, credential, or Azure runtime object is served.

Live Weather uses a separate run-scoped path and never writes to Monitoring Worker or D1. Its local/R2 source mode is server-selected and the browser receives only a verified sanitized envelope. The Phase 3C.3 scheduler template is not installed or enabled; see [the operations runbook](live-weather-phase3c3.md).

The public monitoring endpoint has one fixed, query-free summary response. It reads only the existing checksum-validated R2 status sidecar and projects fields through a strict Zod schema and finite reason-code allowlist. It does not proxy arbitrary Workers or D1, and returns a bounded generic unavailable summary on read failure. No telemetry is not treated as healthy. `UNKNOWN`, source `STALE`, `UNAVAILABLE`, and `DEGRADED` remain distinct.

The UI only surfaces allowlisted summary fields. It omits credentials, internal addresses, raw logs, snapshot hashes, and raw alert detail. The current status sidecar does not carry alert records, so the UI says so explicitly instead of reporting zero alerts. The Worker retains only server-side read credentials; the R2 publisher uses separate write credentials.

Analytics artifact routes accept only the pinned package ID and manifest-listed paths; integrity validation remains enabled for public requests. All endpoints are read-only and no authentication gate is present. The application sets `X-Content-Type-Options`, `Referrer-Policy`, `X-Frame-Options`, and a restrictive `Permissions-Policy`.
