# Operations and test evidence

## Rebuild the package

From repository root:

```powershell
.venv\Scripts\python.exe -m analysis.dashboard_export --archive 'D:\HK1-2026-2027\Nhom11_BigData\weather-evidence-archive\cohort-evidence-cold.tar.gz' --output-root data/runtime/dashboard-export
```

The command verifies the archive and creates or reuses an immutable, ignored package ID. A mismatched existing destination is refused. Do not edit files inside the package by hand.

## Local quality gates

Run the commands from `docs/dashboard/README.md`. The Python integration test verifies the real archive and metric parity. Vitest covers schema/integrity validation, public analytics and monitoring routes, live telemetry projection, and UI state. Playwright covers the public dashboard routes, row inspection, filtered CSV download, monitoring state, and a mobile-width layout check.

## Historical Phase 3B verification

Local verification on 2026-11-29:

- Evidence exporter: **PASS**. Archive SHA-256 `5162d960c89f9b944dc09c3e5ee46626ae766c5da8e26fe850f64d781eed0768`; 216 archived files; 202/204 checksum entries pass and the two documented producer-runtime exceptions remain classified as `KNOWN_RUNTIME_EXCEPTION`.
- Frozen cohort: **PASS**. Run `20261010T111433Z-prospective-live-t2h-v1`, cohort `prospective-t2h-20261010T120000Z`, protocol `T2H_LIVE_PROSPECTIVE_168H_V1`; 168 hours × 63 locations = 10,584 expected/evaluated slots. Parquet content reconciles against all 10,584 source-state slots.
- Scientific parity: **PASS**. Exported XGBoost MAE `1.076518291`, RMSE `1.331894174`, bias `+0.897766949`, R² `0.791667907`; persistence MAE `1.207388511`, RMSE `1.629964363`, bias `−0.006141345`, R² `0.687986807`. Issuance SLO remains 0/168; coverage is not presented as SLO compliance.
- Dashboard tests: **PASS**. Vitest 7/7; Playwright 2/2 (desktop navigation/drill-down/CSV/Monitoring and mobile overflow/navigation).
- Python exporter tests: **PASS**, 5/5. Dashboard `lint`, `typecheck`, and optimized production `build`: **PASS**.
- Legacy smoke: **PASS at the time**, before the public dashboard implementation. Its token-gated Monitoring result is historical and is not the current public API contract.
- Azure and Cloudflare were not accessed or changed. No deployment, cohort operation, model training, or source-evidence rewrite was performed.

## Public dashboard verification on 2026-11-30

- Public dashboard tests: **PASS**, Vitest 13 files / 58 tests; Playwright 3/3 against the built local Worker Preview.
- Python suite: **PASS**, 401 passed, 13 skipped, 29 subtests passed. `compileall`: **PASS**.
- Dashboard lint: **PASS**. TypeScript: **PASS** after regenerating route types with `next typegen` (a stale Next dev process had left incompatible generated types on the first attempt).
- Cloudflare Worker build: **PASS**. The build reports non-blocking sourcemap and bundle-size warnings.
- Worker Preview `/` and `/api/monitoring`: **PASS**. The public summary uses the existing R2 sidecar and verified live snapshot; at preview time source freshness was `SOURCE_STALE`, pipeline telemetry was `HEALTHY`, and delivery was `CURRENT`. These are separate signals; this is not a claim that Azure components were independently probed.
- Worker Preview `/api/analytics/bootstrap`: HTTP 503 `VERIFIED_ANALYTICS_INTEGRITY_FAILURE`. The public API did not return a verified package. The exact R2-side cause is not exposed by the sanitized route and is not inferred here.
- No Azure, Cloudflare production, R2 write, deployment, cohort operation, model training, or source-evidence rewrite was performed.

## Production release gate (not executed)

The local frozen package is verified, but publication and public Worker verification remain blocked until the package is readable from the production R2 namespace and the read path returns the expected manifest/artifacts with their frozen checksums. The local shell has no dedicated analytics publisher credential names and no Cloudflare deploy token names. Do not use the dashboard's read-only credential for writes.

An authorized owner must provision a dedicated least-privilege R2 publisher credential for the `weather-live-forecasts` bucket, provide the existing publisher's required settings through an approved secret store (never the repository), and confirm the Worker read credential can read `dashboard-analytics/b4c8e5e2f7ed6ca8b07b/`. Then publish using the existing publisher, verify the immutable objects and checksums, run the production preflight/smoke suite, and only then deploy the Worker. Keep rollback reference `f4ee3ac5-1fc8-4d6c-8a07-d6ec0872c4b6` available; no deployment or rollback was performed in this task.

Deployment must not run the cohort, alter Azure Compose, access its volumes, change Delta/Kafka/checkpoints, retrain the model, or rewrite archived evidence. Production R2 publication and Worker deployment remain unverified.
