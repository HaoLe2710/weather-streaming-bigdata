# Live Weather Snapshot V2

## Status and scope

V2 passed production acceptance on 2026-12-02. Worker version `1a619371-4004-4ef0-a9f7-1fb96e08be50` (deployment `1f166c3e-2027-4e52-bdef-f34e38cb796b`) received 100% of production traffic. Read-back from the production R2 bucket `weather-live-forecasts` returned `READBACK_INTEGRITY_PASS` for Delta v99, snapshot `delta-v99-defb133c9cd267a30709`: 6,237 forecasts, a complete 63/63-location latest cycle, 315 timeline pages, and 340 immutable objects totaling 8,581,533 bytes. This is a dated acceptance record; freshness must be read from the live API and must not be inferred from this document.

The V2 format and pointer are additive and use a separate `v2/` namespace; the V1 pointer and objects were not changed by V2 publication. The frozen model and forecast contract remain unchanged, as does the 5,400-second freshness threshold. Historical Delta remains authoritative.

## Artifact contract

All objects are scoped to the fixed live run and use content-addressed immutable keys:

```text
weather/live/<run_id>/v2/objects/sha256/<sha256>.json
weather/live/<run_id>/v2/current.json
```

`current.json` is the only mutable object. Its schema is `weather-live-forecast-pointer/v2`; it identifies the run, snapshot, Delta version, manifest key and digest, parent snapshot, and publication timestamp. The V2 publisher uploads and reads back every referenced immutable object, validates byte length and SHA-256, then advances the pointer with conditional `If-Match`/`If-None-Match`. It rejects rollback and conflicting concurrent updates. Local current/index state advances only after the remote pointer can be read back. V1 keys are not used by this publisher.

The manifest (`weather-live-forecast-manifest/v2`) separates `total_historical_forecast_count` from the summary's `record_count` and each timeline page's `record_count`. It records the pinned Delta version and commit timestamp, export timestamp, parent snapshot, model/provider contract, latest-cycle completeness, per-location history counts/date ranges, and references to the summary and timeline index.

The latest summary (`weather-live-forecast-summary/v2`) contains at most 63 forecasts, all from the single latest `feature_time_utc`. A cycle is `COMPLETE` only when all 63 canonical location IDs are present; fewer rows are `INCOMPLETE`, with no substitution from an older cycle. The summary is capped at 512,000 bytes.

Timeline pages are keyed by location and UTC target date, ordered by `target_time_utc` and `forecast_id`, and capped at 64 records and 256,000 bytes. A fanout-16 immutable index tree maps location/date to page references. The reader verifies a snapshot-bound opaque cursor, reads only the path through the index tree and one page, and returns older pages on demand. Empty history is represented explicitly.

The source is identified as modeled Open-Meteo ECMWF IFS provider data, not station observations. Model SHA, feature-list SHA, T+2h horizon, forecast identity, UTC timestamps, persistence receipt and source provenance are carried through the verified artifacts.

## Reader and API behavior

The V2 reader in `dashboard/src/lib/live-weather-v2.server.ts` does not call `loadLiveWeatherSnapshot()`. The summary operation reads pointer, manifest and summary (three bounded objects). A timeline operation reads those control objects, only the necessary index nodes, and one bounded page. Each object is checked against its size cap, referenced SHA-256 and run/snapshot identity before it is parsed and returned. There is no unbounded server-side artifact cache.

Active V2 public routes:

| Route | Reads | Response behavior |
| --- | --- | --- |
| `/api/live-weather/bounded` | Pointer, manifest, summary | Latest cycle plus historical total and integrity/freshness metadata; rejects query parameters. |
| `/api/live-weather/bounded/timeline?location_id=…&cursor=…` | Pointer, manifest, relevant index nodes, one page | One location's bounded page; cursor binds run, snapshot and location. |
| `/api/live-weather/diagnostics` | V2 summary plus existing R2 status sidecar | Source/data state is independent of delivery telemetry. Missing, stale or invalid status telemetry stays UNKNOWN or integrity error. |
| `/api/monitoring` | Same V2 summary and status sidecar | Public allowlisted monitoring projection; unknown evidence is not promoted to healthy. |

The homepage in `dashboard/src/components/weatherstream-app.tsx` requests the V2 summary first, then requests selected-location pages progressively. Selection/snapshot guards prevent an older async result from replacing the current location. Historical records are loaded only when the user asks for older pages.

The homepage currently requests the bounded summary and diagnostics as separate API calls. The diagnostics loader independently verifies the V2 summary before combining it with the status sidecar, so the initial page can perform two bounded pointer/manifest/summary reads. This duplicates verification work but does not load historical pages. No cross-request object cache was introduced; consider reducing the duplicate call or adding a bounded, pointer-version-aware cache only if isolated Worker profiling shows it is material.

The existing threshold remains 5,400 seconds. V2 computes source and retrieval ages from source timestamps and snapshot age from export time. Missing or invalid timestamps, or future timestamps beyond the existing 60-second skew allowance, yield UNKNOWN. Delta commit age is diagnostic metadata and does not replace source freshness. Integrity errors remain unavailable and cannot be hidden by a healthy status sidecar.

## V1 compatibility and remaining full reads

The old `/api/live-weather` full-snapshot endpoint is retired and returns HTTP 410 with `/api/live-weather/bounded` as its replacement. It no longer reads or serializes the full V1 snapshot. The homepage uses the bounded V2 summary and timeline routes.

The legacy `loadLiveWeatherObservability()` helper can read V1 when invoked without a supplied snapshot; current diagnostics and monitoring routes use `loadLiveWeatherV2Observability()`. V1 reader tests and its bounded cache prototype remain in the repository.

These inactive compatibility helpers do not affect the active V2 routes. The public live forecast API responses are bounded to the summary or one timeline page.

## Exporter and publisher

The V2 exporter is `spark/jobs/live_weather_snapshot_v2_export.py`; it reads a pinned Delta version through Delta APIs and validates persistence receipts and the frozen forecast contract. It does not create a full V1 JSON snapshot and trim it. Initial export writes immutable timeline pages. Later exports retain unchanged page references and replace pages only in the active UTC target-date window. Delta transaction history must be insert-only, row-count deltas must reconcile, and changes outside the active window fail closed and require a reviewed reindex.

Important cost boundary: the Cloudflare request path is bounded by summary/page/index object sizes and an index traversal. The exporter still checks the full pinned Delta table for duplicate/key integrity and reconciles historical counts; Spark source scanning, the local descriptor state, and index construction can grow with history. V2 bounds browser responses and Worker reads; these changes do not prove constant-time export work or constant-size exporter metadata. Test and resource-profile the exporter separately before increasing the data horizon substantially.

The exporter and publisher were run against the verified Azure source under the isolated V2 output root. The scheduled full export/publication completed with `PUBLISHED_VERIFIED` for Delta v99; a subsequent scheduled run returned `NO_CHANGE` and left the V2 pointer unchanged. The V2 pointer references the verified bundle in `weather/live/20261128T184335Z-dashboard-live-t2h/v2/`; the V1 pointer remains a separate key. At the final API observation, source timestamp `2026-12-02T19:00:00Z` was about 82 minutes old and within the unchanged 5,400-second threshold. This timestamp is historical evidence and does not establish freshness now.

The V2 systemd timer is enabled on Azure with a staggered ten-minute schedule at minutes `:06, :16, :26, :36, :46, :56` (UTC). The existing V1 delivery timer remains enabled and was not reconfigured. Three V1 attempts reported the shared delivery lock busy while a V2 export/publication was active; those failures were preserved in Azure journal evidence, and later V1 runs completed successfully after the V2 schedule was staggered. The inference container was not restarted. No natural Delta v100 advance occurred during the acceptance observation window, so the next-version advance remains pending normal pipeline activity.

## Local scalability evidence

`dashboard/src/lib/live-weather-v2.server.test.ts` contains deterministic engineering-only fixtures with 63 locations and 64 or 256 cycles (4,032 and 16,128 records). It compares the full V1 envelope with V2 summary and one timeline page. These are not forecast results and do not represent the real Azure Delta table.

One local Node profile run measured:

| Engineering fixture | V1 response | V1 stringify | V1 SHA-256 | V1 parse + schema validation | V1 envelope serialization | V2 summary objects / input bytes | V2 reader wall time | V2 response / serialization | Timeline objects / response |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 4,032 rows | 5,178,788 B | 12.110 ms | 2.742 ms | 101.330 ms | 11.459 ms | 3 / 90,022 B | 15.576 ms | 83,700 B / 0.340 ms | 5 / 25,246 B |
| 16,128 rows | 20,710,053 B | 48.913 ms | 10.255 ms | 264.512 ms | 53.030 ms | 3 / 90,086 B | 2.688 ms | 83,702 B / 0.177 ms | 6 / 25,247 B |

In this single local run the V2 summary response was about 98.4% smaller for 4,032 rows and 99.6% smaller for 16,128 rows. The 16,128-row simulated V1 response is 20,710,053 bytes; the legacy reader separately enforces a 16,000,000-byte cap on the snapshot object itself, and this profile table does not print the snapshot object's exact byte length, so the cap crossing is not claimed from this number alone. V2 summary bytes and page response bytes stayed effectively constant as fixture history grew; index traversal required one additional object at the larger size. The local table reports byte sizes for serialized output, not network transfer measurements.

These measurements are one latest Node test-process sample on in-memory fixture objects. The V2 reader times are wall-clock intervals around local async reads plus verification and are visibly JIT/noise-sensitive; they are not CPU times or R2 timings. V1 parse/schema-validation work is combined in one measure, V2 reads use an in-memory map in place of R2, and the run does not measure Cloudflare CPU, R2 latency, Worker isolate memory, browser heap, cold starts, or concurrency. The test also prints process-wide Node heap after fixture construction; that value is not per-request or Worker allocation evidence and is intentionally omitted from the comparison table. Current Cloudflare documentation lists 10 ms CPU on Free and a 30-second default (configurable up to 5 minutes) on Paid, and 128 MB memory per isolate. This repository does not set a `cpu_ms` limit and the account plan/effective deployed limit was not queried, so the effective limit for either production or Preview is unverified. Cloudflare reports 1102 when CPU or memory resources are exceeded; the metrics memory chart is sampled, not a precise per-request allocation measurement. See [Workers limits](https://developers.cloudflare.com/workers/platform/limits/), [CPU profiling](https://developers.cloudflare.com/workers/observability/dev-tools/cpu-usage/), [memory profiling](https://developers.cloudflare.com/workers/observability/dev-tools/memory-usage/) and [Workers metrics](https://developers.cloudflare.com/workers/observability/metrics-and-analytics/).

## Verification commands

From `dashboard/`:

```powershell
pnpm test
pnpm run typecheck
pnpm run lint
pnpm run test:e2e
pnpm run build:vinext
```

From the repository root:

```powershell
.\.venv\Scripts\python.exe -m pytest -q tests/test_live_weather_snapshot_v2_export.py
.\.venv\Scripts\python.exe -m compileall -q spark\jobs\live_weather_snapshot_v2_export.py ops\azure_t2h\live_weather_v2_publisher.py
git diff --check
```

The production acceptance used real R2 data and the active public Worker; no local fixture was used for that smoke test. The Worker reader uses server-side read-only R2 credentials. Publisher credentials were not used by the Worker. No production resource was changed by the source-sync task.

## Production acceptance and follow-up

The following production checks passed during the 2026-12-02 acceptance window:

- Public homepage and all three dashboard tabs loaded; Historical Analytics showed 10,584/10,584 evaluations and 63 locations.
- Live Weather read the real V2 snapshot with 63 locations and integrity verified; summary and timeline routes returned bounded responses.
- Analytics bootstrap, summary and partition were read from production R2; the package reports `SCIENTIFIC_CORE_VERIFIED_WITH_KNOWN_RUNTIME_EXCEPTIONS` with two documented runtime mismatches.
- Public monitoring reported delivery current while pipeline health and completeness remained `UNKNOWN` where telemetry did not provide sufficient evidence. Safe-hour cache skips did not get promoted to provider health.
- API smoke checks returned success for the allowlisted routes, rejected a non-allowlisted artifact route, and found no credentials, private IPv4 addresses or raw logs in responses. Browser interactions completed without observed console errors or warnings.

This acceptance record does not prove an additional Delta version advance after v99. Continue observing the existing V2 timer and real API freshness; do not alter the threshold or interpret a successful `NO_CHANGE` publication as a new forecast cycle. Cloudflare memory telemetry is sampled and is not a precise per-request allocation measurement. The local engineering-fixture profile above is not a substitute for production CPU/memory measurements or a long-term soak.
