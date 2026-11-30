# Phase 3C.4 — Freshness and Observability

## Scope and audit findings

This phase adds an additive diagnostics path for the live dashboard. It does not change the frozen model/feature contract, the forecast writer, Delta tables, the existing snapshot v1 format, or `/api/live-weather`.

| Timestamp / signal | Verified source | Meaning and limitation |
| --- | --- | --- |
| Source observation time | `latest_source_timestamp_utc` in the verified forecast snapshot, populated from the forecast's source timestamp | The event hour represented by the newest source data; it is not the provider request completion time. |
| Provider retrieval time | `latest_source_retrieved_at_utc` in the verified snapshot | Retrieval timestamp retained in forecast provenance. The exporter chooses the value from the forecast row with the latest source timestamp. |
| Delta commit time | `delta_commit_at_utc` in the snapshot exporter | Timestamp for the pinned Delta table version, obtained from Delta history. The exporter reads `versionAsOf` at that version. |
| Snapshot export time | `snapshot_exported_at_utc` in snapshot v1 | Set when the read-only exporter builds the snapshot after reading the pinned Delta version. |
| R2 publication time | No v1 field and no timestamp in the existing R2 `current.json` pointer | Phase 3C.4 records a successful pointer publication time only when this delivery attempt returns `PUBLISHED_VERIFIED`. `ALREADY_CURRENT` records a separate pointer-confirmation time; it does not invent the historical publication time. |
| Dashboard read time | `received_at_utc` in the existing `/api/live-weather` envelope | Server-side request timestamp captured by the loader. It is not a browser render timestamp. |
| Producer poll time | Timestamp prefix added by Docker to the producer's JSON log line | Used only if the structured cycle is recent and valid. A same-safe-hour cache skip can be a valid producer cycle with zero events. |
| Inference batch time | Timestamp prefix added by Docker to the inference metrics JSON log line | The metrics themselves do not contain a timestamp. Container `running` alone is never sufficient evidence of inference health. |
| Status reporting time | `reported_at_utc` in the new R2 sidecar | Time the delivery process wrote the bounded status document. An expired or missing report makes health `UNKNOWN`. |

Current behavior checked in source:

- Snapshot v1 and the Next.js loader use a 5,400-second freshness limit for snapshot age, source observation age, and source retrieval age. The legacy API state remains `FRESH`, `STALE`, `EMPTY`, or `UNAVAILABLE`.
- The new diagnostics policy also defaults to 5,400 seconds through `DASHBOARD_LIVE_WEATHER_FRESHNESS_THRESHOLD_SECONDS`. An invalid value yields `UNKNOWN`; it does not fall back to a different threshold. Changing this diagnostics setting requires a recorded policy decision. Snapshot v1 and the existing API remain fixed at 5,400 seconds for backward compatibility.
- The producer polls every 300 seconds and selects the latest common, completed UTC hour at or before `floor(current UTC hour) - 1 hour`. The producer cache can intentionally skip a previously published safe hour. This means producer daemon health can be `HEALTHY` while provider/API health is `UNKNOWN` because the API was not polled during that cycle; overall Pipeline Health remains `UNKNOWN` until provider evidence is available again.
- The base Compose file mounts producer code and results for the live producer, and Spark logs the inference batch metrics as JSON. The Azure Compose overlays are not present in this Windows checkout, so Azure Compose validation is pending.
- The delivery service is scheduled on an approximately five-minute cadence according to operator-provided Phase 3C.3 evidence. The dashboard's R2 reader cannot independently inspect Azure Delta or the timer; it relies on the sidecar to report the last observed and published Delta versions.

## State and metric definitions

The new `/api/live-weather/diagnostics` response separates data freshness, delivery state, component health, completeness, and integrity.

| Metric / state | Definition | Missing, invalid, or future evidence |
| --- | --- | --- |
| `source_age_seconds` | Dashboard read time minus `latest_source_timestamp_utc` | Missing source timestamp is `UNKNOWN`. More than 60 seconds in the future is `UNKNOWN` (snapshot v1 validation already rejects larger future skew for its checked timestamps). |
| `source_retrieval_age_seconds` | Dashboard read time minus `latest_source_retrieved_at_utc` | Same missing/future rules as source age. |
| `delta_commit_age_seconds` | Dashboard read time minus `delta_commit_at_utc` | Missing or >60-second future skew is unknown for this metric. |
| `snapshot_age_seconds` | Dashboard read time minus `snapshot_exported_at_utc` | Missing or >60-second future skew is unknown. |
| `delivery_age_seconds` | Dashboard read time minus the last `PUBLISHED_VERIFIED` attempt recorded by the sidecar | `null` until this version of the publisher has observed a new successful publication. `last_pointer_confirmed_at_utc` is reported separately and does not claim when the object was first published. |
| `pipeline.reporting_age_seconds` | Dashboard read time minus the sidecar's `reported_at_utc` | Missing, malformed, future-skewed, or expired sidecar yields `UNKNOWN`. |
| `FRESH` / `SOURCE_STALE` / `SNAPSHOT_STALE` | Compares source observation, retrieval, and snapshot age independently against the configured diagnostics threshold (default 5,400 seconds) | Missing source times do not become fresh by coalescing to zero. |
| `DELIVERY_LAGGING` | Fresh status evidence has `observed_delta_version > published_delta_version` | Missing/expired version evidence is `UNKNOWN`. If observation is behind the published version, report `DEGRADED` with a reason. |
| `HEALTHY` / `DEGRADED` / `UNKNOWN` | Requires fresh producer cycle and provider evidence, fresh inference batch evidence, and a successful/current publisher attempt | Explicit failures are degraded. Missing/expired component or provider telemetry is unknown. A container `running` state does not replace a fresh inference batch. |
| Completeness `PASS` | A producer cycle delivered 63 unique location-hour keys and a matching inference batch within 15 minutes has 63 source, canonical, ready, predicted, and new forecast rows | If the events cannot be correlated, the result is `UNKNOWN`. Partial counts are `DEGRADED`. This check does not rewrite forecasts. |
| Integrity `PASS` / `INTEGRITY_ERROR` | Forecast snapshot integrity is validated by the existing pointer/manifest/snapshot checks; the status document has its own SHA-256 | A healthy heartbeat cannot mask forecast snapshot integrity failure. A malformed/checksum-invalid status sidecar is an integrity error for that sidecar. |

Default telemetry TTLs are embedded in each status document so the dashboard uses the same policy as the publisher:

- Publisher reporting: 1,200 seconds (four 5-minute delivery intervals). Expiry avoids reporting healthy forever if the systemd timer stops.
- Producer poll: 900 seconds (three 5-minute polls). This allows brief scheduling jitter without alerting on every missed interval.
- Inference batch: 7,200 seconds (two hourly safe-hour cycles). This tolerates one delayed/missed hourly batch while refusing to infer health from a running container indefinitely.
- Future timestamp allowance: 60 seconds. Larger skew is unknown, not fresh.

These are telemetry TTLs, not changes to the 5,400-second source freshness threshold.

## Sidecar contract and publication

- Key: `weather/live/20261128T184335Z-dashboard-live-t2h/status/current.json`.
- Contract: `weather-live-delivery-status/v1`; separate from forecast `current.json` and immutable snapshot objects.
- Content: run/execution identity, status and bounded reason codes, source/Delta/export timestamps, observed/published Delta versions, pointer confirmation/publication timestamps, resource guard, 63-location completeness counts, producer and inference health summaries, and the configured TTL values.
- Integrity: canonical-JSON SHA-256 stored as `status_sha256`; maximum object size is 16 KiB. Python and TypeScript validate the exact schema and checksum.
- Publication: single-object S3 `PutObject` with `If-None-Match` or the previously read ETag in `If-Match`; at most four CAS attempts, with bounded request retries. A failed conditional write rereads and retries. The R2 read-back must match the document hash.
- `NO_CHANGE`: updates only the status key. It does not create a forecast snapshot and does not write the forecast `current.json` pointer. The last known successful publication timestamp is retained; if Phase 3C.3 did not leave a trustworthy publication timestamp, it remains `null` until a future `PUBLISHED_VERIFIED` event.
- Dashboard reads only this fixed key using server-side R2 credentials. No R2 credentials, Docker logs, internal host paths, or raw failure strings are returned to the browser. The log collector retains only allowlisted JSON fields and strips the R2 credential variables from the Docker log command environment.
- Status upload failure does not convert an otherwise successful forecast upload into a false forecast failure. The endpoint will show the last sidecar age and become `UNKNOWN` at TTL expiry.

## Dashboard behavior

- `/api/live-weather` remains unchanged and continues validating the v1 snapshot contract.
- `/api/live-weather/diagnostics` reads the same configured local/R2 source plus the separate sidecar. Status-object 404, 403, timeout, and absence are `UNKNOWN`; malformed/checksum-invalid documents are integrity errors.
- Live Weather displays Data Freshness separately from Pipeline Health and Delivery. It shows observed/published Delta versions, record count, completeness, last successful publication if known, last pointer confirmation, and sidecar reporting age.
- Each displayed source/Delta/export/report timestamp has UTC and browser-local time. The browser never connects to Azure or R2 directly.
- `STALE` remains a data freshness result. It does not imply a failed producer, inference job, or publisher. Producer cache skip explicitly labels provider health unknown for that cycle.
- Historical Overview components and the frozen October cohort exporter are not modified.

## Local verification commands

Run from the repository root, then from `dashboard/`:

```powershell
.\.venv\Scripts\python.exe -m pytest -q
.\.venv\Scripts\python.exe -m compileall -q ops spark producer dashboard_export.py
git diff --check
```

```powershell
pnpm test
pnpm run typecheck
pnpm run lint
pnpm run build
pnpm run test:e2e
```

Playwright uses only the dashboard's supplied historical fixture. It does not read Azure or R2.

## Current local validation (Windows, 2026-11-29)

- Python full suite: **384 passed, 13 skipped, 29 subtests passed**.
- Python `compileall`: **PASS** for `ops`, `tests`, `spark`, and `analysis`.
- Dashboard Vitest: **9 files, 40 tests passed**.
- Dashboard TypeScript typecheck, Biome lint, production build, and `git diff --check`: **PASS**.
- Base Compose parse: `COMPOSE_DISABLE_ENV_FILE=1 docker compose -f docker-compose.yml --profile t2h-live config --quiet` **PASS**. This did not start containers. The Azure overlay files are absent from this checkout, so the required three-file Azure Compose validation is pending.
- Playwright E2E: **UNVERIFIED**. The configured dev server could not start because an existing Next.js dev process already holds the checkout's `.next` lock. That process was left untouched.
- Next.js build reported that `.env.local` was loaded automatically. No values were inspected or printed, and the build did not access Azure or R2. This remains a local validation caveat against the no-secret-access constraint.

## Azure / R2 deployment and rollback runbook (not executed)

This runbook requires separate deployment approval. Do not run it as part of Phase 3C.4 local validation.

### Preflight and backup

1. Record `git status --short --branch`, the Azure-local HEAD SHA, and `systemctl status weather-live-snapshot-delivery.timer weather-live-snapshot-delivery.service --no-pager`. Do not pull, reset, rebase, or overwrite the Azure-local repository.
2. Confirm the approved release artifact SHA-256 against the transfer manifest. Verify only the reviewed Phase 3C.4 files are staged for the release. Never copy or print environment files or credentials.
3. Verify that all three existing Azure Compose files are present and valid, without starting services:

   ```bash
   cd /opt/weather-streaming/weather-streaming-bigdata
   COMPOSE_FILE=docker-compose.yml:compose.azure.yaml:compose.azure.resources.yaml \
     docker compose --profile t2h-live config --quiet
   ```

4. Check the installed unit/timer and Python environment read-only. No systemd unit change is part of this code release.
5. Back up the exact previous Python/dashboard source files and the release manifest to a dated, access-controlled directory. Record their SHA-256 values. Do not copy secret-bearing environment files. Do not back up/restore Delta data, Kafka offsets, checkpoints, or R2 current pointers as part of code rollback.
6. Confirm the publisher role can `GetObject` and conditionally `PutObject` only on the new status key in addition to its existing snapshot scope. Confirm the dashboard role can `GetObject` only on the fixed status key plus its existing pointer/manifest/snapshot keys. No bucket listing or broader credentials are required. If either scope is missing, stop and request a separate access-policy approval.

### Canary using the existing timer (after approval)

1. Install only the approved source release. Do not change Compose overlays, systemd units, timer cadence, current R2 keys, or model/runtime contracts.
2. Let the already-enabled five-minute timer perform the next normal attempt. Do not start a new Spark job or manually restart any container.
3. Read the sidecar through the private read-only dashboard/API and confirm its schema/hash, run ID, report timestamp, component evidence, and TTL values. Do not expose credentials or raw Docker logs.
4. For `NO_CHANGE`, confirm the forecast pointer bytes/ETag and immutable snapshot objects did not change while the sidecar report timestamp advanced. Confirm `published_delta_version` equals the observed Delta version and `last_successful_delivery_at_utc` is preserved or null if no trustworthy historical time exists.
5. Confirm the dashboard shows independent source freshness, delivery, pipeline, integrity, and completeness states. A stale source must not be represented as pipeline down; absent batch telemetry must not be healthy.
6. Observe at least two timer intervals before declaring the canary stable. Confirm the next sidecar report is fresh, status CAS remains valid, and dashboard v1 forecast loading still works.

### Rollback

1. Restore the exact previously backed-up application source files from the verified release backup. Do not reset the Azure repository or alter its branch history.
2. Because this change does not alter systemd units, do not reload or restart systemd as part of code rollback. Allow the existing timer to execute the restored code on its next scheduled invocation.
3. Keep the additive status sidecar and all forecast snapshots/pointers as evidence. Do not delete status, snapshot, Delta, Kafka, checkpoint, or October cohort evidence.
4. Verify `/api/live-weather` still serves v1 correctly, then report diagnostics as `UNKNOWN` if the restored code no longer understands the sidecar. Re-enable the Phase 3C.4 dashboard only after a separately approved compatibility fix.

## Acceptance matrix

| Gate | Verified locally | Requires Azure/R2 canary |
| --- | --- | --- |
| Producer safe-hour cache skip is not a provider failure | Yes, Python regression test | Validate live cadence and exact producer log shape |
| No inference batch with a running container is `UNKNOWN` | Yes, schema/synthesis and parser tests | Confirm Docker timestamps and live batch emission |
| 63-slot completeness needs correlated producer/inference evidence | Yes, unit tests | Confirm production batches correlate within 15 minutes |
| Delta version ahead of R2 is `DELIVERY_LAGGING` | Yes, dashboard diagnostics tests | Confirm Azure exporter reports current Delta head |
| Sidecar checksum, size, CAS, retries, and separate key | Yes, Python fake-S3 tests | Confirm scoped R2 writer/reader IAM and Cloudflare conditional-write behavior |
| Missing/404/403/timeout telemetry is `UNKNOWN` | Yes, TypeScript tests | Confirm private bucket policies and runtime timeout behavior |
| Snapshot integrity error cannot be hidden by healthy heartbeat | Yes, dashboard test | Confirm with current R2 snapshot under read-only canary |
| Snapshot v1 and `/api/live-weather` compatibility | Existing route/schema tests | Verify deployed dashboard/API against existing R2 current pointer |
| Historical Overview and scientific exports unchanged | No historical source/exporter edits; Vitest and production build pass; Playwright E2E remains unverified | Recheck deployed historical view after separate approval |
| Phase 3C.3 timer and v16 publication remain unaffected | Not verified on Azure in this phase | Observe timer and R2 pointer after approved canary |

## Pending live verification and risks

- Azure overlays, the actual Azure timer, the Azure-local code SHA, and the current R2 v16 pointer were not accessed or changed in this phase. Their state is `PENDING LIVE VERIFICATION`.
- The existing Docker log JSON shapes and daemon timestamp prefixes are source-verified locally but not compared to current Azure logs. A missing or changed format safely yields `UNKNOWN`.
- R2 publisher and dashboard IAM scopes for the new sidecar key need confirmation before deployment. This implementation intentionally fails closed on authorization errors.
- No official cohort, Docker service, Azure deployment, R2 key, systemd unit, or Cloudflare database was changed.
