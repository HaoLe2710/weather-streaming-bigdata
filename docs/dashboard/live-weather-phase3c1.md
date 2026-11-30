# Phase 3C.1 — Live Weather Data Layer

## Scope and status

This is an additive layer beside the Phase 3B historical package. The six historical sections continue to load from the frozen October cohort exporter; the live page reads a separate local snapshot through a server-only adapter. It does not query Kafka, Spark, Delta, Azure, or Cloudflare from the browser.

The dashboard run contract is pinned to `20261128T184335Z-dashboard-live-t2h` and topic `weather.hourly.observations.t2h.prospective.20261128T184335Z-dashboard-live-t2h.v1`. A Phase 3C.2 snapshot is now present locally under `results/dashboard-live-weather/`; its Delta v12 pointer → manifest SHA → snapshot SHA chain and 756-row count were verified read-only in this checkout. This confirms local artifact integrity, not Azure runtime provenance or continuous hourly operation. Automated delivery and R2 server reading are implemented locally in [`live-weather-phase3c3.md`](./live-weather-phase3c3.md), but Azure/R2 deployment remains unverified.

The forecast temperature is an Open-Meteo ECMWF IFS modeled provider forecast, not a station observation. `forecast_horizon_hours = 2` means target time is two hours after feature time. The page separately computes the time remaining to `target_time_utc` using the browser clock; it does not relabel that countdown as the forecast horizon.

## Read-only export contract

Run `spark/jobs/live_weather_snapshot_export.py` only after a separate approval for Azure-side verification. The exporter:

1. Reads `DeltaTable.forPath(...).history(1)` to obtain the Delta transaction-log version and commit timestamp.
2. Reads the forecast table with `versionAsOf=<that version>`. It never discovers or parses Parquet files outside Delta.
3. Pairs each row with the immutable forecast persistence receipt. Missing, duplicate, mismatched, malformed, or hash-invalid receipts stop publication.
4. Checks the approved run, deterministic forecast identity, unique forecast and `(location_id, target_time)` slot keys, exact T+2h horizon, lead-time arithmetic, UTC timestamps, frozen model/feature hashes, `LIVE_PROSPECTIVE`, `Open-Meteo`, `ecmwf_ifs`, and the live source endpoint.
5. Writes sanitized JSON, a SHA-256 manifest, and finally an atomically replaced `current.json` pointer. A publisher lock prevents an older Delta version or older export timestamp from replacing a newer pointer. Existing snapshots are retained.

The output layout is:

```text
results/dashboard-live-weather/<run_id>/
  current.json
  snapshots/<snapshot_id>/snapshot.json
  snapshots/<snapshot_id>/manifest.json
```

The pointer is published last. The server adapter validates the strict Zod schemas, run identity, pointer/manifest/snapshot agreement, byte count and both SHA-256 links before it returns records. A missing pointer reports `UNAVAILABLE`; a verified zero-row Delta version reports `EMPTY`; valid but over-age data reports `STALE`; only data within the 90-minute snapshot/source age limit reports `FRESH`. Integrity failure is `UNAVAILABLE`. `FRESH` is a snapshot freshness state, not an Azure container or pipeline health check.

## Approved Azure-side read-only verification command

This command is documented for a later approved verification only. It assumes the live inference container is already running and that the selected Compose configuration resolves the existing `streaming-inference-t2h-live` service. The base Compose definition confirms that `./spark` is mounted at `/opt/project/spark:ro`, `./results` is mounted at `/opt/project/results`, and the service has project/ML/Delta Python paths. No overlay-specific mount is required. The command submits a one-core Spark **read-only export application**; it does not alter forecast Delta, state Delta, Kafka offsets, checkpoints, the producer cache, or the inference service. It was not executed in Phase 3C.1.

From the Azure repository root, with the approved Compose file list and current Azure environment already selected:

```bash
docker compose exec -T streaming-inference-t2h-live \
  /opt/spark/bin/spark-submit \
  --master spark://spark-master:7077 \
  --deploy-mode client \
  --packages io.delta:delta-spark_2.13:4.0.0 \
  --conf spark.jars.ivy=/tmp/weather-spark-ivy \
  --conf spark.sql.session.timeZone=UTC \
  --conf spark.driver.host=streaming-inference-t2h-live \
  --conf spark.driver.bindAddress=0.0.0.0 \
  --conf spark.cores.max=1 \
  /opt/project/spark/jobs/live_weather_snapshot_export.py \
  --run-id 20261128T184335Z-dashboard-live-t2h \
  --forecast-delta /opt/project/data/streaming/t2h_v1_1/20261128T184335Z-dashboard-live-t2h/forecasts \
  --receipts /opt/project/results/streaming-inference-t2h/20261128T184335Z-dashboard-live-t2h/spark_live/forecast_persistence_receipts.jsonl \
  --output-root /opt/project/results/dashboard-live-weather
```

Before running it, an operator must verify that the already-running service is bound to the supplied run ID/topic and that the path/receipt files match the supplied run. An absent source, unsupported schema, missing receipts, stale/incomplete Delta history, or changed model/source contract must fail closed; do not create a substitute live snapshot.

To test a real exported snapshot locally, copy the complete run directory without editing it to `data/runtime/live-weather/20261128T184335Z-dashboard-live-t2h/`, or set `DASHBOARD_LIVE_WEATHER_DIR` in the dashboard server environment to that run directory. For example, in `dashboard/.env.local`:

```dotenv
DASHBOARD_LIVE_WEATHER_DIR=../data/runtime/live-weather/20261128T184335Z-dashboard-live-t2h
```

The tests use temporary fixtures outside this default directory. This phase does not generate a local fixture that could be mistaken for Azure results.

## Cloudflare R2 integration design

- Phase 3C.3 uploads immutable `snapshot.json` and `manifest.json` under `weather/live/<run_id>/snapshots/<snapshot_id>/` using create-only conditional writes, then reads them back and checks byte count and SHA-256 before publishing `current.json` last.
- Pointer replacement uses conditional `If-Match`/`If-None-Match` writes; the R2 object API is not treated as a filesystem or multi-object transaction.
- The dashboard server fetches and verifies pointer, manifest, and snapshot without browser credentials. It recomputes freshness at request time and reports stale/unavailable states explicitly.
- Use a private bucket dedicated to these snapshots, a bucket-scoped publisher token with Object Read & Write (read is needed for SHA read-back), and a separate bucket-scoped dashboard token with Object Read Only. R2 token scopes are bucket-level, not key-prefix-level.
- Keep Cloudflare Monitoring D1 separate. This exporter does not write monitoring snapshots, forecasts, or status into D1.
- Add lifecycle retention for immutable snapshot versions and audit publisher identity/metadata. Do not enable a public bucket. If object authenticity against a malicious publisher is required, add a separately governed signing key and signature contract before deployment; the current SHA-256 chain detects corruption between these files but is not a publisher signature.

## Validation

Local unit tests validate the Delta `versionAsOf` selection, run isolation, UTC normalization, frozen contract, receipt pairing and hashes, duplicate forecast/slot rejection, freshness boundary, empty-state representation, atomic pointer replacement, failure preservation, and concurrent publisher non-regression. Dashboard tests validate strict Zod parsing, duplicate rejection, run/model/UTC constraints, pointer/manifest/snapshot checksums, freshness and empty/unavailable semantics. Playwright verifies that absent local live data is shown as `UNAVAILABLE` while retaining the existing historical routes.

Passing local tests does not establish Azure source availability, continuous hourly operation, R2 publication, or deployment readiness. Phase 3C.3 templates are not installed/enabled, and cloud-side checks remain pending explicit operator action.
