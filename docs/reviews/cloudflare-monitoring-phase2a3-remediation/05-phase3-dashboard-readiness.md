# 05 — Phase 3 dashboard readiness

## Existing Monitoring API

The authenticated routes in monitoring/cloudflare/src/routes/monitoring.ts are:

- GET /api/v1/monitoring/streams — keyset cursor pagination; default page size 50, maximum 200. Returns stream/cohort identity, latest pipeline/collector state, timestamps, heartbeat state and monitoring-enabled flag.
- GET /api/v1/monitoring/streams/{streamId}/latest — latest accepted Monitoring Snapshot V1, or an explicit EMPTY result.
- GET /api/v1/monitoring/streams/{streamId}/history — accepted snapshots filtered by UTC from/to and keyset cursor; page limit maximum 200; time range capped at 14 days.
- GET /api/v1/monitoring/streams/{streamId}/summary — current pipeline/collector/cohort progress, receipt/persistence audit, evaluation counters, inference metadata, watchdog/host metrics, active alerts and heartbeat state.
- GET /api/v1/monitoring/streams/{streamId}/alerts — per-stream alert history/status filter with keyset cursor and maximum page size 200.

The monitoring API uses bearer-token authentication. GET /healthz is public liveness only; it returns Worker status and API version and does not check D1.

## Gaps and Phase 3 requirements

There is no fleet-wide aggregate endpoint for target counts, HEALTHY/OFFLINE/UNKNOWN totals, active alerts by severity, recovery backlog, retention backlog/age, or recent Worker/D1 resource metrics. The browser should not fetch every raw snapshot to build aggregate cards or charts. Add bounded, server-side aggregate endpoints after query/index design and D1 row-read measurement.

Current history is limited to 14 days by both API and snapshot retention. Long-range operational reports need an explicit retention policy and should not assume that chart history survives cleanup. The current retention backlog diagnostic is in scheduled logs, not exposed as an API contract.

Heartbeat state is derived from target activation/grace, last live heartbeat, timeout and evidence completeness. Keep HEALTHY, OFFLINE and UNKNOWN distinct: UNKNOWN is incomplete evidence, never an offline/healthy substitute.

The summary endpoint exposes selected cohort progress, forecast-persistence receipt counts/audit and valid-evaluation counters because they are fields in Monitoring Snapshot V1. It does not provide raw forecast/ground-truth rows or replace the scientific result store. Keep operational telemetry in Worker/D1 and forecast outcomes, ground truth and research analytics in a separately discovered data domain. Do not widen Snapshot V1 to carry result datasets.

The monitoring read token must remain server-side. A Phase 3 frontend should call a same-origin server-side BFF/API route that stores the token in server-only configuration, applies user authorization and returns a narrowed response. Do not place MONITOR_READ_API_TOKEN in a public browser environment variable, generated static bundle, URL, analytics event or client log.

## Phase 3A discovery inputs

Before designing dashboard APIs, collect:

1. The real number of enabled monitoring streams and expected cadence.
2. Cloudflare plan, D1 size, rows_read/written, query duration, CPU and retention backlog.
3. Operator roles, alert ownership, acknowledgment/escalation and notification destination.
4. Required operational time windows beyond the current 14-day history.
5. Forecast/ground-truth artifact locations, access controls, stable identifiers and retention policy.
6. A proposed separation between operational status pages and scientific evaluation dashboards.
7. Query/index designs and payload limits for fleet aggregates.
8. A reviewed authentication flow that keeps bearer credentials on the server.
