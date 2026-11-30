# Monitoring integration

`/api/monitoring` is a public, read-only summary built from the existing `weather-live-delivery-status/v1` R2 sidecar and the validated live forecast snapshot. It has a fixed schema, fixed run identity, no query parameters, and no proxy target. It does not call the Monitoring Worker or Cloudflare D1. No login, JWT, session, Cloudflare Access, or monitoring token is required.

The status sidecar is read through the fixed private R2 key and must pass its size limit, SHA-256 checksum, strict schema, fixed `run_id`, and UTC timestamp validation. Forecast snapshot integrity is evaluated independently. The public projection exposes only component states, bounded timestamps and counters, Delta versions, integrity state, and reason codes from a finite allowlist. Unknown reason text is replaced by `UNRECOGNIZED_DIAGNOSTIC_CODE`; it can never make a healthy state appear healthy.

The UI reports data freshness, delivery status, pipeline health, completeness, and integrity separately. A stale source does not imply the pipeline is down; a running inference container does not prove that a new batch was processed. Missing/expired telemetry is `UNKNOWN`, and a read/integrity failure remains `UNAVAILABLE` or `INTEGRITY_ERROR`.

The current R2 sidecar does not contain alert event records. The UI states `NOT_PROVIDED_BY_SOURCE` and displays only sanitized diagnostic reasons; it does not claim there are zero active alerts. No monitoring data is inserted into D1 by this dashboard.

The dashboard uses the same Worker-side R2 read-only credential as Live Weather. Keep it separate from `DASHBOARD_ANALYTICS_PUBLISH_*` credentials. This route exposes no object key, bucket listing, or user-controlled R2 path. R2 sidecar and public route tests are local verification; production monitoring remains bounded by the evidence currently present in that sidecar.
