# 01 — Remediation implementation

## Findings addressed

### F-02 / P1 — Wrangler staging reproducibility

The staging environment in monitoring/cloudflare/wrangler.jsonc now contains the operator-provided D1 identity as a version-controlled, reproducible binding:

- Binding: DB
- Database name: weather-monitoring-staging
- Database ID: 2e3dfdb2-83b0-4408-b012-578f00250b1a
- Staging retention batch: 2000
- Staging Telegram: disabled

The diff is limited to two staging values: D1 database ID and MONITOR_RETENTION_BATCH_SIZE. The root/default and local environments retain their 250 batch values; all environment allowlists and Cron expressions remain as before. This is a config choice, not proof that the authenticated Cloudflare account currently owns or deploys that resource. The staging dry-run resolved env.DB to the named D1 database.

### F-03 / P1 — Snapshot cleanup capacity and observability

Previous code capped daily snapshot deletion at 250 rows, below the 288 snapshots/day from one five-minute stream. Five streams can produce 1,440/day, so expired backlog grew even when every daily Cron ran.

The staging batch is now 2,000, bounded in code to 1..2,000. A single daily retention call uses one bounded D1 batch; it does not loop until empty. The cleanup summary includes a bounded post-cleanup backlog sample, whether that sample was capped, the oldest eligible expired snapshot receipt time, and its age. Later daily runs continue catch-up if a prior Cron was missed.

Eligible snapshot deletion preserves:
- the snapshot referenced by monitoring_streams.latest_snapshot_id;
- accepted snapshots with unapplied, pending, processing, or failed stream recovery;
- quarantined snapshots whose alert recovery is pending, processing, or failed.

### F-04 / P2 — Alert event and notification lifecycle

Event cleanup now keeps every old event for an OPEN alert and keeps events referenced by PENDING or SENDING notification rows. Terminal outbox rows are pruned only for old RESOLVED alerts. An old RESOLVED alert is deleted only after no outbox or event rows reference it, preserving the foreign-key lifecycle.

The notification due query now LEFT JOINs its transition event. A legacy outbox row whose event is already absent remains selectable and retryable; the Worker logs NOTIFICATION_EVENT_MISSING and constructs a basic message from alert fields instead of silently dropping the row. Existing unique/dedupe constraints and guarded SENDING claim remain intact.

### F-05 / P2 — Scheduled workflow isolation

Heartbeat target overflow and target-scan query failures are represented by heartbeatScanFailed and structured logs. The configured target limit remains five; overflow is not reported as healthy and does not silently classify only a subset. Snapshot recovery, quarantine recovery, notification processing, and daily retention still run independently.

runScheduledTask records the heartbeat failure in its summary, attempts the independent workflows, and throws SCHEDULED_TASK_FAILED after logging the final summary. Recovery/backlog errors remain visible and can still fail the scheduled invocation.

## Boundaries verified locally

- No migration files changed or added.
- No Monitoring Snapshot V1 schema or ingestion status contract changed.
- No heartbeat SQL guard or resolver changed.
- No target scan limit increase.
- No model, protocol, cohort, Azure path, or scientific evidence changed.
- Telegram remains disabled in staging.
- Staging Cron triggers remain */5 * * * * and 17 3 * * *.

Regression coverage is in monitoring/cloudflare/tests/backend.integration.test.ts and uses Miniflare D1 for the Worker data paths. See 03-regression-and-ci-results.md.

## Design decisions and limits

Retention is one bounded daily pass, not a long-running loop. At five streams, the 2,000/day snapshot limit exceeds the 1,440/day supported arrival by 560 rows/day. A missed daily pass is recoverable over subsequent cycles while normal ingestion continues. Ten streams are not supported: they exceed the configured heartbeat target cap and produce 2,880 snapshots/day, above the 2,000/day deletion limit.

F-06 through F-09 are dispositioned in 06-findings-resolution-matrix.md. Resource measurements and operator delivery are deployment gates, not claims inferred from local tests.