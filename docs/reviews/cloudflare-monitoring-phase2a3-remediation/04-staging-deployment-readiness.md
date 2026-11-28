# 04 — Staging deployment readiness

## Current status

Remote staging acceptance is PENDING. This report records local configuration and preconditions only; no Cloudflare account API, D1 query, secret inspection, deployment, migration, traffic, or Azure access was performed.

Operator-provided staging identity, not live-verified in this task:

- Account ID: bae567c126b6d043659b4c28bd772269
- Worker: weather-monitoring-backend-staging
- D1 database: weather-monitoring-staging
- D1 database ID: 2e3dfdb2-83b0-4408-b012-578f00250b1a
- Region: APAC
- Wrangler environment: staging
- Binding: DB

Local Wrangler dry-run resolved env.DB to weather-monitoring-staging with the specified ID.

## Exact deployment prerequisites

Before deployment, the operator should:

1. Review the complete local diff and create an independently reviewed commit/PR. The current task did not commit or push.
2. Confirm the authenticated Cloudflare account ID matches the intended account before any remote command that could mutate resources.
3. List the intended D1 database by exact name and ID, confirm APAC placement, and inspect its size, applied migration ledger, row metrics, and Time Travel/backup posture. Do not create another database.
4. Confirm plan and headroom. Five streams at maximum payload size exceed a Free database's 500 MB cap over the full 14-day retention window. A combined recovery/notification/retention Cron may also exceed Free's 50-query-per-invocation cap.
5. Confirm required secrets exist by name without printing values:
   - MONITOR_HMAC_SECRET_PRIMARY
   - MONITOR_READ_API_TOKEN
   - MONITOR_HMAC_SECRET_PREVIOUS only when rotating a previous key
   - TELEGRAM_BOT_TOKEN and TELEGRAM_CHAT_ID only if Telegram delivery is deliberately enabled
6. Keep TELEGRAM_ALERTS_ENABLED=false until an owner, recipient, delivery procedure and escalation policy are approved. D1 persistence alone is not operator notification.
7. Review ALLOWED_ENVIRONMENTS and ALLOWED_SOURCE_HOSTNAMES. The current staging allowlist is synthetic-only. Do not broaden it to a real Azure host without review.
8. Verify no telemetry will be written into the ended frozen cohort. No synthetic POST or smoke ingestion for the historical T2H cohort is authorized by this phase.

No migration was added; the source contains 0001_initial.sql and 0002_phase2a1_hardening.sql. The successful local migration tests are not a remote migration ledger check. Do not apply migrations unless the live ledger/schema differs and a separate reviewed migration plan authorizes it.

## Recommended operator order

1. Re-run clean-checkout npm tests, typecheck, schema and contract checks, Wrangler staging dry-run.
2. Verify account and exact existing D1 resource read-only. Stop if the resource/region/ID differs.
3. Check deployed Worker version, secrets by name, Cron expressions and current storage/metrics. Stop if any ownership or plan ambiguity remains.
4. Review outstanding D1 storage and Free query-budget gates. For five streams or Phase 2B, require adequate account plan and measured headroom.
5. Deploy only the reviewed Worker code/config through the approved release path; do not run remote migration apply for this patch.
6. Observe both scheduled triggers, structured logs, D1 query/error metrics and storage before activating any new target.
7. Perform health/read-only API checks using authorized credentials. A successful /healthz only proves Worker liveness; it does not prove D1 availability.
8. If ingestion acceptance is required, first approve a separate synthetic validation contract and isolate it from the historical frozen scientific run.

## Staging acceptance checklist

- Worker name/environment and D1 binding point to the exact approved resources.
- Required secret names are present; no values are exposed in logs, commits or browser code.
- No unsupported real source hostname has been allowlisted.
- Both Cron schedules are active in UTC and produce expected structured summaries.
- Five-target overflow and D1 failures are visible as failures, while independent maintenance can progress.
- Retention reports deletion counts and eligible expired backlog/oldest age; protected recovery rows remain.
- Before activating a target, recompute its stream ID from the exact environment, cohort ID and source hostname; read-only-check the matching stream/target identity and use a reviewed idempotent provisioning procedure. The schema has no target-to-stream foreign key.
- Alert events/outbox remain consistent and operator delivery ownership is documented.
- Record D1 database size, rows_read, rows_written, Worker request count, CPU time, errors, query duration and concurrency for a representative window.
- Do not declare five-stream readiness until Free storage/query limits are resolved with evidence.
- Do not declare Phase 2B ready until alert sink and target provisioning controls are accepted.

## Rollback considerations

This patch adds no schema migration. A code/config rollback does not restore data already pruned by retention. Capture the deployed Worker version and review the current D1 state before release. Rolling back to the prior code may restore the 250-row/day retention bottleneck and event/outbox retention defects. Do not drop tables, reset data, or restore a database without separate incident authorization and a verified recovery point.
