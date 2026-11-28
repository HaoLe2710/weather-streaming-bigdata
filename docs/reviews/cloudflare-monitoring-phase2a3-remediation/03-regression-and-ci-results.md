# 03 — Regression tests, CI and validation results

## Executed checks

All commands ran locally from monitoring/cloudflare on the existing branch. No remote requests, deployments, migration applies, or production traffic were made.

| Command | Result |
|---|---|
| npm test | PASS — 2 Vitest files, 79 tests passed |
| Migration tests within npm test | PASS — fresh install, legacy backfill, evidence preservation, indexes, uniqueness |
| npm run typecheck | PASS — tsc --noEmit |
| npm run validate-schema | PASS — generated Worker validator matches Phase 1 JSON Schema |
| npm run check-contract | PASS — Worker frozen contract matches Phase 1 source and pinned cohort identity |
| npx wrangler deploy --dry-run --env staging | PASS — Worker bundle built; staging DB binding resolved; command exited after dry-run |
| git diff --check | PASS — no whitespace errors |

The Windows Git warning about LF-to-CRLF conversion appeared for modified source files; it did not produce a diff-check error.

GitHub Actions was not started because this task explicitly stops before remote changes and the patch is uncommitted. The last audit's historical Actions result is not evidence for this working-tree revision.

## New Phase 2A.3 regression coverage

The integration tests run through the Cloudflare Workers test runtime with Miniflare D1, exercising SQL against local D1 rather than replacing every repository interaction with mocks.

Retention and integrity:
1. Deletes 288 eligible old snapshots for one stream.
2. Deletes 1,440 eligible old snapshots for five streams.
3. Simulates a missed daily cleanup and three subsequent arrival/cleanup cycles, proving the backlog converges.
4. Preserves accepted snapshots with pending, processing, and failed recovery states.
5. Keeps old events for OPEN alerts.
6. Keeps pending notification evidence and retries Telegram after a simulated failure.
7. Removes resolved alert history only after event/outbox lifecycle is terminal and expired.
8. Preserves an event while a concurrent notification claim is SENDING.
9. Recovers a legacy pending outbox row even when its event is already absent.

Scheduled isolation:
10. Scans zero targets.
11. Scans one target.
12. Scans five targets.
13. Detects six-target overflow and still runs recovery, notification and retention.
14. Detects ten-target overflow and still runs independent scheduled work.
15. Handles target-scan query failure while continuing recovery.
16. Continues notification and retention after snapshot recovery failure.
17. Continues retention after notification failure.
18. Continues notification after retention failure.

Focused rerun: 18 passed, 49 skipped in the backend integration file. The full suite then passed 79 tests across two Vitest files.

## Existing regression areas retained

The full suite continues to cover Snapshot V1 schema and frozen identity; HMAC test vector, key rotation, tamper, timestamp skew and invalid authentication; ACCEPTED/DUPLICATE/QUARANTINED/conflict responses; ingestion idempotency and quarantine; SQL-backed heartbeat parity (five-minute heartbeat healthy, offline timeout, future skew and concurrent ingestion/Cron); alert deduplication; recovery leases/backoff; read API authentication/pagination; and migration fresh-install/upgrade behavior.

No test generates a forecast or mutates scientific results.

## Known gaps

- Miniflare/SQLite integration does not prove behavior against the current remote D1 database or its account plan.
- No full multi-day wall-clock soak was run; catch-up is a deterministic three-cycle D1 integration simulation.
- Worker CPU, D1 rows_read/written, storage size, query duration and account concurrency were not measured remotely.
- No GitHub Actions run was triggered for this uncommitted change.
- Staging dry-run confirms local build/config only. It does not verify secrets, active Cron schedules, migration ledger, current deployed Worker, or account ownership.
