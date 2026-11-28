# Phase 2A.3 — Cloudflare Monitoring Remediation

## Scope

Hoàn tất remediation local, D1 integration regression tests và readiness review cho Cloudflare Monitoring Backend. Không triển khai dashboard/uploader, không thay đổi Azure/Cloudflare thật, không gửi traffic, không apply migration, không chỉnh scientific cohort.

- Branch: fix/heartbeat-sql-guard-parity
- Baseline/HEAD: 3a5c9451b27b33adda9367d1dc3eddfb0e4ed1e6
- Frozen contract: Monitoring Snapshot V1; protocol/cohort/model identity không đổi
- Overall status: LOCAL_REMEDIATION_CONDITIONAL
- Remote staging acceptance: PENDING

## Files changed

Source/config/test:

- monitoring/cloudflare/src/services/retention-service.ts
- monitoring/cloudflare/src/services/heartbeat-service.ts
- monitoring/cloudflare/src/services/scheduled-service.ts
- monitoring/cloudflare/src/services/notification-service.ts
- monitoring/cloudflare/wrangler.jsonc
- monitoring/cloudflare/tests/backend.integration.test.ts

Reports:

- 01-remediation-implementation.md
- 02-retention-capacity-and-integrity.md
- 03-regression-and-ci-results.md
- 04-staging-deployment-readiness.md
- 05-phase3-dashboard-readiness.md
- 06-findings-resolution-matrix.md

## Validation

| Check | Result |
|---|---|
| npm test | PASS — 2 Vitest files, 79 tests; migration suite PASS |
| npm run typecheck | PASS |
| npm run validate-schema | PASS — Worker validator matches Phase 1 JSON Schema |
| npm run check-contract | PASS — pinned cohort identity and Phase 1 contract match |
| npx wrangler deploy --dry-run --env staging | PASS — staging DB binding resolved; dry-run exited without deployment |
| git diff --check | PASS — no whitespace errors |

The 18 new Phase 2A.3 regression cases execute against Miniflare D1. The migration suite uses isolated in-memory SQLite and does not apply remote migrations. GitHub Actions was not started for this uncommitted local working tree.

## Remaining blockers and gates

1. Five streams at maximum allowed 32 KiB payload and 14-day snapshot retention require about 630 MiB for payload text alone, above D1 Free's 500 MB per-database limit. Actual storage and average payload size have not been measured. Confirm the plan and actual D1 storage before enabling a five-stream workload.
2. A five-target daily Cron can exceed D1 Free's 50-query-per-invocation limit in a combined recovery + notification + daily-retention case. Measure staging query counts and retain headroom, or use a plan with suitable limits before Phase 2B.
3. No current Cloudflare account plan, D1 metrics, Worker CPU profile, secret presence, deployed version, or active Cron schedule was queried in this task. Wrangler dry-run is local build/config evidence only.
4. Telegram delivery is disabled in staging. Alert persistence does not prove that an operator receives an alert.
5. Do not create telemetry for the ended frozen cohort. Any future ingestion smoke test requires a separately reviewed synthetic-data contract and explicit operator approval.

No commit or push was made. The working tree remains local and uncommitted. See the staging checklist and findings matrix before deployment.

## Official platform references

- Cloudflare D1 limits: https://developers.cloudflare.com/d1/platform/limits/
- Cloudflare D1 pricing and row metrics: https://developers.cloudflare.com/d1/platform/pricing/
- Cloudflare Workers limits: https://developers.cloudflare.com/workers/platform/limits/