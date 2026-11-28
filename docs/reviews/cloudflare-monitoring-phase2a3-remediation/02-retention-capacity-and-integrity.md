# 02 — Retention capacity, integrity and resource budget

## Retention algorithm

monitoring/cloudflare/src/services/retention-service.ts performs one D1 batch per daily cleanup. Each delete category is independently bounded by MONITOR_RETENTION_BATCH_SIZE, clamped to at most 2,000 rows. There is no unbounded loop; a failed Cron leaves remaining eligible data for the next run.

The snapshot delete considers only expired rows older than MONITOR_RETENTION_SNAPSHOT_DAYS (staging: 14 days). It excludes:
- the latest snapshot pointer for each stream;
- accepted snapshots where stream_applied is 0 or recovery state is PENDING, PROCESSING, or FAILED;
- quarantined snapshots where alert recovery state is PENDING, PROCESSING, or FAILED.

After deletion, the same D1 batch samples at most batchSize + 1 remaining eligible expired rows. The report returns the sample count, capped flag, oldest receipt timestamp, and its age. The sample is intentionally bounded; if capped is true, the exact full backlog is unknown.

Alert lifecycle pruning is also bounded. Events for OPEN alerts and PENDING/SENDING outbox transitions remain. Old terminal notifications are removed only for old RESOLVED alerts. A RESOLVED alert is removable only after its notifications and events are gone. Foreign keys remain enabled; no schema change is needed.

## Throughput and missed-Cron behavior

Arrival rate at one snapshot per five minutes is 288 snapshots per stream per day.

| Enabled/ingesting streams | Arrivals/day | Staging snapshot delete cap/day | Net steady headroom |
|---:|---:|---:|---:|
| 1 | 288 | 2,000 | 1,712 |
| 5 | 1,440 | 2,000 | 560 |
| 10 | 2,880 | 2,000 | -880 |

Five streams are the supported maximum for this configuration. Ten streams are over both the heartbeat target scan limit and retention capacity; overflow is explicitly failed, not treated as healthy.

The Miniflare D1 long-cycle regression seeds 1,440 expired rows from a missed day plus 1,440 new eligible expired arrivals. It verifies 2,000 deleted and 880 remaining; after another 1,440 arrivals it verifies 2,000 deleted and 320 remaining; on the next cycle it verifies 1,760 deleted and zero backlog. Separate cases verify 288 and 1,440 daily arrivals. This is a deterministic local multi-cycle test, not a 3-day wall-clock soak or remote D1 measurement.

The backlog field reports eligible snapshot backlog only. Protected recovery rows are intentionally excluded from deletable backlog and remain visible through the existing recovery backlog counters and terminal failure logs.

## Worker and D1 daily workload model

Assumptions: one accepted, current snapshot every five minutes per stream; baseline alert state has no transition churn; staging Telegram is disabled; two configured Cron schedules remain active. A day has 288 executions of the five-minute schedule plus one 03:17 UTC retention schedule, or 289 Cron invocations.

The accepted ingestion call path uses approximately 16 D1 subrequests for a current, live, fully evaluated snapshot. A healthy Cron with N targets uses approximately 5 + 3N D1 requests: one database-time query, one target-list query, one state query and two alert-evaluation requests per target, two recovery-queue probes, and one backlog diagnostic. D1 batch counts as one D1 query even though it contains several SQL statements.

| Streams | Worker ingestion invocations/day | Cron invocations/day | Total Worker invocations/day | Approx. ingestion D1 subrequests/day | Approx. Cron D1 subrequests/day | Approx. total D1 subrequests/day |
|---:|---:|---:|---:|---:|---:|---:|
| 1 | 288 | 289 | 577 | 4,608 | 2,313 incl. one retention batch | 6,921 |
| 5 | 1,440 | 289 | 1,729 | 23,040 | 5,781 incl. one retention batch | 28,821 |
| 10, overflow | 2,880 | 289 | 3,169 | 46,080 | 1,446 incl. one retention batch | 47,526 |

For ten targets, each Cron only performs the bounded target query with limit + 1 and sets heartbeatScanFailed; it does not evaluate ten individual target states. Ingestion continues to accept snapshots, so ten streams remain outside the supported operating capacity.

These D1 subrequest figures are source-path estimates, not rows read or billed usage. They exclude exceptional alert transitions and can change with target/alert state. When Telegram is enabled, an empty outbox adds two D1 requests to a Cron; one successful due notification uses five D1 requests plus an external Telegram request. Staging currently sets TELEGRAM_ALERTS_ENABLED=false.

A five-target healthy Cron is about 20 D1 requests. On a retention day, one due notification and one snapshot recovery plus one quarantine recovery can raise the call count to approximately 51 (20 baseline + 5 notification + 1 retention + 16 snapshot recovery processing + up to 9 quarantine recovery processing). This can exceed D1 Free's 50 queries per Worker invocation. Recovery batch size is one per recovery class per tick and attempts are capped, but the combined tail remains a Free-plan gate. Do not increase target/recovery limits without measuring per-invocation D1 query counts.

## Rows written, rows read and retries

Source-derived steady-state baseline, without alert transitions or recovery retries:

- Each current accepted snapshot inserts one snapshot row plus its primary/secondary index entries, updates one stream row, and marks the snapshot applied. With the current snapshot indexes this is approximately 12 D1 row writes per snapshot.
- Pruning one old accepted snapshot writes one table deletion plus its current primary/secondary index deletions, approximately 7 rows written per snapshot.
- At five streams: about 17,280 ingestion row writes/day plus 10,080 retention deletion/index writes/day, approximately 27,360 row writes/day before alert lifecycle changes, retries, and other table maintenance.
- At one stream: approximately 5,472 row writes/day by the same model.
- At ten streams: approximately 34,560 ingestion plus 14,000 retention writes/day, approximately 48,560, while expired snapshot backlog still increases by 880 rows/day.

These are estimates from the SQL write path and schema indexes. They have not been measured against the current Cloudflare account. D1 row reads cannot be responsibly inferred from request count: indexed and unindexed scans, current table size, target/alert state and query planner behavior affect rows_read. After an operator-approved staging deployment, record per-query meta.rows_read and meta.rows_written plus D1 dashboard Row Metrics before accepting a workload. Each recovery retry can add claim, retry-state and alert writes; outbox attempts are bounded by max attempts (default five) with exponential delay capped at 3,600 seconds.

## Storage upper bound

Snapshot payload_json is capped at 32,768 bytes by the schema. A 14-day window at 288 snapshots/day contains 4,032 snapshots per stream.

| Streams | 14-day snapshot count | Payload-only upper bound |
|---:|---:|---:|
| 1 | 4,032 | 126 MiB |
| 5 | 20,160 | 630 MiB |
| 10 | 40,320 | 1,260 MiB |

These upper bounds exclude row columns, indexes, alerts, events, outbox, protected recovery records, and any backlog left after a missed Cron. Cloudflare D1 currently documents a 500 MB maximum database size on Free and 10 GB on Paid, with 5 GB total account storage on Free. Therefore the five-stream, 14-day, maximum-payload case cannot fit in one Free database even before index overhead. To remain below 500 MB, five streams need an average retained payload below roughly 24.2 KiB per snapshot, and lower after row/index overhead. The actual average payload is unknown; local fixtures are not a production size sample.

Before a five-stream Free workload, choose and document a paid plan, a measured lower average payload/shorter approved monitoring retention, or another reviewed capacity design. Do not silently truncate monitoring payloads.

## Cloudflare plan constraints and acceptance gates

Official docs checked 2026-11-28:

- D1 Free: 50 D1 queries per Worker invocation, maximum database size 500 MB, 5 GB account storage, 5 million rows read/day and 100,000 rows written/day. D1 Paid: 1,000 queries per invocation and 10 GB per database. D1 batches count as one query, but each SQL statement still must satisfy statement limits.
- D1 individual query duration limit: 30 seconds. Database is single-threaded; query duration and queued work affect throughput.
- Workers Free: 100,000 requests/day, 10 ms CPU per HTTP or Cron invocation, and 128 MB memory. Workers Paid: request limit has no fixed cap and CPU allowance is 5 minutes (default 30 seconds).

References:
- https://developers.cloudflare.com/d1/platform/limits/
- https://developers.cloudflare.com/d1/platform/pricing/
- https://developers.cloudflare.com/workers/platform/limits/

The model's five-stream Worker request count is far below 100,000/day, but this does not establish CPU, row-read, row-write, database-size, query-duration, or queue headroom. No live D1 metadata, storage size, Worker CPU profile, or plan was queried here. Staging acceptance must capture those measurements over representative operation before 5 streams or Phase 2B.