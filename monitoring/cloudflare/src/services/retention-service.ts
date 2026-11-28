import { boundedInteger } from "../repositories/database";
import type { Env } from "../types";

const MAX_RETENTION_BATCH_SIZE = 2_000;

export interface RetainedDataSummary {
  snapshots: number;
  events: number;
  alerts: number;
  notifications: number;
  snapshotBacklog: {
    observedRows: number;
    capped: boolean;
    oldestReceivedAt: string | null;
    oldestAgeSeconds: number | null;
  };
}

interface SnapshotBacklogProbe {
  observed_rows: number;
  oldest_received_at: string | null;
  oldest_age_seconds: number | null;
}

export async function cleanupRetainedData(db: D1Database, env: Env): Promise<RetainedDataSummary> {
  const snapshotDays = boundedInteger(env.MONITOR_RETENTION_SNAPSHOT_DAYS, 14, 1, 90);
  const alertDays = boundedInteger(env.MONITOR_RETENTION_ALERT_DAYS, 90, 30, 3650);
  const batchSize = boundedInteger(env.MONITOR_RETENTION_BATCH_SIZE, MAX_RETENTION_BATCH_SIZE, 1, MAX_RETENTION_BATCH_SIZE);

  const [snapshotResult, eventResult, notificationResult, alertResult, backlogResult] = await db.batch([
    db.prepare(`
      DELETE FROM monitoring_snapshots
      WHERE rowid IN (
        SELECT s.rowid FROM monitoring_snapshots s
        WHERE s.received_at < strftime('%Y-%m-%dT%H:%M:%fZ', 'now', '-' || ? || ' days')
          AND NOT (
            s.validation_status = 'ACCEPTED'
            AND (
              s.stream_applied = 0
              OR s.stream_recovery_state IN ('PENDING', 'PROCESSING', 'FAILED')
            )
          )
          AND NOT (
            s.validation_status = 'QUARANTINED'
            AND s.quarantine_alert_state IN ('PENDING', 'PROCESSING', 'FAILED')
          )
          AND NOT EXISTS (
            SELECT 1 FROM monitoring_streams st
            WHERE st.environment = s.environment AND st.latest_snapshot_id = s.snapshot_id
          )
        ORDER BY s.received_at ASC, s.snapshot_id ASC LIMIT ?
      )
    `).bind(snapshotDays, batchSize),
    db.prepare(`
      DELETE FROM monitoring_alert_events
      WHERE rowid IN (
        SELECT e.rowid FROM monitoring_alert_events e
        WHERE e.occurred_at < strftime('%Y-%m-%dT%H:%M:%fZ', 'now', '-' || ? || ' days')
          AND NOT EXISTS (
            SELECT 1 FROM monitoring_alerts a
            WHERE a.alert_id = e.alert_id AND a.status = 'OPEN'
          )
          AND NOT EXISTS (
            SELECT 1 FROM monitoring_notification_outbox n
            WHERE n.alert_id = e.alert_id
              AND n.transition = e.dedupe_key
              AND n.state IN ('PENDING', 'SENDING')
          )
        ORDER BY e.occurred_at ASC, e.event_id ASC LIMIT ?
      )
    `).bind(alertDays, batchSize),
    db.prepare(`
      DELETE FROM monitoring_notification_outbox
      WHERE rowid IN (
        SELECT n.rowid FROM monitoring_notification_outbox n
        JOIN monitoring_alerts a ON a.alert_id = n.alert_id
        WHERE a.status = 'RESOLVED'
          AND a.resolved_at < strftime('%Y-%m-%dT%H:%M:%fZ', 'now', '-' || ? || ' days')
          AND n.state IN ('SENT', 'FAILED')
        ORDER BY a.resolved_at ASC, n.notification_id ASC LIMIT ?
      )
    `).bind(alertDays, batchSize),
    db.prepare(`
      DELETE FROM monitoring_alerts
      WHERE rowid IN (
        SELECT a.rowid FROM monitoring_alerts a
        WHERE a.status = 'RESOLVED'
          AND a.resolved_at < strftime('%Y-%m-%dT%H:%M:%fZ', 'now', '-' || ? || ' days')
          AND NOT EXISTS (SELECT 1 FROM monitoring_notification_outbox n WHERE n.alert_id = a.alert_id)
          AND NOT EXISTS (SELECT 1 FROM monitoring_alert_events e WHERE e.alert_id = a.alert_id)
        ORDER BY a.resolved_at ASC, a.alert_id ASC LIMIT ?
      )
    `).bind(alertDays, batchSize),
    db.prepare(`
      WITH expired_snapshots AS (
        SELECT s.received_at
        FROM monitoring_snapshots s
        WHERE s.received_at < strftime('%Y-%m-%dT%H:%M:%fZ', 'now', '-' || ? || ' days')
          AND NOT (
            s.validation_status = 'ACCEPTED'
            AND (
              s.stream_applied = 0
              OR s.stream_recovery_state IN ('PENDING', 'PROCESSING', 'FAILED')
            )
          )
          AND NOT (
            s.validation_status = 'QUARANTINED'
            AND s.quarantine_alert_state IN ('PENDING', 'PROCESSING', 'FAILED')
          )
          AND NOT EXISTS (
            SELECT 1 FROM monitoring_streams st
            WHERE st.environment = s.environment AND st.latest_snapshot_id = s.snapshot_id
          )
        ORDER BY s.received_at ASC, s.snapshot_id ASC LIMIT ?
      )
      SELECT COUNT(*) AS observed_rows,
        MIN(received_at) AS oldest_received_at,
        CASE WHEN MIN(received_at) IS NULL THEN NULL
          ELSE CAST((julianday('now') - julianday(MIN(received_at))) * 86400 AS INTEGER)
        END AS oldest_age_seconds
      FROM expired_snapshots
    `).bind(snapshotDays, batchSize + 1),
  ]);

  const probe = (backlogResult.results?.[0] ?? {}) as Partial<SnapshotBacklogProbe>;
  const observedRows = Number(probe.observed_rows ?? 0);

  return {
    snapshots: snapshotResult.meta.changes || 0,
    events: eventResult.meta.changes || 0,
    notifications: notificationResult.meta.changes || 0,
    alerts: alertResult.meta.changes || 0,
    snapshotBacklog: {
      observedRows,
      capped: observedRows > batchSize,
      oldestReceivedAt: probe.oldest_received_at ?? null,
      oldestAgeSeconds: probe.oldest_age_seconds ?? null,
    },
  };
}
