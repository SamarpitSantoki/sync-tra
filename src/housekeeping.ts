import type { SyncConfig } from "./config.js";
import type { Pool } from "./db.js";
import type { Side } from "./fields.js";

const WAITING_ALERT_MS = 5 * 60_000;
const REPEAT_ALERT_MS = 60 * 60_000;
const DAY_MS = 24 * 60 * 60_000;
const KEEP_DAYS = 90;
const KEEP_HISTORY_DAYS = 365;
const DELETE_BATCH = 5_000;

/** Alerts when changes have waited over 5 minutes, at most once an hour per side. */
export async function checkWaiting(pool: Pool, { now, alert }: Pick<SyncConfig, "now" | "alert">): Promise<void> {
  const at = now();
  const { rows } = await pool.query<{ side: Side; records: number; oldest: Date }>(
    `SELECT side, count(*)::int AS records, min(waiting_since) AS oldest FROM outbox
     WHERE cardinality(fields || sending) > 0 AND waiting_since < $1 GROUP BY side`,
    [new Date(at.getTime() - WAITING_ALERT_MS)],
  );
  for (const row of rows) {
    const { rowCount } = await pool.query(
      `INSERT INTO repeated_alert AS a VALUES ($1, $2)
       ON CONFLICT (name) DO UPDATE SET sent_at = excluded.sent_at WHERE a.sent_at < $3`,
      [`waiting:${row.side}`, at, new Date(at.getTime() - REPEAT_ALERT_MS)],
    );
    if (rowCount) alert("Changes are waiting too long", { ...row });
  }
}

/**
 * Deletes events, confirmed writes and comparison reports after 90 days, in small batches.
 * change_log is the history of who changed what, and is deleted after 12 months.
 */
export async function cleanUp(pool: Pool, now: Date, isStopping = () => false): Promise<void> {
  for (const [table, where, days] of [
    ["inbound_event", "received_at < $1", KEEP_DAYS],
    ["sent_write", "sent_at < $1 AND result = 'saved'", KEEP_DAYS],
    ["comparison_run", "finished_at < $1", KEEP_DAYS],
    ["change_log", "created_at < $1", KEEP_HISTORY_DAYS],
  ] as const) {
    const before = new Date(now.getTime() - days * DAY_MS);
    for (;;) {
      if (isStopping()) return;
      const { rowCount } = await pool.query(
        `DELETE FROM ${table} WHERE ctid = ANY (ARRAY(
           SELECT ctid FROM ${table} WHERE ${where} LIMIT ${DELETE_BATCH} FOR UPDATE SKIP LOCKED))`,
        [before],
      );
      if ((rowCount ?? 0) < DELETE_BATCH) break;
    }
  }
}
