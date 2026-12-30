import type { Pool } from "./db.js";
import type { ChangeEvent } from "./events.js";
import type { Side } from "./fields.js";
import { parseQueuedEvent, type Queue, type QueueMessage } from "./queue.js";

export interface ReviewItem {
  id: string;
  kind: "unknown_status" | "event_failed";
  source: Side;
  record_id: string | null;
  reason: string;
  event: ChangeEvent;
  created_at: Date;
}

/** Copies a dead-letter message to the review list. SQS would delete it after 14 days. */
export async function addFailedEvent(pool: Pool, source: Side, message: QueueMessage): Promise<void> {
  const event = JSON.parse(message.body) as ChangeEvent;
  await pool.query(
    `INSERT INTO review_item (kind, dedupe_key, source, record_id, reason, event)
     VALUES ('event_failed', $1, $2, $3, 'Failed every time it was processed', $4) ON CONFLICT DO NOTHING`,
    [`message:${message.id}`, source, event.recordId, message.body],
  );
}

export async function listOpen(pool: Pool): Promise<ReviewItem[]> {
  const { rows } = await pool.query<ReviewItem>(
    `SELECT id, kind, source, record_id, reason, event, created_at
     FROM review_item WHERE status = 'open' ORDER BY created_at LIMIT 100`,
  );
  return rows;
}

/** Puts the event back on its queue. It keeps its edit time, so a newer edit still wins. */
export async function retry(pool: Pool, queues: Record<Side, Pick<Queue, "send">>, id: string): Promise<boolean> {
  const { rows } = await pool.query<ReviewItem>("SELECT * FROM review_item WHERE id = $1 AND status = 'open'", [id]);
  const item = rows[0];
  if (!item) return false;
  const event = parseQueuedEvent(JSON.stringify(item.event));
  // A new ID, because the original may already count as processed.
  await queues[item.source].send([{ ...event, eventId: `review_${id}` }]);
  return resolve(pool, id, "retried");
}

export const dismiss = (pool: Pool, id: string) => resolve(pool, id, "dismissed");

async function resolve(pool: Pool, id: string, status: "retried" | "dismissed"): Promise<boolean> {
  const { rowCount } = await pool.query(
    "UPDATE review_item SET status = $2, resolved_at = now() WHERE id = $1 AND status = 'open'",
    [id, status],
  );
  return rowCount === 1;
}
