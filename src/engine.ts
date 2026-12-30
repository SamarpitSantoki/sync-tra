import { setTimeout as sleep } from "node:timers/promises";
import type { SyncConfig } from "./config.js";
import type { Connector } from "./connector.js";
import { inTransaction, type Client, type Pool } from "./db.js";
import type { ChangeEvent } from "./events.js";
import { cleanValues, otherSide, REQUIRED, type Side, type Value, type Values } from "./fields.js";
import { markPending } from "./outbox.js";

interface FieldState {
  value: Value;
  changedAt: string;
  source: Side;
}
type RecordState = Record<string, FieldState>;

type Outcome = "applied" | "unchanged" | "stale" | "echo" | "held" | "loop_stopped";
export type ProcessResult = { duplicate: true } | { duplicate: false; outcomes: Record<string, Outcome> };

/** Another worker holds this record. Put the event back and try again shortly. */
export class RecordBusyError extends Error {}

const BUSY_TRIES = 40;
const DAY_MS = 24 * 3_600_000;
const LOOP_WINDOW_MS = 10 * 60_000;
const LOOP_LIMIT = 5;
/** Covers a slow request plus small clock differences between the systems. */
const OVERWRITE_MARGIN_MS = 60_000;

export class SyncEngine {
  constructor(
    private readonly pool: Pool,
    private readonly connectors: Record<Side, Connector>,
    private readonly config: SyncConfig,
  ) {}

  /** Handles one event in one transaction. If it throws, nothing was saved. */
  async process(event: ChangeEvent): Promise<ProcessResult> {
    const changes = await this.completeNewRecord(event);
    const alerts: [string, Record<string, unknown>][] = [];

    const result = await inTransaction(this.pool, async (tx): Promise<ProcessResult> => {
      const accepted = await tx.query(
        `INSERT INTO inbound_event (source, event_id, record_id, payload, received_at)
         VALUES ($1, $2, $3, $4, $5) ON CONFLICT DO NOTHING`,
        [event.source, event.eventId, event.recordId, JSON.stringify(event), this.config.now()],
      );
      if (!accepted.rowCount) return { duplicate: true };

      const { isNew, state } = await this.lockRecord(tx, event);
      const target = otherSide(event.source);
      const toSend: Record<Side, Set<string>> = { salesforce: new Set(), portal: new Set() };
      const outcomes: Record<string, Outcome> = {};
      const fromSync = event.actor === this.config.syncUsers[event.source];

      // Only the event's own fields can be news to a record we already know.
      for (const [field, value] of Object.entries(isNew ? changes : event.changes)) {
        const current = state[field];
        const currentValue = current?.value ?? (field === "deleted" ? false : null);
        const incoming: FieldState = {
          value,
          changedAt: event.occurredAt.toISOString(),
          source: event.source,
        };
        let outcome: Outcome;

        if (field === "status" && value !== null && !this.config.customerStatuses.has(String(value))) {
          outcome = "held";
          await tx.query(
            `INSERT INTO review_item (kind, dedupe_key, source, record_id, reason, event, created_at)
             VALUES ('unknown_status', $1, $2, $3, $4, $5, $6) ON CONFLICT DO NOTHING`,
            [`status:${event.source}:${event.recordId}:${event.eventId}`, event.source, event.recordId,
              `Unknown status "${value}"`, JSON.stringify({ ...event, changes: { status: value } }), this.config.now()],
          );
          alerts.push(["Unknown status needs review", { recordId: event.recordId, status: value, source: event.source }]);
        } else if (fromSync && (await this.isOwnWrite(tx, event, field, value))) {
          outcome = "echo";
          // That side now shows an older value of ours, so send the current one again.
          if (value !== currentValue) toSend[event.source].add(field);
        } else if (value === currentValue) {
          outcome = "unchanged";
          if (!current || wins(incoming, current)) state[field] = incoming;
        } else if (!current || wins(incoming, current)) {
          state[field] = incoming;
          if (fromSync && (await this.isLooping(tx, event, field))) {
            outcome = "loop_stopped";
            alerts.push(["Stopped sending a field that keeps changing", { recordId: event.recordId, field }]);
          } else {
            outcome = "applied";
            toSend[target].add(field);
            // One of our writes may have landed on top of this edit.
            if (await this.mayBeOverwritten(tx, event, field)) toSend[event.source].add(field);
          }
        } else {
          outcome = "stale";
          if (current.source !== event.source) toSend[event.source].add(field);
        }

        outcomes[field] = outcome;
        await tx.query(
          `INSERT INTO change_log
             (record_id, field, source, event_id, actor, old_value, new_value, outcome, occurred_at, created_at)
           VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)`,
          [event.recordId, field, event.source, event.eventId, event.actor,
            JSON.stringify(currentValue), JSON.stringify(value), outcome, event.occurredAt, this.config.now()],
        );
      }

      await tx.query("UPDATE sync_record SET fields = $2, updated_at = $3 WHERE record_id = $1", [
        event.recordId, JSON.stringify(state), this.config.now(),
      ]);
      for (const side of ["salesforce", "portal"] as const) {
        if (toSend[side].size) await markPending(tx, this.config, side, event, [...toSend[side]]);
      }
      return { duplicate: false, outcomes };
    });

    for (const [message, details] of alerts) this.config.alert(message, details);
    return result;
  }

  /**
   * An event only has the changed fields. For a record we have never seen, read the
   * rest from Salesforce. Done before the transaction, so no lock waits on a request.
   *
   * Records always start in Salesforce, which gives them their ID. If the portal knows
   * one that we do not, the Salesforce event is late or missing, so this fails and the
   * queue tries again. If it never arrives, the event ends up on the review list.
   */
  private async completeNewRecord(event: ChangeEvent): Promise<Values> {
    const isComplete = REQUIRED[event.recordType].every((field) => event.changes[field] != null);
    if (isComplete && event.source === "salesforce") return event.changes;
    const known = await this.pool.query("SELECT 1 FROM sync_record WHERE record_id = $1", [event.recordId]);
    if (known.rowCount) return event.changes;

    if (event.source === "portal") throw new Error(`${event.recordId} has not arrived from Salesforce yet`);
    const full = await this.connectors[event.source].getRecord(event.recordType, event.recordId);
    if (!full) throw new Error(`${event.recordId} was not found in ${event.source}`);
    return { ...cleanValues(event.recordType, full), ...event.changes };
  }

  private async lockRecord(tx: Client, event: ChangeEvent) {
    const inserted = await tx.query(
      `INSERT INTO sync_record (record_id, record_type, created_at) VALUES ($1, $2, $3) ON CONFLICT DO NOTHING`,
      [event.recordId, event.recordType, this.config.now()],
    );
    try {
      const { rows } = await tx.query<{ record_type: string; fields: RecordState }>(
        "SELECT record_type, fields FROM sync_record WHERE record_id = $1 FOR UPDATE NOWAIT",
        [event.recordId],
      );
      const row = rows[0]!;
      if (row.record_type !== event.recordType) {
        throw new Error(`${event.recordId} is a ${row.record_type}, not a ${event.recordType}`);
      }
      return { isNew: inserted.rowCount === 1, state: row.fields };
    } catch (error) {
      if ((error as { code?: string }).code === "55P03") throw new RecordBusyError(event.recordId);
      throw error;
    }
  }

  /** Each write we send explains one returning event, and only for a day. */
  private async isOwnWrite(tx: Client, event: ChangeEvent, field: string, value: Value) {
    const { rowCount } = await tx.query(
      `UPDATE sent_write SET echoed = array_append(echoed, $3)
       WHERE id = (
         SELECT id FROM sent_write
         WHERE record_id = $1 AND side = $2 AND sent_at > $5
           AND values -> $3 = $4::jsonb AND NOT ($3 = ANY (echoed))
         ORDER BY sent_at LIMIT 1)`,
      [event.recordId, event.source, field, JSON.stringify(value), new Date(this.config.now().getTime() - DAY_MS)],
    );
    return rowCount === 1;
  }

  private async mayBeOverwritten(tx: Client, event: ChangeEvent, field: string) {
    const { rowCount } = await tx.query(
      `SELECT 1 FROM sent_write
       WHERE record_id = $1 AND side = $2 AND sent_at > $4 AND values ? $3 LIMIT 1`,
      [event.recordId, event.source, field, new Date(event.occurredAt.getTime() - OVERWRITE_MARGIN_MS)],
    );
    return rowCount === 1;
  }

  /** True when automation on both sides keeps rewriting the same field. */
  private async isLooping(tx: Client, event: ChangeEvent, field: string) {
    const { rows } = await tx.query<{ count: number }>(
      `SELECT count(*)::int AS count FROM change_log
       WHERE record_id = $1 AND field = $2 AND actor = ANY ($3)
         AND outcome IN ('applied', 'loop_stopped') AND occurred_at > $4`,
      [event.recordId, field, Object.values(this.config.syncUsers),
        new Date(event.occurredAt.getTime() - LOOP_WINDOW_MS)],
    );
    return rows[0]!.count >= LOOP_LIMIT;
  }
}

/** Locks last milliseconds, so waiting here is cheaper than another trip through the queue. */
export async function processWhenFree(engine: SyncEngine, event: ChangeEvent): Promise<void> {
  for (let attempt = 1; ; attempt++) {
    try {
      await engine.process(event);
      return;
    } catch (error) {
      if (!(error instanceof RecordBusyError) || attempt >= BUSY_TRIES) throw error;
      await sleep(20 + Math.random() * 80);
    }
  }
}

/** Latest edit wins. On an exact tie, the portal wins. */
function wins(incoming: FieldState, current: FieldState): boolean {
  if (incoming.changedAt !== current.changedAt) return incoming.changedAt > current.changedAt;
  return incoming.source === current.source || incoming.source === "portal";
}
