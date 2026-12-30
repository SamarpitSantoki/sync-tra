import type { SyncConfig } from "./config.js";
import type { Connector, ListedRecord } from "./connector.js";
import { inTransaction, isDatabaseDown, type Pool } from "./db.js";
import { processWhenFree, type SyncEngine } from "./engine.js";
import type { ChangeEvent } from "./events.js";
import { cleanValues, type RecordType, type Side, type Value, type Values } from "./fields.js";
import { localTime } from "./health.js";
import { markPending } from "./outbox.js";
import type { Queue } from "./queue.js";

const SIDES = ["salesforce", "portal"] as const;
const TYPES = ["customer", "contact"] as const; // Customers first, so contacts find them.
const PAGE_SIZE = 1_000;
const ACTION_BATCH = 500;
const MINUTE_MS = 60_000;
/** Catch-ups look back a little further than the gap itself. */
const OVERLAP_MS = 15 * MINUTE_MS;
/** The nightly job skips very recent edits, since their events may still be on the way. */
const SETTLE_MS = 5 * MINUTE_MS;
const RETRY_MS = 5 * MINUTE_MS;
const CATCH_UP_RETRY_MS = MINUTE_MS;
const PARALLEL = 10;
const NIGHTLY_STOP_MS = 4 * 60 * MINUTE_MS;
const NIGHTLY_START_HOURS = 3;
const LOCK_KEY = 727002;

/**
 * missed:    that side has an edit we never received
 * conflict:  both sides have a different edit we never received
 * unsent:    that side never confirmed our last write
 * pending:   our change is still waiting to be sent
 * held:      an unknown status that is already on the review list
 * unknown_record: the portal has a record that never came from Salesforce
 * missing:   we know the record, but that side did not list it
 */
type Cause = "missed" | "conflict" | "unsent" | "pending" | "held" | "unknown_record" | "missing";

interface Difference {
  recordId: string;
  field: string;
  stored: Value;
  actual: Value | Values;
  modifiedAt: Date;
  cause: Cause;
}
interface Run {
  id: string;
  kind: "nightly" | "catch_up";
  since: Date | null;
  repair: boolean;
  requested_at: Date;
  error: string | null;
}

class StoppedError extends Error {}

export interface ComparisonOptions {
  pool: Pool;
  connectors: Record<Side, Connector>;
  engine: SyncEngine;
  /** Only for events that fail, so they get the usual retries. */
  queues: Record<Side, Pick<Queue, "send">>;
  config: SyncConfig;
  /** False until the nightly reports look right. Catch-ups always repair. */
  nightlyRepair: boolean;
  nightlyHour: number;
  timeZone: string;
  isStopping?: () => boolean;
}

/** Asks for a comparison of everything that changed since a time. A worker picks it up. */
export async function requestCatchUp(pool: Pool, from: Date, now: Date, reason: string): Promise<void> {
  const since = new Date(from.getTime() - OVERLAP_MS);
  await pool.query(
    `INSERT INTO comparison_run (kind, since, repair, reason, requested_at, next_try_at)
     SELECT 'catch_up', $1, true, $2, $3, $3
     WHERE NOT EXISTS (SELECT 1 FROM comparison_run
       WHERE kind = 'catch_up' AND since <= $1 AND started_at IS NULL AND finished_at IS NULL)`,
    [since, reason, now],
  );
}

/** Like requestCatchUp, but always its own run, so the caller can wait for it. */
export async function startCatchUp(pool: Pool, from: Date, now: Date, reason: string): Promise<string> {
  const { rows } = await pool.query<{ id: string }>(
    `INSERT INTO comparison_run (kind, since, repair, reason, requested_at, next_try_at)
     VALUES ('catch_up', $1, true, $2, $3, $3) RETURNING id`,
    [new Date(from.getTime() - OVERLAP_MS), reason, now],
  );
  return rows[0]!.id;
}

/** Finds and repairs edits that never reached us, on either side. */
export class Comparison {
  constructor(private readonly o: ComparisonOptions) {}

  /** Adds tonight's run once its hour has come. Safe to call from every worker. */
  async scheduleNightly(): Promise<void> {
    const now = this.o.config.now();
    const { hour, date } = localTime(now, this.o.timeZone);
    if (hour < this.o.nightlyHour || hour >= this.o.nightlyHour + NIGHTLY_START_HOURS) return;
    await this.o.pool.query(
      `INSERT INTO comparison_run (kind, run_key, repair, reason, requested_at, next_try_at)
       VALUES ('nightly', $1, $2, 'Nightly', $3, $3) ON CONFLICT DO NOTHING`,
      [date, this.o.nightlyRepair, now],
    );
  }

  /** Runs the next waiting comparison. Only one runs at a time, across all workers. */
  async runNext(): Promise<boolean> {
    // The lock belongs to this connection, so it is released even if we crash.
    const lock = await this.o.pool.connect();
    let broken: Error | undefined;
    try {
      const { rows: [{ locked }] } = await lock.query("SELECT pg_try_advisory_lock($1) AS locked", [LOCK_KEY]);
      if (!locked) return false;
      try {
        const { rows } = await lock.query<Run>(
          `SELECT * FROM comparison_run WHERE finished_at IS NULL AND next_try_at <= $1
           ORDER BY kind, id LIMIT 1`, // catch_up sorts before nightly.
          [this.o.config.now()],
        );
        if (!rows[0]) return false;
        await this.attempt(rows[0]);
        return true;
      } finally {
        await lock.query("SELECT pg_advisory_unlock($1)", [LOCK_KEY]).catch((error: Error) => (broken = error));
      }
    } finally {
      lock.release(broken);
    }
  }

  private async attempt(run: Run): Promise<void> {
    const { pool, config } = this.o;
    try {
      await pool.query("UPDATE comparison_run SET started_at = $2, checked = 0 WHERE id = $1", [run.id, config.now()]);
      await pool.query("DELETE FROM comparison_difference WHERE run_id = $1", [run.id]);
      // Look at both sides before changing anything. Otherwise repairing one side
      // could hide a missed edit on the other.
      for (const type of TYPES) for (const side of SIDES) await this.scan(run, side, type);
      await pool.query(
        `UPDATE comparison_difference d SET cause = 'conflict' FROM comparison_difference other
         WHERE d.run_id = $1 AND other.run_id = $1 AND d.record_id = other.record_id AND d.field = other.field
           AND d.side <> other.side AND d.cause = 'missed' AND other.cause = 'missed' AND d.actual <> other.actual`,
        [run.id],
      );
      if (run.repair) await this.repair(run);
      await pool.query("UPDATE comparison_run SET finished_at = $2, error = NULL WHERE id = $1", [run.id, config.now()]);
    } catch (error) {
      if (error instanceof StoppedError) return; // Starts again on another worker.
      if (isDatabaseDown(error)) throw error;
      const message = (error as Error).message;
      const now = config.now();
      const giveUp = run.kind === "nightly" && now.getTime() + RETRY_MS > run.requested_at.getTime() + NIGHTLY_STOP_MS;
      await pool.query(
        "UPDATE comparison_run SET error = $2, next_try_at = $3, finished_at = $4 WHERE id = $1",
        [run.id, message, new Date(now.getTime() + (run.kind === "nightly" ? RETRY_MS : CATCH_UP_RETRY_MS)), giveUp ? now : null],
      );
      if (giveUp || !run.error) {
        config.alert(giveUp ? "Comparison gave up" : "Comparison failed, will try again", { kind: run.kind, error: message });
      }
      return;
    }
    await this.report(run);
  }

  private checkTime(run: Run): void {
    if (this.o.isStopping?.()) throw new StoppedError();
    if (run.kind === "nightly" && this.o.config.now().getTime() > run.requested_at.getTime() + NIGHTLY_STOP_MS) {
      throw new Error("Reached its stop time");
    }
  }

  /** Reads one side page by page and saves every difference from the stored values. */
  private async scan(run: Run, side: Side, type: RecordType): Promise<void> {
    const startedAt = this.o.config.now();
    let after = "";
    for (;;) {
      this.checkTime(run);
      const page = await this.o.connectors[side].listRecords(type, {
        after, limit: PAGE_SIZE, modifiedSince: run.since ?? undefined,
      });
      const last = page.length < PAGE_SIZE ? undefined : page.at(-1)!.recordId;
      await this.compare(run, side, type, page, startedAt);
      if (run.kind === "nightly") await this.findMissing(run, side, type, page, after, last, startedAt);
      if (last === undefined) return;
      if (last <= after) throw new Error(`${side} did not list records in order`);
      after = last;
    }
  }

  private async compare(run: Run, side: Side, type: RecordType, page: ListedRecord[], startedAt: Date) {
    if (!page.length) return;
    const { pool } = this.o;
    const { rows } = await pool.query<{
      record_id: string;
      fields: Record<string, { value: Value; changedAt: string; source: Side }>;
    }>("SELECT record_id, fields FROM sync_record WHERE record_id = ANY ($1)", [page.map((r) => r.recordId)]);
    const stored = new Map(rows.map((r) => [r.record_id, r.fields]));

    const found: Difference[] = [];
    for (const record of page) {
      const { recordId, modifiedAt } = record;
      if (run.kind === "nightly" && modifiedAt.getTime() > startedAt.getTime() - SETTLE_MS) continue;
      const actual: Values = { ...cleanValues(type, record.values), deleted: record.deleted };
      const fields = stored.get(recordId);
      if (!fields) {
        if (record.deleted) continue;
        const cause = side === "salesforce" ? "missed" : "unknown_record";
        found.push({ recordId, field: "*", stored: null, actual, modifiedAt, cause });
        continue;
      }
      for (const [field, value] of Object.entries(actual)) {
        const current = fields[field];
        const currentValue = current?.value ?? (field === "deleted" ? false : null);
        if (value === currentValue) continue;
        const isOlder = current !== undefined && current.changedAt > modifiedAt.toISOString();
        // The record changed on this side after we read the page. Nothing is wrong.
        if (isOlder && current.source === side) continue;
        found.push({ recordId, field, stored: currentValue, actual: value, modifiedAt, cause: isOlder ? "unsent" : "missed" });
      }
    }

    if (found.length) await this.explain(side, found);
    await pool.query(
      `INSERT INTO comparison_difference (run_id, side, record_type, record_id, field, stored, actual, modified_at, cause)
       SELECT $1, $2, $3, d."recordId", d.field, d.stored, d.actual, d."modifiedAt", d.cause
       FROM jsonb_to_recordset($4) AS d ("recordId" text, field text, stored jsonb, actual jsonb, "modifiedAt" timestamptz, cause text)`,
      [run.id, side, type, JSON.stringify(found)],
    );
    await pool.query("UPDATE comparison_run SET checked = checked + $2 WHERE id = $1", [run.id, page.length]);
  }

  /** Separates edits we missed from writes of ours that never arrived. */
  private async explain(side: Side, found: Difference[]): Promise<void> {
    const { pool, config } = this.o;
    const ids = [...new Set(found.map((d) => d.recordId))];
    const [outbox, sent, held, seen] = await Promise.all([
      pool.query<{ record_id: string; waiting: string[]; failed: string[] }>(
        `SELECT record_id, fields || sending AS waiting, ARRAY(SELECT jsonb_object_keys(failed)) AS failed
         FROM outbox WHERE side = $1 AND record_id = ANY ($2)`, [side, ids]),
      pool.query<{ record_id: string; field: string; result: string }>(
        `SELECT DISTINCT ON (record_id, field) record_id, field, result
         FROM sent_write, jsonb_object_keys(values) AS field WHERE side = $1 AND record_id = ANY ($2)
         ORDER BY record_id, field, sent_at DESC, id DESC`, [side, ids]),
      pool.query<{ record_id: string }>(
        `SELECT record_id FROM review_item
         WHERE kind = 'unknown_status' AND status = 'open' AND source = $1 AND record_id = ANY ($2)`, [side, ids]),
      // The last value we know this side had: one it told us, or one we saved there.
      pool.query<{ record_id: string; field: string; value: Value }>(
        `SELECT DISTINCT ON (record_id, field) record_id, field, value FROM (
           SELECT record_id, field, new_value AS value, occurred_at AS at FROM change_log
           WHERE source = $1 AND record_id = ANY ($2)
           UNION ALL
           SELECT record_id, field, values -> field, sent_at FROM sent_write, jsonb_object_keys(values) AS field
           WHERE side = $1 AND record_id = ANY ($2) AND result = 'saved'
           UNION ALL
           -- Older history is deleted. Then it is the value our first change since replaced.
           (SELECT DISTINCT ON (record_id, field) record_id, field, old_value, '-infinity'::timestamptz FROM change_log
            WHERE source <> $1 AND outcome = 'applied' AND record_id = ANY ($2) ORDER BY record_id, field, id)
         ) AS known
         ORDER BY record_id, field, at DESC`, [side, ids]),
    ]);
    const outboxById = new Map(outbox.rows.map((r) => [r.record_id, r]));
    const lastResult = new Map(sent.rows.map((r) => [`${r.record_id} ${r.field}`, r.result]));
    const lastSeen = new Map(seen.rows.map((r) => [`${r.record_id} ${r.field}`, r.value]));
    const heldIds = new Set(held.rows.map((r) => r.record_id));

    for (const d of found) {
      if (d.field === "*") continue;
      const row = outboxById.get(d.recordId);
      const result = lastResult.get(`${d.recordId} ${d.field}`);
      if (row?.waiting.includes(d.field)) {
        // Our change is on its way. If this side also moved on by itself, we missed an edit.
        const known = lastSeen.get(`${d.recordId} ${d.field}`);
        d.cause = known !== undefined && known !== d.actual ? "missed" : "pending";
      } else if (row?.failed.includes(d.field) || (result !== undefined && result !== "saved")) d.cause = "unsent";
      else if (d.field === "status" && !config.customerStatuses.has(String(d.actual)) && heldIds.has(d.recordId)) {
        d.cause = "held";
      }
    }
  }

  /** Only reported, because an export that was cut short looks the same. */
  private async findMissing(
    run: Run, side: Side, type: RecordType, page: ListedRecord[], after: string, last: string | undefined, startedAt: Date,
  ) {
    await this.o.pool.query(
      `INSERT INTO comparison_difference (run_id, side, record_type, record_id, field, cause)
       SELECT $1, $2, record_type, record_id, '*', 'missing' FROM sync_record r
       WHERE record_type = $3 AND record_id COLLATE "C" > $4 AND ($5::text IS NULL OR record_id COLLATE "C" <= $5)
         AND NOT (record_id = ANY ($6)) AND created_at < $7
         AND NOT coalesce((fields -> 'deleted' ->> 'value')::boolean, false)
         AND NOT EXISTS (SELECT 1 FROM outbox o WHERE o.record_id = r.record_id AND o.side = $2)
       ORDER BY record_id COLLATE "C" LIMIT ${PAGE_SIZE}`,
      [run.id, side, type, after, last ?? null, page.map((r) => r.recordId), startedAt],
    );
  }

  /** Missed edits go through the engine as events. Unsent writes go back in the outbox. */
  private async repair(run: Run): Promise<void> {
    const { pool, engine, queues, config } = this.o;
    await pool.query(
      `UPDATE comparison_difference SET action = 'none'
       WHERE run_id = $1 AND cause NOT IN ('missed', 'conflict', 'unsent')`, [run.id]);
    for (;;) {
      this.checkTime(run);
      const { rows } = await pool.query<{
        ids: string[]; side: Side; record_type: RecordType; record_id: string; unsent: boolean; actual: Values; modified_at: Date;
      }>(
        `SELECT array_agg(id) AS ids, side, record_type, record_id, cause = 'unsent' AS unsent,
           jsonb_object_agg(field, actual) AS actual, max(modified_at) AS modified_at
         FROM comparison_difference WHERE run_id = $1 AND action IS NULL
         GROUP BY side, record_type, record_id, cause = 'unsent' ORDER BY min(id) LIMIT ${ACTION_BATCH}`,
        [run.id],
      );
      if (!rows.length) return;

      for (const side of SIDES) {
        const events = rows.filter((r) => r.side === side && !r.unsent).map((r): ChangeEvent => ({
          source: side,
          // The same difference always gives the same ID, so a second run changes nothing.
          eventId: `compare:${r.modified_at.toISOString()}`,
          recordId: r.record_id,
          recordType: r.record_type,
          // A best guess: we know when the record changed, not when this field did.
          occurredAt: new Date(Math.min(r.modified_at.getTime(), config.now().getTime())),
          actor: "comparison",
          changes: "*" in r.actual ? (r.actual["*"] as unknown as Values) : r.actual,
        }));
        // Straight through the engine, so everything is decided once the run is finished.
        for (let i = 0; i < events.length; i += PARALLEL) {
          await Promise.all(events.slice(i, i + PARALLEL).map(async (event) => {
            await processWhenFree(engine, event).catch(async (error) => {
              if (isDatabaseDown(error)) throw error;
              await queues[side].send([event]);
            });
          }));
        }
      }
      await inTransaction(pool, async (tx) => {
        for (const r of rows.filter((row) => row.unsent)) {
          await markPending(tx, config, r.side, { recordId: r.record_id, recordType: r.record_type }, Object.keys(r.actual));
        }
        await tx.query(
          `UPDATE comparison_difference SET action = CASE cause WHEN 'unsent' THEN 'sent_again' ELSE 'repaired' END
           WHERE id = ANY ($1)`, [rows.flatMap((r) => r.ids)]);
      });
    }
  }

  private async report(run: Run): Promise<void> {
    const { rows } = await this.o.pool.query<{ cause: Cause; records: number }>(
      `SELECT cause, count(DISTINCT record_id)::int AS records FROM comparison_difference
       WHERE run_id = $1 GROUP BY cause ORDER BY cause`, [run.id]);
    const summary = Object.fromEntries(rows.map((r) => [r.cause, r.records]));
    console.log(JSON.stringify({ comparison: run.kind, run: run.id, records: summary }));
    if (summary.conflict || summary.unknown_record || summary.missing) {
      this.o.config.alert("Comparison found records to look at", { run: run.id, ...summary });
    }
  }
}
