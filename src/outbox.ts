import { randomUUID } from "node:crypto";
import { startCatchUp } from "./comparison.js";
import type { SyncConfig } from "./config.js";
import { OutageError, RateLimitedError, type Connector, type RecordWrite, type WriteResult } from "./connector.js";
import { inTransaction, type Client, type Pool } from "./db.js";
import type { RecordType, Side, Value, Values } from "./fields.js";

const BATCH_SIZE = 200;
/** Connectors must time out well before this, or a slow request could land after a newer one. */
const LOCK_MS = 60_000;
const OUTAGE_CHECK_MS = 30_000;
/** Send anyway if a catch-up takes longer than this. */
const MAX_CATCH_UP_MS = 15 * 60_000;
const TOO_FAST_WAIT_MS = 2_000;
const FIRST_RETRY_MS = 30_000;
const MAX_RETRY_MS = 3_600_000;
export const MAX_ATTEMPTS = 10;

const later = (from: Date, ms: number) => new Date(from.getTime() + ms);

/**
 * Adds fields to the record's outbox row. Later edits join a row that is already
 * waiting. A new edit also gives failed fields another try, since it may be the fix.
 */
export async function markPending(
  tx: Client,
  config: SyncConfig,
  side: Side,
  record: { recordId: string; recordType: RecordType },
  fields: string[],
): Promise<void> {
  await tx.query(
    `INSERT INTO outbox AS o (record_id, side, record_type, fields, due_at, waiting_since)
     VALUES ($1, $2, $3, $4, $5, $6)
     ON CONFLICT (record_id, side) DO UPDATE SET
       fields = ARRAY(SELECT DISTINCT unnest(
         o.fields || excluded.fields || ARRAY(SELECT jsonb_object_keys(o.failed)))),
       failed = '{}',
       waiting_since = CASE WHEN cardinality(o.fields || o.sending) > 0
                            THEN o.waiting_since ELSE excluded.waiting_since END,
       due_at = CASE WHEN cardinality(o.fields) > 0 AND o.attempts = 0
                     THEN o.due_at ELSE excluded.due_at END,
       attempts = 0`,
    [record.recordId, side, record.recordType, fields,
      later(config.now(), config.sendWaitMs[side]), config.now()],
  );
}

interface Claim {
  id: string;
  type: RecordType;
  writes: RecordWrite[];
}

/** Sends one side's outbox. Several can run at the same time. */
export class OutboxWriter {
  constructor(
    private readonly pool: Pool,
    private readonly connector: Connector,
    private readonly config: SyncConfig,
  ) {}

  /** Sends one batch and returns how many records were in it. Zero means nothing is due. */
  async sendBatch(): Promise<number> {
    if (await this.isPaused()) return 0;
    const claim = await this.claim();
    if (!claim) return 0;

    let results: WriteResult[];
    try {
      results = await this.connector.writeBatch(claim.type, claim.writes);
    } catch (error) {
      await this.requestFailed(claim, error as Error);
      return claim.writes.length;
    }
    await this.settle(claim, results);
    return claim.writes.length;
  }

  /**
   * After an outage nothing is sent until the system answers again and a catch-up has read
   * what changed there. Otherwise a waiting change could replace a newer edit we missed.
   */
  private async isPaused(): Promise<boolean> {
    const { pool, connector: { side }, config } = this;
    const now = config.now();
    const { rows } = await pool.query<{ down_since: Date; back_at: Date | null; caught_up: boolean }>(
      `SELECT down_since, back_at, back_at IS NOT NULL AND (r.id IS NULL OR r.finished_at IS NOT NULL) AS caught_up
       FROM side_outage o LEFT JOIN comparison_run r ON r.id = o.catch_up_id WHERE side = $1`, [side]);
    const outage = rows[0];
    if (!outage) return false;

    if (outage.back_at) {
      const tookTooLong = now.getTime() - outage.back_at.getTime() > MAX_CATCH_UP_MS;
      if (!outage.caught_up && !tookTooLong) return true;
      const { rowCount } = await pool.query("DELETE FROM side_outage WHERE side = $1 AND back_at IS NOT NULL", [side]);
      if (rowCount) {
        await this.connector.startSlowly?.();
        config.alert("System is back, sending waiting changes", { side, caughtUp: outage.caught_up });
      }
      return false;
    }

    // One worker checks, with one small request.
    const { rowCount } = await pool.query(
      "UPDATE side_outage SET next_check_at = $2 WHERE side = $1 AND next_check_at <= $3 AND back_at IS NULL",
      [side, later(now, config.outageCheckMs ?? OUTAGE_CHECK_MS), now]);
    if (!rowCount) return true;
    try {
      await this.connector.listRecords("customer", { after: "", limit: 1 });
    } catch (error) {
      if (error instanceof OutageError) return true;
      throw error;
    }
    const catchUpId = await startCatchUp(pool, outage.down_since, now, `${side} was down`);
    await pool.query("UPDATE side_outage SET back_at = $2, catch_up_id = $3 WHERE side = $1", [side, now, catchUpId]);
    return true;
  }

  /** Takes due records, customers before contacts, and saves the values we are about to send. */
  private claim(): Promise<Claim | null> {
    const now = this.config.now();
    const side = this.connector.side;
    return inTransaction(this.pool, async (tx) => {
      const ready = `side = $1 AND due_at <= $2 AND (locked_until IS NULL OR locked_until < $2)
                     AND cardinality(fields || sending) > 0`;
      const { rows } = await tx.query<{ record_id: string; record_type: RecordType; fields: string[] }>(
        `SELECT record_id, record_type, fields || sending AS fields FROM outbox
         WHERE ${ready} AND record_type = (SELECT record_type FROM outbox WHERE ${ready} ORDER BY record_type DESC LIMIT 1)
         ORDER BY due_at LIMIT ${this.config.batchSize?.[side] ?? BATCH_SIZE} FOR UPDATE SKIP LOCKED`,
        [side, now],
      );
      if (!rows.length) return null;

      const ids = rows.map((r) => r.record_id);
      const states = await tx.query<{ record_id: string; fields: Record<string, { value: Value }> }>(
        "SELECT record_id, fields FROM sync_record WHERE record_id = ANY ($1)",
        [ids],
      );
      const stateById = new Map(states.rows.map((r) => [r.record_id, r.fields]));

      const claimId = randomUUID();
      const writes = rows.map((row) => {
        const values: Values = {};
        for (const field of row.fields) values[field] = stateById.get(row.record_id)![field]!.value;
        return { recordId: row.record_id, values };
      });
      await tx.query(
        `UPDATE outbox SET sending = ARRAY(SELECT DISTINCT unnest(fields || sending)),
           fields = '{}', claim_id = $3, locked_until = $4
         WHERE side = $1 AND record_id = ANY ($2)`,
        [side, ids, claimId, later(now, LOCK_MS)],
      );
      await tx.query(
        `INSERT INTO sent_write (record_id, side, claim_id, values, sent_at)
         SELECT record_id, $1, $2, values, $3
         FROM jsonb_to_recordset($4) AS w (record_id text, values jsonb)`,
        [side, claimId, now, JSON.stringify(writes.map((w) => ({ record_id: w.recordId, values: w.values })))],
      );
      return { id: claimId, type: rows[0]!.record_type, writes };
    });
  }

  /** The request itself failed, so we do not know which records were saved. */
  private async requestFailed(claim: Claim, error: Error): Promise<void> {
    if (error instanceof OutageError) {
      const { side } = this.connector;
      const now = this.config.now();
      const isTooFast = error instanceof RateLimitedError;
      if (!isTooFast) {
        const { rowCount } = await this.pool.query(
          "INSERT INTO side_outage (side, down_since, next_check_at) VALUES ($1, $2, $3) ON CONFLICT DO NOTHING",
          [side, now, later(now, this.config.outageCheckMs ?? OUTAGE_CHECK_MS)]);
        if (rowCount) this.config.alert("System is down, changes are waiting", { side });
      }
      await this.pool.query(
        `UPDATE outbox SET fields = ARRAY(SELECT DISTINCT unnest(fields || sending)), sending = '{}',
           claim_id = NULL, locked_until = NULL, last_error = $2, due_at = $3
         WHERE claim_id = $1`,
        [claim.id, error.message, later(now, isTooFast ? TOO_FAST_WAIT_MS : 0)],
      );
      return;
    }
    await inTransaction(this.pool, async (tx) => {
      for (const { recordId } of claim.writes) await this.retryLater(tx, claim, recordId, error.message);
    });
  }

  private async settle(claim: Claim, results: WriteResult[]): Promise<void> {
    const resultById = new Map(results.map((r) => [r.recordId, r]));
    const refused: Record<string, unknown>[] = [];

    await inTransaction(this.pool, async (tx) => {
      const saved = results.filter((r) => r.ok).map((r) => r.recordId);
      await tx.query(
        `UPDATE outbox SET sending = '{}', claim_id = NULL, locked_until = NULL, attempts = 0, last_error = NULL
         WHERE claim_id = $1 AND record_id = ANY ($2)`,
        [claim.id, saved],
      );
      await tx.query(
        `DELETE FROM outbox WHERE side = $1 AND record_id = ANY ($2)
           AND cardinality(fields || sending) = 0 AND failed = '{}'`,
        [this.connector.side, saved],
      );
      await tx.query("UPDATE sent_write SET result = 'saved' WHERE claim_id = $1 AND record_id = ANY ($2)", [
        claim.id, saved,
      ]);

      for (const { recordId, values } of claim.writes) {
        const result = resultById.get(recordId) ?? { ok: false as const, error: "No result returned" };
        if (result.ok) continue;
        if ("field" in result && result.field !== undefined && result.field in values) {
          // Keep the refused field aside and send the others without it.
          await tx.query(
            `UPDATE outbox SET
               fields = ARRAY(SELECT DISTINCT f FROM unnest(fields || array_remove(sending, $3)) AS f),
               failed = failed || jsonb_build_object($3::text, $4::text),
               sending = '{}', claim_id = NULL, locked_until = NULL, last_error = $4, due_at = $5
             WHERE claim_id = $1 AND record_id = $2`,
            [claim.id, recordId, result.field, result.error, this.config.now()],
          );
          refused.push({ side: this.connector.side, recordId, field: result.field, error: result.error });
        } else {
          await this.retryLater(tx, claim, recordId, result.error);
        }
        await tx.query("UPDATE sent_write SET result = 'refused' WHERE claim_id = $1 AND record_id = $2", [
          claim.id, recordId,
        ]);
      }
    });
    for (const details of refused) this.config.alert("Field refused", details);
  }

  /** Waits 30 seconds, then doubles up to an hour. After 10 attempts it needs a person. */
  private async retryLater(tx: Client, claim: Claim, recordId: string, error: string): Promise<void> {
    const { rows } = await tx.query<{ attempts: number }>(
      `UPDATE outbox SET attempts = attempts + 1, last_error = $3,
         fields = ARRAY(SELECT DISTINCT unnest(fields || sending)),
         sending = '{}', claim_id = NULL, locked_until = NULL
       WHERE claim_id = $1 AND record_id = $2 RETURNING attempts`,
      [claim.id, recordId, error],
    );
    const attempts = rows[0]?.attempts;
    if (attempts === undefined) return; // Our lock expired and another worker took over.

    if (attempts >= MAX_ATTEMPTS) {
      await tx.query(
        `UPDATE outbox SET fields = '{}', failed = failed ||
           (SELECT jsonb_object_agg(f, $3::text) FROM unnest(fields) AS f)
         WHERE record_id = $1 AND side = $2`,
        [recordId, this.connector.side, error],
      );
      this.config.alert("Gave up after repeated failures", { side: this.connector.side, recordId, error });
      return;
    }
    const wait = Math.min(FIRST_RETRY_MS * 2 ** (attempts - 1), MAX_RETRY_MS);
    await tx.query("UPDATE outbox SET due_at = $3 WHERE record_id = $1 AND side = $2", [
      recordId, this.connector.side, later(this.config.now(), wait * (1 + Math.random() * 0.1)),
    ]);
  }
}
