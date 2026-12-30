import type { RecordType, Side, Values } from "./fields.js";

export interface RecordWrite {
  recordId: string;
  values: Values;
}

export type WriteResult =
  | { recordId: string; ok: true }
  /** `field` is set when the other side says which field it refused. */
  | { recordId: string; ok: false; error: string; field?: string };

export interface ListedRecord {
  recordId: string;
  /** Every synced field, with null for empty ones. A field left out is not compared. */
  values: Record<string, unknown>;
  deleted: boolean;
  modifiedAt: Date;
}

export interface ListOptions {
  /** Return records after this ID, in plain character order (A before a). */
  after: string;
  limit: number;
  modifiedSince?: Date;
}

/** How the sync service talks to Salesforce or the portal. */
export interface Connector {
  readonly side: Side;
  getRecord(type: RecordType, recordId: string): Promise<Record<string, unknown> | null>;
  /** Creates or updates by recordId, so sending the same write twice is safe. */
  writeBatch(type: RecordType, writes: RecordWrite[]): Promise<WriteResult[]>;
  /** One page of records, deleted ones included. Fewer than `limit` means it was the last. */
  listRecords(type: RecordType, options: ListOptions): Promise<ListedRecord[]>;
  /** Called when the system comes back after an outage. */
  startSlowly?(): Promise<void>;
}

/** The whole system is unreachable. Does not count as a failed attempt. */
export class OutageError extends Error {}

/** The other side says we are too fast. Does not count as a failed attempt either. */
export class RateLimitedError extends OutageError {}
