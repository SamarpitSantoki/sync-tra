import type { RecordType, Side, Values } from "./fields.js";

export interface RecordWrite {
  recordId: string;
  values: Values;
}

export type WriteResult =
  | { recordId: string; ok: true }
  /** `field` is set when the other side says which field it refused. */
  | { recordId: string; ok: false; error: string; field?: string };

/** How the sync service talks to Salesforce or the portal. */
export interface Connector {
  readonly side: Side;
  getRecord(type: RecordType, recordId: string): Promise<Record<string, unknown> | null>;
  /** Creates or updates by recordId, so sending the same write twice is safe. */
  writeBatch(type: RecordType, writes: RecordWrite[]): Promise<WriteResult[]>;
}

/** The whole system is unreachable. Does not count as a failed attempt. */
export class OutageError extends Error {}
