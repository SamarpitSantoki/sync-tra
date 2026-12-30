import type { Side } from "./fields.js";

export interface SyncConfig {
  /** The login our writers use on each side, in lower case. */
  syncUsers: Record<Side, string>;
  /** Statuses both sides know. Anything else is held, never guessed. */
  customerStatuses: ReadonlySet<string>;
  /** How long edits collect before they are sent. */
  sendWindow: Record<Side, { waitMs: number; jitterMs: number }>;
  now: () => Date;
  alert: (message: string, details: Record<string, unknown>) => void;
}

export const defaultSendWindow: SyncConfig["sendWindow"] = {
  salesforce: { waitMs: 12_000, jitterMs: 3_000 },
  portal: { waitMs: 2_000, jitterMs: 0 },
};
