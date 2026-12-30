import type { Side } from "./fields.js";

export interface SyncConfig {
  /** The login our writers use on each side, in lower case. */
  syncUsers: Record<Side, string>;
  /** Statuses both sides know. Anything else is held, never guessed. */
  customerStatuses: ReadonlySet<string>;
  /**
   * Extra time for edits to collect before they are sent, normally zero. Edits that
   * arrive while a request is running still go out together in the next one.
   */
  sendWaitMs: Record<Side, number>;
  now: () => Date;
  alert: (message: string, details: Record<string, unknown>) => void;
}
