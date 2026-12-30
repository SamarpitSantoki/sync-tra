import { randomUUID } from "node:crypto";
import { OutageError, type Connector, type ListOptions, type ListedRecord, type RecordWrite, type WriteResult } from "../connector.js";
import { fieldNames, type RecordType, type Side, type Values } from "../fields.js";

interface StoredRecord {
  type: RecordType;
  values: Values;
  modifiedAt: Date;
}

/**
 * Stands in for Salesforce or the portal. People edit it, it accepts our writes, and
 * every change is put in `outgoing` in that side's real payload format, including
 * the ones we caused. Switches below simulate the ways it can go wrong.
 */
export class SystemStub implements Connector {
  readonly records = new Map<string, StoredRecord>();
  readonly outgoing: Record<string, unknown>[] = [];
  readonly requests: RecordWrite[][] = [];

  down = false;
  /** Changes are saved, but nobody is told. */
  muted = false;
  /** Save the next request but fail before replying. */
  loseNextReply = false;
  /** Return an error message to refuse a field. */
  refuse: (field: string, value: unknown) => string | undefined = () => undefined;
  /** Automation that runs after our writes, like a Salesforce flow. */
  automation: (values: Values) => Values = () => ({});

  constructor(
    readonly side: Side,
    private readonly syncUser: string,
    private readonly now: () => Date,
  ) {}

  /** A person creates or edits a record. */
  edit(type: RecordType, recordId: string, values: Values, user = `person@${this.side}.example`): void {
    this.save(type, recordId, values, user);
  }

  async getRecord(_type: RecordType, recordId: string) {
    if (this.down) throw new OutageError(`${this.side} is down`);
    return this.records.get(recordId)?.values ?? null;
  }

  async listRecords(type: RecordType, { after, limit, modifiedSince }: ListOptions): Promise<ListedRecord[]> {
    if (this.down) throw new OutageError(`${this.side} is down`);
    return [...this.records]
      .filter(([id, r]) => r.type === type && id > after && (!modifiedSince || r.modifiedAt >= modifiedSince))
      .sort(([a], [b]) => (a < b ? -1 : 1))
      .slice(0, limit)
      .map(([recordId, r]) => ({
        recordId,
        values: Object.fromEntries(fieldNames(type).map((field) => [field, r.values[field] ?? null])),
        deleted: r.values.deleted === true,
        modifiedAt: r.modifiedAt,
      }));
  }

  async writeBatch(type: RecordType, writes: RecordWrite[]): Promise<WriteResult[]> {
    if (this.down) throw new OutageError(`${this.side} is down`);
    this.requests.push(writes);

    const results = writes.map(({ recordId, values }): WriteResult => {
      for (const [field, value] of Object.entries(values)) {
        const error = this.refuse(field, value);
        if (error) return { recordId, ok: false, field, error };
      }
      this.save(type, recordId, values, this.syncUser);
      this.save(type, recordId, this.automation(this.records.get(recordId)!.values), this.syncUser);
      return { recordId, ok: true };
    });

    if (this.loseNextReply) {
      this.loseNextReply = false;
      throw new Error("Connection closed before the reply");
    }
    return results;
  }

  private save(type: RecordType, recordId: string, values: Values, user: string): void {
    const record = this.records.get(recordId) ?? { type, values: {}, modifiedAt: this.now() };
    this.records.set(recordId, record);

    const changed = Object.fromEntries(
      Object.entries(values).filter(([field, value]) => (record.values[field] ?? null) !== value),
    );
    Object.assign(record.values, changed);
    const { deleted, ...changedFields } = changed;
    if (!Object.keys(changed).length) return;
    record.modifiedAt = this.now();
    if (this.muted) return;

    this.outgoing.push({
      eventId: `${this.side}_${randomUUID()}`,
      recordId,
      objectType: type === "customer" ? "Customer" : "Contact",
      occurredAt: this.now().toISOString(),
      ...(deleted === undefined ? {} : { operation: deleted ? "delete" : "restore" }),
      [this.side === "salesforce" ? "changedBy" : "editedBy"]: user,
      changedFields,
    });
  }
}
