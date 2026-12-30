import { createHash } from "node:crypto";
import { z } from "zod";
import { cleanValues, type RecordType, type Side, type Values } from "./fields.js";

export interface ChangeEvent {
  source: Side;
  eventId: string;
  recordId: string;
  recordType: RecordType;
  occurredAt: Date;
  actor: string;
  /** Synced fields that changed, plus `deleted` for a delete or restore. */
  changes: Values;
}

const MAX_CLOCK_LEAD_MS = 5 * 60_000;
const id = z.string().min(1).max(128);

const common = {
  recordId: id,
  objectType: z.enum(["Customer", "Contact"]),
  occurredAt: z.iso.datetime({ offset: true }),
  operation: z.enum(["create", "update", "delete", "restore"]).default("update"),
  changedFields: z.record(z.string(), z.unknown()).default({}),
};
const salesforcePayload = z.object({ ...common, eventId: id, changedBy: z.string().min(1) });
const portalPayload = z.object({ ...common, eventId: id.optional(), editedBy: z.string().min(1) });

/** Turns either side's payload into one internal event. Throws if it is not valid. */
export function parseEvent(source: Side, payload: unknown, now = new Date()): ChangeEvent {
  const { actor, eventId, ...body } =
    source === "salesforce"
      ? (({ changedBy, ...rest }) => ({ ...rest, actor: changedBy }))(salesforcePayload.parse(payload))
      : (({ editedBy, ...rest }) => ({ ...rest, actor: editedBy }))(portalPayload.parse(payload));

  const occurredAt = new Date(body.occurredAt);
  if (occurredAt.getTime() > now.getTime() + MAX_CLOCK_LEAD_MS) {
    throw new Error(`occurredAt ${body.occurredAt} is too far in the future`);
  }

  const recordType: RecordType = body.objectType === "Customer" ? "customer" : "contact";
  const changes = cleanValues(recordType, body.changedFields);
  if (body.operation === "delete") changes.deleted = true;
  if (body.operation === "restore") changes.deleted = false;

  return {
    source,
    // Without an ID from the portal, a resend of the same edit still gets the same ID.
    eventId: eventId ?? fingerprint([body.recordId, body.occurredAt, actor, changes]),
    recordId: body.recordId,
    recordType,
    occurredAt,
    actor: actor.trim().toLowerCase(),
    changes,
  };
}

const fingerprint = (parts: unknown[]) =>
  `auto_${createHash("sha256").update(JSON.stringify(parts)).digest("hex").slice(0, 40)}`;
