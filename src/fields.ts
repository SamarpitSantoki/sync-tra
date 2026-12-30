export type Side = "salesforce" | "portal";
export type RecordType = "customer" | "contact";
export type Value = string | boolean | null;
export type Values = Record<string, Value>;

export const otherSide = (side: Side): Side => (side === "salesforce" ? "portal" : "salesforce");

const text = (v: string) => v.trim();
const lower = (v: string) => v.trim().toLowerCase();
const phone = (v: string) => v.trim().replace(/^00/, "+").replace(/(?!^\+)\D/g, "");

/** The only fields that sync, with the cleanup applied before comparing. */
const FIELDS: Record<RecordType, Record<string, (value: string) => string>> = {
  customer: { name: text, status: text, owner: lower },
  contact: { fullName: text, phone, email: lower, city: text, owner: lower, customerId: text },
};

export const fieldNames = (type: RecordType): string[] => Object.keys(FIELDS[type]);

/** A new record needs these before it can be created on the other side. */
export const REQUIRED: Record<RecordType, string[]> = {
  customer: ["name"],
  contact: ["fullName", "customerId"],
};

/** Keeps the synced fields only. An empty value becomes null; a missing one stays missing. */
export function cleanValues(type: RecordType, raw: Record<string, unknown>): Values {
  const clean: Values = {};
  for (const [field, tidy] of Object.entries(FIELDS[type])) {
    const value = raw[field];
    if (value === undefined) continue;
    if (value !== null && typeof value !== "string") throw new Error(`${field} must be text or null`);
    clean[field] = value === null ? null : tidy(value) || null;
  }
  return clean;
}
