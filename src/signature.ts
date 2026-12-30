import { createHmac, timingSafeEqual } from "node:crypto";

const MAX_AGE_MS = 5 * 60_000;

/** HMAC-SHA256 of "<timestamp>.<raw body>", in hex. The timestamp is in milliseconds. */
export const sign = (secret: string, timestamp: string, body: string | Buffer): string =>
  createHmac("sha256", secret).update(`${timestamp}.`).update(body).digest("hex");

/** Accepts any of the active secrets. Old timestamps are refused so requests cannot be replayed. */
export function isSigned(
  secrets: string[],
  headers: Record<string, unknown>,
  body: Buffer,
  now: Date,
): boolean {
  const timestamp = headers["x-sync-timestamp"];
  const signature = headers["x-sync-signature"];
  if (typeof timestamp !== "string" || typeof signature !== "string") return false;
  if (!/^\d+$/.test(timestamp) || Math.abs(now.getTime() - Number(timestamp)) > MAX_AGE_MS) return false;
  if (!/^[0-9a-f]{64}$/.test(signature)) return false;
  const given = Buffer.from(signature, "hex");
  return secrets.some((secret) => timingSafeEqual(given, Buffer.from(sign(secret, timestamp, body), "hex")));
}
