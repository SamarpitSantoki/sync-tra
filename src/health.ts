import { requestCatchUp } from "./comparison.js";
import type { SyncConfig } from "./config.js";
import type { Pool } from "./db.js";
import type { Side } from "./fields.js";

const SILENCE_MS = 30 * 60_000;
const REPEAT_ALERT_MS = 60 * 60_000;
const SAVE_EVERY_MS = 10_000;
const GAP_MS = 2 * 60_000;

export interface BusinessHours {
  timeZone: string;
  startHour: number;
  endHour: number;
}

/** Remembers when we last heard from a side. Never blocks or fails a webhook. */
export function createHeardFrom(pool: Pool, now = () => new Date()): (side: Side) => void {
  const lastSaved: Partial<Record<Side, number>> = {};
  return (side) => {
    const at = now();
    if (at.getTime() - (lastSaved[side] ?? 0) < SAVE_EVERY_MS) return;
    lastSaved[side] = at.getTime();
    pool.query(
      `INSERT INTO side_health (side, last_seen_at) VALUES ($1, $2)
       ON CONFLICT (side) DO UPDATE SET last_seen_at = GREATEST(side_health.last_seen_at, excluded.last_seen_at)`,
      [side, at],
    ).catch((error: Error) => console.warn("Could not save when we last heard from", side, error.message));
  };
}

export function localTime(at: Date, timeZone: string): { weekday: string; hour: number; date: string } {
  const parts = new Intl.DateTimeFormat("en-GB", {
    timeZone, weekday: "short", hour: "2-digit", hourCycle: "h23", year: "numeric", month: "2-digit", day: "2-digit",
  }).formatToParts(at);
  const get = (type: string) => parts.find((p) => p.type === type)!.value;
  return { weekday: get("weekday"), hour: Number(get("hour")), date: `${get("year")}-${get("month")}-${get("day")}` };
}

export function isBusinessTime(at: Date, { timeZone, startHour, endHour }: BusinessHours): boolean {
  const { weekday, hour } = localTime(at, timeZone);
  return !["Sat", "Sun"].includes(weekday) && hour >= startHour && hour < endHour;
}

/** Alerts when a side has said nothing for 30 minutes, at most once an hour across all workers. */
export async function checkSilence(pool: Pool, config: Pick<SyncConfig, "now" | "alert">, hours: BusinessHours) {
  const now = config.now();
  // Start the clock for a side that has never sent anything.
  await pool.query(
    `INSERT INTO side_health (side, last_seen_at) VALUES ('salesforce', $1), ('portal', $1) ON CONFLICT DO NOTHING`,
    [now],
  );
  // Half an hour into the working day, so a quiet night does not count.
  if (!isBusinessTime(now, hours) || !isBusinessTime(new Date(now.getTime() - SILENCE_MS), hours)) return;
  const { rows } = await pool.query<{ side: Side; last_seen_at: Date }>(
    `UPDATE side_health SET last_alert_at = $1
     WHERE last_seen_at < $2 AND (last_alert_at IS NULL OR last_alert_at < $3)
     RETURNING side, last_seen_at`,
    [now, new Date(now.getTime() - SILENCE_MS), new Date(now.getTime() - REPEAT_ALERT_MS)],
  );
  for (const { side, last_seen_at } of rows) config.alert("No events received", { side, lastSeen: last_seen_at });
}

/**
 * Call every minute from the receiver, and once at startup. Records that webhooks can be
 * received and queued. After a gap it asks for a catch-up of whatever we may have missed.
 */
export async function beat(pool: Pool, canQueue: () => Promise<unknown>, now: Date, isStartup = false): Promise<void> {
  await canQueue();
  const { rows } = await pool.query<{ last_healthy_at: Date }>("SELECT last_healthy_at FROM receiver_health");
  const last = rows[0]?.last_healthy_at;
  // Ask first. If we stop in between, the next beat still sees the gap.
  if (last && (isStartup || now.getTime() - last.getTime() > GAP_MS)) {
    await requestCatchUp(pool, last, now, isStartup ? "Receiver started" : "Receiver could not queue events");
  }
  await pool.query(
    `INSERT INTO receiver_health (last_healthy_at) VALUES ($1)
     ON CONFLICT (id) DO UPDATE SET last_healthy_at = GREATEST(receiver_health.last_healthy_at, excluded.last_healthy_at)`,
    [now],
  );
}
