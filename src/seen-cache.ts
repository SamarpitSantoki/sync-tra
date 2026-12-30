import { createClient } from "redis";
import type { ChangeEvent } from "./events.js";

const DAY_SECONDS = 24 * 3600;
const key = (e: ChangeEvent) => `seen:${e.source}:${e.recordId}:${e.eventId}`;

export type Redis = ReturnType<typeof connectRedis>;

/** Fails fast while Redis is away and reconnects by itself. */
export function connectRedis(url: string) {
  const redis = createClient({ url, disableOfflineQueue: true, commandOptions: { timeout: 500 } });
  let warned = false;
  redis.on("error", (error: Error) => {
    if (!warned) console.warn("Redis is unavailable, carrying on without it:", error.message);
    warned = true;
  });
  redis.on("ready", () => void (warned = false));
  void redis.connect().catch(() => {});
  return redis;
}

/** A quick duplicate check. Postgres makes the real decision, so every failure here is ignored. */
export class SeenCache {
  constructor(private readonly redis: Redis) {}

  async has(event: ChangeEvent): Promise<boolean> {
    return this.redis.exists(key(event)).then((n) => n === 1, () => false);
  }

  /** Call only after the event is committed, or a crash in between would lose it. */
  async add(event: ChangeEvent): Promise<void> {
    await this.redis.set(key(event), "1", { expiration: { type: "EX", value: DAY_SECONDS } }).catch(() => {});
  }
}
