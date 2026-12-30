import { setTimeout as sleep } from "node:timers/promises";
import type { Redis } from "./seen-cache.js";
import type { Connector } from "./connector.js";

const SLOT_MS = 100;
/** 8 per 100 ms is 80 a second. Small slots mean no one-second stretch can exceed 88. */
const PER_SLOT = 8;
/** Without Redis we cannot see other workers, so each keeps to a small share. */
const ALONE_GAP_MS = 100;

/** One Salesforce request budget shared by every worker. */
export class RateLimiter {
  private nextAlone = 0;

  constructor(private readonly redis: Redis, private readonly name: string, private readonly perSlot = PER_SLOT) {}

  async take(): Promise<void> {
    for (;;) {
      const now = Date.now();
      const slot = Math.floor(now / SLOT_MS);
      const key = `rate:${this.name}:${slot}`;
      let used: number;
      try {
        const [count] = await this.redis.multi().incr(key).pExpire(key, 2_000).exec();
        used = Number(count);
      } catch {
        const start = Math.max(now, this.nextAlone);
        this.nextAlone = start + ALONE_GAP_MS;
        await sleep(start - now);
        return;
      }
      if (used <= this.perSlot) return;
      await sleep((slot + 1) * SLOT_MS - Date.now() + Math.random() * 20);
    }
  }
}

/** Comparison jobs also have their own small limit, so live edits always have room. */
export function rateLimited(connector: Connector, limiter: RateLimiter, jobLimiter: RateLimiter): Connector {
  return {
    side: connector.side,
    getRecord: async (type, id) => (await limiter.take(), connector.getRecord(type, id)),
    writeBatch: async (type, writes) => (await limiter.take(), connector.writeBatch(type, writes)),
    listRecords: async (type, options) => {
      await jobLimiter.take();
      await limiter.take();
      return connector.listRecords(type, options);
    },
  };
}
