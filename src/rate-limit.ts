import { setTimeout as sleep } from "node:timers/promises";
import { RateLimitedError, type Connector } from "./connector.js";
import type { Pool } from "./db.js";

/** Slots are 5% further apart than the cap needs, so small delays never add up to one too many. */
const MARGIN = 1.05;
const MAX_LATE_MS = 40;
const CLIMB_SECONDS = 60;
/** Claimed records are locked for 60 seconds, so do not wait long with them in hand. */
const MAX_WRITE_WAIT_MS = 20_000;

/**
 * Enforces a number of requests per second across every worker. Each request gets its own
 * slot in Postgres, evenly spaced, so the cap holds in every one-second stretch and after
 * a restart. Works for any cap, also below one a second.
 */
export class RateLimiter {
  constructor(private readonly pool: Pool, private readonly name: string, private readonly perSecond: number) {
    if (!(perSecond > 0)) throw new Error("The rate limit must be above zero");
  }

  /** Waits for this request's turn. Throws if the turn is further away than `maxWaitMs`. */
  async take(maxWaitMs = Infinity): Promise<void> {
    for (let attempt = 1; ; attempt++) {
      const { rows } = await this.pool.query<{ wait: number }>(
        `INSERT INTO rate_limit AS r (name, last_slot) VALUES ($1, clock_timestamp())
         ON CONFLICT (name) DO UPDATE SET last_slot = GREATEST(clock_timestamp(),
           r.last_slot + make_interval(secs => ${MARGIN} / LEAST($2::float8, coalesce(
             r.slowed_rate + $2 * extract(epoch FROM clock_timestamp() - r.slowed_at) / ${CLIMB_SECONDS}, $2))))
         RETURNING (extract(epoch FROM last_slot - clock_timestamp()) * 1000)::float8 AS wait`,
        [this.name, this.perSecond],
      );
      const received = Date.now();
      const wait = Math.max(0, rows[0]!.wait);
      if (wait > maxWaitMs) throw new RateLimitedError("Too many requests are waiting");
      if (wait) await sleep(Math.ceil(wait));
      // Too late means the slot after ours may be about to start, so take a new one.
      if (Date.now() - received - wait <= MAX_LATE_MS || attempt >= 5) return;
    }
  }

  /** Drops to a part of the cap, then climbs back over a minute. */
  async slowDown(part: number): Promise<void> {
    const slowest = Math.min(1, this.perSecond);
    await this.pool.query(
      `UPDATE rate_limit SET slowed_at = clock_timestamp(), slowed_rate = GREATEST($3::float8, $4 * LEAST($2::float8, coalesce(
         slowed_rate + $2 * extract(epoch FROM clock_timestamp() - slowed_at) / ${CLIMB_SECONDS}, $2)))
       WHERE name = $1 AND (slowed_at IS NULL OR slowed_at < clock_timestamp() - interval '1 second')`,
      [this.name, this.perSecond, slowest, part],
    );
  }
}

/** Comparison jobs may use a quarter of the cap, so live edits always have room. */
export function rateLimited(connector: Connector, pool: Pool, perSecond: number): Connector {
  const all = new RateLimiter(pool, connector.side, perSecond);
  const jobs = new RateLimiter(pool, `${connector.side}-jobs`, Math.max(perSecond / 4, Math.min(perSecond, 1)));
  const run = async <T>(call: () => Promise<T>, maxWaitMs?: number): Promise<T> => {
    await all.take(maxWaitMs);
    try {
      return await call();
    } catch (error) {
      if (error instanceof RateLimitedError) await all.slowDown(0.5);
      throw error;
    }
  };
  return {
    side: connector.side,
    getRecord: (type, id) => run(() => connector.getRecord(type, id)),
    writeBatch: (type, writes) => run(() => connector.writeBatch(type, writes), MAX_WRITE_WAIT_MS),
    listRecords: async (type, options) => {
      await jobs.take();
      return run(() => connector.listRecords(type, options));
    },
    startSlowly: () => all.slowDown(0.25),
  };
}
