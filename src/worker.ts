import { setTimeout as sleep } from "node:timers/promises";
import type { Comparison } from "./comparison.js";
import type { SyncConfig } from "./config.js";
import { OutageError } from "./connector.js";
import { isDatabaseDown, type Pool } from "./db.js";
import { RecordBusyError, type SyncEngine } from "./engine.js";
import type { Side } from "./fields.js";
import { checkSilence, type BusinessHours } from "./health.js";
import type { OutboxWriter } from "./outbox.js";
import { parseQueuedEvent, type Queue, type QueueMessage } from "./queue.js";
import { addFailedEvent } from "./review.js";
import type { SeenCache } from "./seen-cache.js";

/**
 * A stopping worker waits for its open read. Cutting it off would let SQS hand an event
 * to nobody and hide it for a minute, so this is also how long a shutdown can take.
 */
const LONG_POLL_SECONDS = 5;
const OUTBOX_CHECK_MS = 200;
const BUSY_TRIES = 40;
const MAX_RETRY_SECONDS = 15 * 60;

export interface WorkerOptions {
  pool: Pool;
  engine: SyncEngine;
  seen: SeenCache;
  queues: Record<Side, Queue>;
  deadLetters: Record<Side, Queue>;
  writers: Record<Side, OutboxWriter>;
  config: SyncConfig;
  comparison: Comparison;
  businessHours: BusinessHours;
  pollersPerQueue: number;
  /** Shorter in tests. */
  longPollSeconds?: number;
  databaseCheckMs?: number;
  comparisonCheckMs?: number;
}

/** Runs the background loops: reading queues, sending the outbox, dead letters and the silence check. */
export class Worker {
  private readonly stopping = new AbortController();
  private loops: Promise<void>[] = [];
  private databaseBack: Promise<void> | null = null;

  constructor(private readonly o: WorkerOptions) {}

  start(): void {
    for (const side of ["salesforce", "portal"] as const) {
      for (let i = 0; i < this.o.pollersPerQueue; i++) {
        this.loop(`${side} queue`, () => this.readQueue(side));
      }
      this.loop(`${side} writer`, async () => {
        if (!(await this.o.writers[side].sendBatch())) await this.pause(OUTBOX_CHECK_MS);
      });
      this.loop(`${side} dead letters`, () => this.readDeadLetters(side));
    }
    this.loop("comparison", async () => {
      await this.o.comparison.scheduleNightly();
      if (!(await this.o.comparison.runNext())) await this.pause(this.o.comparisonCheckMs ?? 10_000);
    });
    this.loop("silence check", async () => {
      await checkSilence(this.o.pool, this.o.config, this.o.businessHours);
      await this.pause(60_000);
    });
  }

  /** A comparison that is cut off starts again on the next worker. */
  get isStopping(): boolean {
    return this.stopped;
  }

  /** Finishes the work in hand, then stops. */
  async stop(): Promise<void> {
    this.stopping.abort();
    await Promise.all(this.loops);
  }

  private get stopped() {
    return this.stopping.signal.aborted;
  }

  /** Repeats a step until we stop. Nothing runs while the database is down. */
  private loop(name: string, step: () => Promise<void>): void {
    this.loops.push((async () => {
      while (!this.stopped) {
        try {
          if (this.databaseBack) await this.databaseBack;
          else await step();
        } catch (error) {
          if (this.stopped) return;
          if (isDatabaseDown(error)) {
            this.pauseForDatabase();
          } else {
            console.error(`${name} failed:`, error);
            await this.pause(2_000);
          }
        }
      }
    })());
  }

  private pause = (ms: number) => sleep(ms, undefined, { signal: this.stopping.signal }).catch(() => {});

  /** Leaves events in SQS until the database is back, so they do not use up their retries. */
  private pauseForDatabase(): void {
    this.databaseBack ??= (async () => {
      this.o.config.alert("Database is down, queues are paused", {});
      while (!this.stopped) {
        await this.pause(this.o.databaseCheckMs ?? 5_000);
        if (await this.o.pool.query("SELECT 1").then(() => true, () => false)) break;
      }
      this.databaseBack = null;
      if (!this.stopped) this.o.config.alert("Database is back, queues are running", {});
    })();
  }

  private async readQueue(side: Side): Promise<void> {
    const queue = this.o.queues[side];
    const messages = await queue.receive(this.o.longPollSeconds ?? LONG_POLL_SECONDS);
    const results = await Promise.allSettled(messages.map((m) => this.handle(queue, m)));
    for (const result of results) if (result.status === "rejected") throw result.reason;
  }

  private async handle(queue: Queue, message: QueueMessage): Promise<void> {
    try {
      const event = parseQueuedEvent(message.body);
      if (!(await this.o.seen.has(event))) {
        await this.processWhenFree(event);
        await this.o.seen.add(event);
      }
    } catch (error) {
      if (isDatabaseDown(error)) {
        await queue.retryIn(message, 30);
        throw error;
      }
      if (error instanceof OutageError) {
        // A fresh copy, so a long outage does not use up the event's retries.
        await queue.send([parseQueuedEvent(message.body)], 60);
        await queue.remove(message);
        return;
      }
      console.error(`Event failed on delivery ${message.deliveries} from ${queue.name}:`, error);
      await queue.retryIn(message, Math.min(30 * 2 ** (message.deliveries - 1), MAX_RETRY_SECONDS));
      return;
    }
    await queue.remove(message);
  }

  /** Locks last milliseconds, so waiting here is cheaper than another trip through SQS. */
  private async processWhenFree(event: ReturnType<typeof parseQueuedEvent>): Promise<void> {
    for (let attempt = 1; ; attempt++) {
      try {
        await this.o.engine.process(event);
        return;
      } catch (error) {
        if (!(error instanceof RecordBusyError) || attempt >= BUSY_TRIES) throw error;
        await sleep(20 + Math.random() * 80);
      }
    }
  }

  private async readDeadLetters(side: Side): Promise<void> {
    const queue = this.o.deadLetters[side];
    for (const message of await queue.receive(this.o.longPollSeconds ?? LONG_POLL_SECONDS)) {
      await addFailedEvent(this.o.pool, side, message);
      await queue.remove(message);
      this.o.config.alert("Event needs review", { side, message: message.id });
    }
  }
}
