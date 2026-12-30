import { randomUUID } from "node:crypto";
import { createServer, connect, type Server, type Socket } from "node:net";
import { SQSClient } from "@aws-sdk/client-sqs";
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it } from "vitest";
import { Comparison, requestCatchUp } from "../src/comparison.js";
import { type SyncConfig } from "../src/config.js";
import { OutageError } from "../src/connector.js";
import { createPool, type Pool } from "../src/db.js";
import { SyncEngine } from "../src/engine.js";
import type { Side } from "../src/fields.js";
import { checkSilence, createHeardFrom, isBusinessTime } from "../src/health.js";
import { OutboxWriter } from "../src/outbox.js";
import { createQueueWithDeadLetters, deadLetterName, Queue } from "../src/queue.js";
import { RateLimiter } from "../src/rate-limit.js";
import { createReceiver } from "../src/receiver.js";
import { listOpen, retry } from "../src/review.js";
import { connectRedis, SeenCache, type Redis } from "../src/seen-cache.js";
import { sign } from "../src/signature.js";
import { SystemStub } from "../src/stubs/system-stub.js";
import { Worker } from "../src/worker.js";
import { openTestDatabase, postgresUrl } from "./database.js";

// Needs Postgres, Redis and LocalStack from docker-compose.yml.
const SYNC_USER = "sync@service.example";
const secrets = { salesforce: ["new", "old"], portal: ["portal"] };
const businessHours = { timeZone: "UTC", startHour: 9, endHour: 18 };
const now = () => new Date();
const sqs = new SQSClient({
  endpoint: process.env.AWS_ENDPOINT_URL ?? "http://localhost:4566",
  region: "us-east-1",
  credentials: { accessKeyId: "test", secretAccessKey: "test" },
});

let pool: Pool;
let redis: Redis;
let queues: Record<Side, Queue>;
let deadLetters: Record<Side, Queue>;
let alerts: string[];
let config: SyncConfig;
let stubs: Record<Side, SystemStub>;
let receiver: ReturnType<typeof createReceiver>;
let worker: Worker | undefined;

beforeAll(async () => {
  pool = await openTestDatabase("sync_infra_test");
  redis = connectRedis(process.env.REDIS_URL ?? "redis://localhost:6379");
});
afterAll(async () => {
  redis.destroy();
  await pool.end();
});
beforeEach(async () => {
  await pool.query("TRUNCATE sync_record, inbound_event, change_log, outbox, sent_write, review_item, side_health, comparison_run, comparison_difference, side_outage");
  const name = `test-${randomUUID()}`;
  const open = async (side: Side) => {
    await createQueueWithDeadLetters(sqs, `${name}-${side}`);
    return Queue.open(sqs, `${name}-${side}`);
  };
  queues = { salesforce: await open("salesforce"), portal: await open("portal") };
  deadLetters = {
    salesforce: await Queue.open(sqs, deadLetterName(queues.salesforce.name)),
    portal: await Queue.open(sqs, deadLetterName(queues.portal.name)),
  };
  alerts = [];
  config = {
    syncUsers: { salesforce: SYNC_USER, portal: SYNC_USER },
    customerStatuses: new Set(["active", "paused"]),
    sendWaitMs: { salesforce: 0, portal: 0 },
    now,
    alert: (message) => void alerts.push(message),
  };
  stubs = {
    salesforce: new SystemStub("salesforce", SYNC_USER, now),
    portal: new SystemStub("portal", SYNC_USER, now),
  };
  receiver = createReceiver({ secrets, queues, heardFrom: createHeardFrom(pool) });
});
afterEach(async () => {
  await worker?.stop();
  worker = undefined;
});

function startWorker(database = pool): void {
  const engine = new SyncEngine(database, stubs, config);
  worker = new Worker({
    pool: database,
    engine,
    seen: new SeenCache(redis),
    queues,
    deadLetters,
    writers: {
      salesforce: new OutboxWriter(database, stubs.salesforce, config),
      portal: new OutboxWriter(database, stubs.portal, config),
    },
    config,
    comparison: new Comparison({
      pool: database, connectors: stubs, engine, queues, config, nightlyRepair: false, nightlyHour: 2, timeZone: "UTC",
    }),
    comparisonCheckMs: 200,
    businessHours,
    pollersPerQueue: 2,
    longPollSeconds: 1,
    databaseCheckMs: 200,
  });
  worker.start();
}
function post(side: string, body: unknown, { secret = side === "portal" ? "portal" : "new", at = Date.now(), tamper = "" } = {}) {
  const text = JSON.stringify(body);
  return receiver.inject({
    method: "POST",
    url: `/webhooks/${side}`,
    headers: {
      "content-type": "application/json",
      "x-sync-timestamp": String(at),
      "x-sync-signature": sign(secret, String(at), text),
    },
    body: text + tamper,
  });
}
/** Delivers whatever the stub has waiting. */
const deliver = (side: Side) => post(side, stubs[side].outgoing.splice(0));
const eventually = (check: () => unknown) => expect.poll(check, { timeout: 15_000, interval: 50 });

describe("receiver", () => {
  it("only accepts fresh, correctly signed requests", async () => {
    const test = { type: "test" };
    expect((await post("salesforce", test)).statusCode).toBe(200);
    expect((await post("salesforce", test, { secret: "old" })).statusCode).toBe(200);
    expect((await post("salesforce", test, { secret: "wrong" })).statusCode).toBe(401);
    expect((await post("salesforce", test, { secret: "portal" })).statusCode).toBe(401);
    expect((await post("salesforce", test, { tamper: " " })).statusCode).toBe(401);
    expect((await post("salesforce", test, { at: Date.now() - 6 * 60_000 })).statusCode).toBe(401);
    expect((await receiver.inject({ method: "POST", url: "/webhooks/portal" })).statusCode).toBe(401);
    expect((await post("other", test)).statusCode).toBe(404);
  });

  it("queues the good events and names the bad ones", async () => {
    stubs.salesforce.edit("contact", "c1", { city: "Pune" });
    const response = await post("salesforce", [...stubs.salesforce.outgoing, { eventId: "bad" }]);
    expect(response.statusCode).toBe(202);
    expect(response.json()).toMatchObject({ accepted: 1, rejected: [{ index: 1, eventId: "bad" }] });
    expect(await queues.salesforce.receive(1)).toHaveLength(1);
  });

  it("asks the sender to retry when the queue is unavailable", async () => {
    const broken = { send: async () => { throw new Error("queue is down"); } };
    receiver = createReceiver({ secrets, queues: { salesforce: broken, portal: broken }, heardFrom: () => {} });
    stubs.portal.edit("contact", "c1", { city: "Pune" });
    expect((await deliver("portal")).statusCode).toBe(503);
  });
});

describe("worker", () => {
  it("syncs both ways from webhook to the other side, once per event", async () => {
    startWorker();
    stubs.salesforce.edit("contact", "c1", { fullName: "Asha Rao", customerId: "a1", city: "Pune" });
    const payloads = [...stubs.salesforce.outgoing];
    await deliver("salesforce");
    await post("salesforce", payloads);
    await eventually(() => stubs.portal.records.get("c1")?.values.city).toBe("Pune");
    stubs.portal.edit("contact", "c1", { city: "Noida" });
    await deliver("portal");
    await eventually(() => stubs.salesforce.records.get("c1")!.values.city).toBe("Noida");
    await eventually(async () => (await pool.query("SELECT 1 FROM outbox")).rowCount).toBe(0);
    const { rows } = await pool.query("SELECT count(*)::int AS n FROM inbound_event WHERE payload->>'actor' <> $1", [SYNC_USER]);
    expect(rows).toEqual([{ n: 2 }]);
  });

  it("waits when a new record cannot be read because its system is down", async () => {
    startWorker();
    stubs.salesforce.edit("contact", "c1", { fullName: "Asha", customerId: "a1" });
    stubs.salesforce.outgoing.length = 0;
    stubs.salesforce.edit("contact", "c1", { city: "Pune" });
    const read = stubs.salesforce.getRecord.bind(stubs.salesforce);
    let tried = false;
    stubs.salesforce.getRecord = async () => { tried = true; throw new OutageError("down"); };
    const send = queues.salesforce.send.bind(queues.salesforce);
    queues.salesforce.send = (events, delay) => send(events, delay && 1);
    await deliver("salesforce");
    await eventually(() => tried).toBe(true);
    stubs.salesforce.getRecord = read;
    await eventually(() => stubs.portal.records.get("c1")?.values).toEqual({ fullName: "Asha", customerId: "a1", city: "Pune" });
  });

  it("puts an unknown status up for review, and applies it when retried", async () => {
    startWorker();
    stubs.salesforce.edit("customer", "a1", { name: "Acme", status: "on ice" });
    await deliver("salesforce");
    await eventually(() => stubs.portal.records.get("a1")?.values.name).toBe("Acme");
    const [item, ...others] = await listOpen(pool);
    expect(others).toEqual([]);
    expect(item).toMatchObject({ kind: "unknown_status", record_id: "a1", reason: 'Unknown status "on ice"' });
    expect(alerts).toContain("Unknown status needs review");

    (config.customerStatuses as Set<string>).add("on ice");
    expect(await retry(pool, queues, item!.id)).toBe(true);
    expect(await retry(pool, queues, item!.id)).toBe(false);
    await eventually(() => stubs.portal.records.get("a1")!.values.status).toBe("on ice");
    expect(await listOpen(pool)).toEqual([]);
  });

  it("moves an event to the dead-letter queue after 10 deliveries, then to the review list", async () => {
    stubs.portal.edit("contact", "c1", { city: "Pune" });
    await deliver("portal");
    for (let i = 1; i <= 10; i++) {
      const [message] = await queues.portal.receive(2);
      expect(message?.deliveries).toBe(i);
      await queues.portal.retryIn(message!, 0);
    }
    expect(await queues.portal.receive(1)).toEqual([]);
    startWorker();
    await eventually(async () => (await listOpen(pool)).map((i) => [i.kind, i.record_id])).toEqual([["event_failed", "c1"]]);
    expect(alerts).toContain("Event needs review");
  });

  it("stops reading while the database is down and catches up afterwards", async () => {
    const link = await breakableLink();
    const linked = createPool(`postgres://postgres@localhost:${link.port}/sync_infra_test`);
    try {
      startWorker(linked);
      await eventually(async () => (await linked.query("SELECT 1")).rowCount).toBe(1);
      link.cut();
      await eventually(() => alerts).toContain("Database is down, queues are paused");
      await new Promise((resolve) => setTimeout(resolve, 1_200)); // Lets open polls finish.
      stubs.salesforce.edit("contact", "c1", { fullName: "Asha", customerId: "a1", city: "Pune" });
      expect((await deliver("salesforce")).statusCode).toBe(202);
      await new Promise((resolve) => setTimeout(resolve, 1_500));
      const [waiting] = await queues.salesforce.receive(1);
      expect(waiting?.deliveries).toBe(1); // Ours is the first read.
      await queues.salesforce.retryIn(waiting!, 0);
      await link.restore();
      await eventually(() => stubs.portal.records.get("c1")?.values.city).toBe("Pune");
      expect(alerts.filter((a) => a.startsWith("Database"))).toEqual([
        "Database is down, queues are paused", "Database is back, queues are running",
      ]);
    } finally {
      await worker!.stop();
      await linked.end();
      link.cut();
    }
  });

  it("does not strand an event that arrives while a worker is stopping", async () => {
    startWorker();
    await new Promise((resolve) => setTimeout(resolve, 500));
    const stopped = worker!.stop();
    stubs.salesforce.edit("contact", "c1", { fullName: "Asha", customerId: "a1" });
    await deliver("salesforce");
    await stopped;
    startWorker();
    await eventually(() => stubs.portal.records.has("c1")).toBe(true);
  });

  it("runs a waiting catch-up in the background", async () => {
    stubs.salesforce.edit("contact", "c1", { fullName: "Asha", customerId: "a1" });
    stubs.salesforce.outgoing.length = 0;
    await requestCatchUp(pool, now(), now(), "test");
    startWorker();
    await eventually(() => stubs.portal.records.has("c1")).toBe(true);
  });

  it("keeps working without Redis", async () => {
    const real = redis;
    redis = connectRedis("redis://localhost:1");
    try {
      startWorker();
      stubs.salesforce.edit("contact", "c1", { fullName: "Asha", customerId: "a1" });
      const payloads = [...stubs.salesforce.outgoing];
      await deliver("salesforce");
      await post("salesforce", payloads);
      await eventually(() => stubs.portal.records.has("c1")).toBe(true);
    } finally {
      await worker!.stop();
      redis.destroy();
      redis = real;
    }
    expect((await pool.query("SELECT 1 FROM inbound_event WHERE source = 'salesforce'")).rowCount).toBe(1);
  });
});

it.each([[2, 6], [50, 150]])("never exceeds a cap of %i a second, shared by all workers", async (cap, requests) => {
  const other = createPool(`${postgresUrl}/sync_infra_test`);
  try {
    const name = randomUUID();
    const limiters = [new RateLimiter(pool, name, cap), new RateLimiter(other, name, cap)];
    const times = (await Promise.all(Array.from({ length: requests }, async (_, i) => {
      await limiters[i % 2]!.take();
      return Date.now();
    }))).sort((a, b) => a - b);
    for (const start of times) expect(times.filter((t) => t >= start && t < start + 1000).length).toBeLessThanOrEqual(cap);
    // And it does use the cap it has.
    expect(times.at(-1)! - times[0]!).toBeLessThan(((requests - 1) / cap) * 1_300);

    await limiters[0]!.slowDown(0.25);
    const before = Date.now();
    for (let i = 0; i < 2; i++) await limiters[1]!.take();
    expect(Date.now() - before).toBeGreaterThan(1_000 / cap);
  } finally {
    await other.end();
  }
});

it("alerts once when a side goes quiet during business hours", async () => {
  const at = (time: string) => ({ ...config, now: () => new Date(time) });
  const check = (time: string) => checkSilence(pool, at(time), businessHours);
  await check("2026-11-02T08:00:00Z"); // Monday. Starts the clock.
  await check("2026-11-02T09:10:00Z");
  expect(alerts).toEqual([]);
  createHeardFrom(pool, () => new Date("2026-11-02T09:20:00Z"))("portal");
  await eventually(async () => (await pool.query("SELECT 1 FROM side_health WHERE last_seen_at > '2026-11-02T09:00Z'")).rowCount).toBe(1);
  await check("2026-11-02T09:40:00Z");
  await check("2026-11-02T09:45:00Z");
  expect(alerts).toEqual(["No events received"]);
  expect(isBusinessTime(new Date("2026-11-07T12:00:00Z"), businessHours)).toBe(false);
  expect(isBusinessTime(new Date("2026-11-02T04:00:00Z"), { ...businessHours, timeZone: "Asia/Kolkata" })).toBe(true);
});

/** A connection to Postgres that the test can cut and restore. */
async function breakableLink() {
  const target = new URL(postgresUrl);
  const sockets = new Set<Socket>();
  let server: Server;
  let port = 0;
  const restore = async () => {
    server = createServer((client) => {
      const upstream = connect(Number(target.port || 5432), target.hostname);
      for (const s of [client, upstream]) {
        sockets.add(s);
        s.on("error", () => {}).on("close", () => { client.destroy(); upstream.destroy(); });
      }
      client.pipe(upstream).pipe(client);
    });
    await new Promise<void>((resolve) => server.listen(port, "localhost", resolve));
    port = (server.address() as { port: number }).port;
  };
  await restore();
  return {
    get port() { return port; },
    restore,
    cut() { server.close(); for (const s of sockets) s.destroy(); sockets.clear(); },
  };
}
