import { SQSClient } from "@aws-sdk/client-sqs";
import { Comparison } from "./comparison.js";
import type { SyncConfig } from "./config.js";
import type { Connector } from "./connector.js";
import { createPool } from "./db.js";
import { SyncEngine } from "./engine.js";
import type { Side } from "./fields.js";
import { beat, createHeardFrom } from "./health.js";
import { HttpConnector } from "./http-connector.js";
import { OutboxWriter } from "./outbox.js";
import { deadLetterName, Queue } from "./queue.js";
import { rateLimited } from "./rate-limit.js";
import { createReceiver } from "./receiver.js";
import { connectRedis, SeenCache } from "./seen-cache.js";
import { loadSettings } from "./settings.js";
import { Worker } from "./worker.js";

const s = loadSettings();
const pool = createPool(s.DATABASE_URL, Math.max(20, s.POLLERS_PER_QUEUE * 20));
const sqs = new SQSClient({});
const queues: Record<Side, Queue> = {
  salesforce: await Queue.open(sqs, s.SALESFORCE_QUEUE),
  portal: await Queue.open(sqs, s.PORTAL_QUEUE),
};
const stops: (() => Promise<unknown>)[] = [];

if (s.ROLE !== "worker") {
  const receiver = createReceiver({
    secrets: { salesforce: s.SALESFORCE_WEBHOOK_SECRETS, portal: s.PORTAL_WEBHOOK_SECRETS },
    queues,
    heardFrom: createHeardFrom(pool),
  });
  const saveBeat = (isStartup = false) =>
    beat(pool, () => Promise.all([queues.salesforce.ping(), queues.portal.ping()]), new Date(), isStartup)
      .catch((error: Error) => console.warn("Health check failed:", error.message));
  await saveBeat(true);
  const beats = setInterval(() => void saveBeat(), 60_000);
  stops.push(async () => clearInterval(beats));
  await receiver.listen({ port: s.PORT, host: "0.0.0.0" });
  console.log(`Receiver is listening on ${s.PORT}`);
  stops.push(() => receiver.close());
}

if (s.ROLE !== "receiver") {
  const config: SyncConfig = {
    syncUsers: { salesforce: s.SALESFORCE_SYNC_USER, portal: s.PORTAL_SYNC_USER },
    customerStatuses: new Set(s.CUSTOMER_STATUSES),
    sendWaitMs: { salesforce: s.SALESFORCE_SEND_WAIT_MS, portal: 0 },
    batchSize: { salesforce: s.SALESFORCE_BATCH_SIZE },
    outageCheckMs: s.OUTAGE_CHECK_SECONDS * 1000,
    now: () => new Date(),
    // One JSON line per alert, for the log-based alarm to match on.
    alert: (message, details) => console.error(JSON.stringify({ alert: message, ...details })),
  };
  const redis = connectRedis(s.REDIS_URL);
  const connectors: Record<Side, Connector> = {
    salesforce: rateLimited(new HttpConnector("salesforce", s.SALESFORCE_URL), pool, s.SALESFORCE_REQUESTS_PER_SECOND),
    portal: new HttpConnector("portal", s.PORTAL_URL),
  };
  const engine = new SyncEngine(pool, connectors, config);
  const comparison = new Comparison({
    pool, connectors, engine, queues, config,
    nightlyRepair: s.NIGHTLY_MODE === "repair",
    nightlyHour: s.NIGHTLY_HOUR,
    timeZone: s.BUSINESS_TIME_ZONE,
    isStopping: () => worker.isStopping,
  });
  const worker: Worker = new Worker({
    pool,
    engine,
    seen: new SeenCache(redis),
    queues,
    deadLetters: {
      salesforce: await Queue.open(sqs, deadLetterName(s.SALESFORCE_QUEUE)),
      portal: await Queue.open(sqs, deadLetterName(s.PORTAL_QUEUE)),
    },
    writers: {
      salesforce: new OutboxWriter(pool, connectors.salesforce, config),
      portal: new OutboxWriter(pool, connectors.portal, config),
    },
    config,
    comparison,
    businessHours: {
      timeZone: s.BUSINESS_TIME_ZONE, startHour: s.BUSINESS_START_HOUR, endHour: s.BUSINESS_END_HOUR,
    },
    pollersPerQueue: s.POLLERS_PER_QUEUE,
  });
  worker.start();
  console.log("Worker is running");
  stops.push(() => worker.stop(), async () => redis.destroy());
}

let stopping = false;
for (const signal of ["SIGTERM", "SIGINT"] as const) {
  process.on(signal, async () => {
    if (stopping) return;
    stopping = true;
    for (const stop of stops) await stop();
    await pool.end();
    process.exit(0);
  });
}
