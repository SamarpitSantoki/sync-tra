import { setTimeout as sleep } from "node:timers/promises";
import Fastify from "fastify";
import { z } from "zod";
import type { RecordWrite } from "../connector.js";
import type { RecordType, Side, Values } from "../fields.js";
import { sign } from "../signature.js";
import { SystemStub } from "./system-stub.js";

// Runs one stub system over HTTP: SIDE=salesforce or SIDE=portal. Local use only.
const env = z.object({
  SIDE: z.enum(["salesforce", "portal"]),
  PORT: z.coerce.number().default(4000),
  SYNC_USER: z.string(),
  WEBHOOK_URL: z.url(),
  WEBHOOK_SECRET: z.string(),
  /** Requests over this many a second are refused, like the real Salesforce would. */
  RATE_LIMIT: z.coerce.number().positive().default(100),
}).parse(process.env);

const stub = new SystemStub(env.SIDE as Side, env.SYNC_USER, () => new Date());
const app = Fastify();
type Params = { type: RecordType; id: string };

/** A person edits a record: POST /edit/contact/<id> {"city":"Noida"} */
app.post<{ Params: Params; Body: Values }>("/edit/:type/:id", async ({ params, body }) => {
  stub.edit(params.type, params.id, body);
  return stub.records.get(params.id)!.values;
});
/** POST /down {"down":true} simulates an outage. Webhooks stop too. */
app.post<{ Body: { down: boolean } }>("/down", async ({ body }) => ({ down: (stub.down = body.down) }));
/** POST /mute {"muted":true} saves edits without sending webhooks, so they get missed. */
app.post<{ Body: { muted: boolean } }>("/mute", async ({ body }) => ({ muted: (stub.muted = body.muted) }));
app.get("/health", async () => ({ ok: true }));

const KEEP = 500;
interface Call { at: number; kind: string; status: number; recordIds: string[] }
const calls: Call[] = [];
const callOf = new WeakMap<object, Call>();
const sentWebhooks: { at: number; payload: Record<string, unknown> }[] = [];
let held = false;

/** POST /hold {"held":true} keeps webhooks back. */
app.post<{ Body: { held: boolean } }>("/hold", async ({ body }) => ({ held: (held = body.held) }));
/** POST /release sends the held webhooks one by one, newest first. {"gapMs":2000} */
app.post<{ Body: { gapMs: number } }>("/release", async ({ body }) => {
  const waiting = stub.outgoing.splice(0).reverse();
  held = false;
  for (const [i, payload] of waiting.entries()) {
    if (i) await sleep(body.gapMs);
    await send([payload]);
  }
  return { sent: waiting.length };
});
/** POST /resend/<record id> sends that record's last webhook again, unchanged. */
app.post<{ Params: { id: string } }>("/resend/:id", async ({ params }, reply) => {
  const last = sentWebhooks.findLast((w) => w.payload.recordId === params.id);
  if (!last) return reply.code(404).send({ error: "nothing was sent for this record" });
  await send([last.payload]);
  return last.payload;
});
/** GET /state?ids=a,b shows those records, and recent calls and webhooks. */
app.get<{ Querystring: { ids?: string } }>("/state", async ({ query }) => {
  const ids = (query.ids ?? "").split(",").filter(Boolean);
  return {
    down: stub.down,
    records: Object.fromEntries(ids.map((id) => [id, stub.records.get(id)?.values ?? null])),
    calls: calls.filter((c) => c.at > Date.now() - 60_000),
    webhooks: sentWebhooks.filter((w) => ids.includes(String(w.payload.recordId))),
  };
});

// Every call to the API itself is counted, also while down.
app.addHook("onRequest", async (request, reply) => {
  if (!request.url.startsWith("/records/")) return;
  const at = Date.now();
  const recent = calls.filter((c) => c.at > at - 1000 && c.status !== 429).length;
  const call: Call = { at, kind: request.method === "POST" ? "write" : "read", status: 200, recordIds: [] };
  calls.push(call);
  callOf.set(request, call);
  if (calls.length > KEEP) calls.shift();
  reply.raw.on("finish", () => (call.status = reply.statusCode));
  if (recent >= env.RATE_LIMIT) {
    call.status = 429;
    return reply.code(429).send({ error: "too many requests" });
  }
});
app.addHook("preHandler", async (request) => {
  const writes = (request.body as { writes?: RecordWrite[] } | undefined)?.writes;
  const call = callOf.get(request);
  if (call && writes) call.recordIds = writes.map((w) => w.recordId);
});

app.get<{ Params: Params }>("/records/:type/:id", async ({ params }, reply) => {
  if (stub.down) return reply.code(503).send({ error: "down" });
  return stub.records.get(params.id)?.values ?? reply.code(404).send({ error: "not found" });
});
app.get<{ Params: Params; Querystring: { after?: string; limit: string; modifiedSince?: string } }>(
  "/records/:type", async ({ params, query }, reply) => {
    if (stub.down) return reply.code(503).send({ error: "down" });
    return { records: await stub.listRecords(params.type, {
      after: query.after ?? "", limit: Number(query.limit),
      modifiedSince: query.modifiedSince ? new Date(query.modifiedSince) : undefined,
    }) };
  });
app.post<{ Params: Params; Body: { writes: RecordWrite[] } }>("/records/:type/batch", async ({ params, body }, reply) => {
  if (stub.down) return reply.code(503).send({ error: "down" });
  return { results: await stub.writeBatch(params.type, body.writes) };
});

async function post(body: unknown): Promise<void> {
  const text = JSON.stringify(body);
  const timestamp = String(Date.now());
  const response = await fetch(env.WEBHOOK_URL, {
    method: "POST",
    headers: {
      "content-type": "application/json",
      "x-sync-timestamp": timestamp,
      "x-sync-signature": sign(env.WEBHOOK_SECRET, timestamp, text),
    },
    body: text,
  });
  // A 400 will never succeed, so only retry the rest.
  if (!response.ok && response.status !== 400) throw new Error(`Webhook answered ${response.status}`);
}

async function send(payloads: Record<string, unknown>[]): Promise<void> {
  await post(payloads);
  for (const payload of payloads) sentWebhooks.push({ at: Date.now(), payload });
  sentWebhooks.splice(0, sentWebhooks.length - KEEP);
}

let lastTest = 0;
setInterval(async () => {
  if (stub.down || held) return;
  const batch = stub.outgoing.splice(0, 200);
  try {
    if (batch.length) await send(batch);
    if (Date.now() - lastTest > 5 * 60_000) {
      await post({ type: "test" });
      lastTest = Date.now();
    }
  } catch (error) {
    stub.outgoing.unshift(...batch);
    console.warn("Will retry webhooks:", (error as Error).message);
  }
}, 500);

await app.listen({ port: env.PORT, host: "0.0.0.0" });
console.log(`${env.SIDE} stub is listening on ${env.PORT}`);
