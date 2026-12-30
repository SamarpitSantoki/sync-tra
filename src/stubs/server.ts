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

let lastTest = 0;
setInterval(async () => {
  if (stub.down) return;
  const batch = stub.outgoing.splice(0, 200);
  try {
    if (batch.length) await post(batch);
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
