import Fastify from "fastify";
import { z } from "zod";
import { parseEvent, type ChangeEvent } from "./events.js";
import type { Side } from "./fields.js";
import { isSigned } from "./signature.js";

const MAX_EVENTS = 200;

interface ReceiverOptions {
  secrets: Record<Side, string[]>;
  queues: Record<Side, { send(events: ChangeEvent[]): Promise<void> }>;
  /** Called for every genuine request, including test events. Must not throw. */
  heardFrom: (side: Side) => void;
  now?: () => Date;
}

/**
 * POST /webhooks/salesforce and /webhooks/portal. The body is one event, a list of
 * events, or {"type":"test"}. Success means the events are on the queue, so the
 * sender must retry anything else.
 */
export function createReceiver({ secrets, queues, heardFrom, now = () => new Date() }: ReceiverOptions) {
  const app = Fastify({ bodyLimit: 2 * 1024 * 1024 });
  // The signature covers the exact bytes, so keep the raw body.
  app.removeAllContentTypeParsers();
  app.addContentTypeParser("*", { parseAs: "buffer" }, (_request, body, done) => done(null, body));

  app.get("/health", async () => ({ ok: true }));

  app.post<{ Params: { side: string }; Body: Buffer | undefined }>("/webhooks/:side", async (request, reply) => {
    const { side } = request.params;
    if (side !== "salesforce" && side !== "portal") return reply.code(404).send({ error: "Unknown sender" });
    const raw = request.body ?? Buffer.alloc(0);
    if (!isSigned(secrets[side], request.headers, raw, now())) {
      return reply.code(401).send({ error: "Signature is missing, wrong or too old" });
    }
    heardFrom(side);

    let body: unknown;
    try {
      body = JSON.parse(raw.toString("utf8"));
    } catch {
      return reply.code(400).send({ error: "Body is not valid JSON" });
    }
    if ((body as { type?: unknown } | null)?.type === "test") return { accepted: 0, rejected: [] };

    const payloads = Array.isArray(body) ? body : [body];
    if (payloads.length > MAX_EVENTS) {
      return reply.code(413).send({ error: `Send at most ${MAX_EVENTS} events at once` });
    }
    const events: ChangeEvent[] = [];
    const rejected: { index: number; eventId?: unknown; error: string }[] = [];
    payloads.forEach((payload, index) => {
      try {
        events.push(parseEvent(side, payload, now()));
      } catch (error) {
        const message = error instanceof z.ZodError ? z.prettifyError(error) : (error as Error).message;
        rejected.push({ index, eventId: (payload as { eventId?: unknown } | null)?.eventId, error: message });
      }
    });
    if (rejected.length) console.warn(`Rejected ${rejected.length} events from ${side}`, rejected);

    try {
      await queues[side].send(events);
    } catch (error) {
      console.error(`Could not queue events from ${side}:`, (error as Error).message);
      return reply.code(503).send({ error: "Could not queue the events, please retry" });
    }
    return reply.code(events.length ? 202 : 400).send({ accepted: events.length, rejected });
  });

  return app;
}
