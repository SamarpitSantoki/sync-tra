import { spawn } from "node:child_process";
import { readFile } from "node:fs/promises";
import { setTimeout as sleep } from "node:timers/promises";
import Fastify from "fastify";
import { CASES, newRun, runCase, type Run } from "./cases.js";
import { composeLoud, QUEUE_DELAY_SECONDS, StackView, type Snapshot } from "./stack.js";

// npm run demo: starts the whole stack, then the bench page, and opens it.
// DEMO_CAP=3 npm run demo    a different Salesforce cap, in calls per second
// npm run demo -- --no-open  do not open a browser
const PORT = Number(process.env.DEMO_PORT ?? 4400);
const cap = Number(process.env.DEMO_CAP ?? 1);
if (!Number.isInteger(cap) || cap < 1 || cap > 100) throw new Error("DEMO_CAP must be a whole number from 1 to 100");
const flags = new Set(process.argv.slice(2));

let stopping = false;
async function stop(code: number): Promise<void> {
  if (stopping) return;
  stopping = true;
  console.log("\nStopping the demo stack");
  await composeLoud("down", "-v", "-t", "2").catch(() => {});
  process.exit(code);
}
process.on("SIGINT", () => void stop(0));
process.on("SIGTERM", () => void stop(0));

console.log("Starting the stack. The first time takes a few minutes.");
const view = new StackView();
try {
  await composeLoud("up", "-d", ...(flags.has("--no-build") ? ["--no-build"] : ["--build"]), "--scale", "worker=2");
  await view.prepare();
  for (let i = 0; ; i++) {
    if (await view.read([]).then(() => true, () => false)) break;
    if (i > 60) throw new Error("The stack did not become ready");
    await sleep(500);
  }
} catch (error) {
  if (!stopping) console.error((error as Error).message);
  await stop(1);
}

let run: Run | null = null;
const app = Fastify();
app.get("/", async (_request, reply) =>
  reply.type("text/html").send(await readFile(new URL("./page.html", import.meta.url), "utf8")));
app.get("/info", async () => ({
  cap, queueDelay: QUEUE_DELAY_SECONDS, cases: CASES.map(({ id, title, summary }) => ({ id, title, summary })),
}));
app.post<{ Params: { id: string } }>("/run/:id", async ({ params }, reply) => {
  if (!CASES.some((c) => c.id === params.id)) return reply.code(404).send({ error: "No such case" });
  if (run?.status === "running") return reply.code(409).send({ error: "A case is already running" });
  run = newRun(params.id);
  void runCase(run, view, cap);
  return { started: params.id };
});

// The page gets the full state a few times a second.
app.get("/events", (request, reply) => {
  reply.raw.writeHead(200, { "content-type": "text/event-stream", "cache-control": "no-store" });
  let open = true;
  request.raw.on("close", () => (open = false));
  void (async () => {
    while (open && !stopping) {
      const stack: Snapshot | null = await view.read(run?.ids ?? []).catch(() => null);
      reply.raw.write(`data: ${JSON.stringify({ now: Date.now(), run, stack })}\n\n`);
      await sleep(200);
    }
    reply.raw.end();
  })();
});

await app.listen({ port: PORT, host: "127.0.0.1" });
const url = `http://localhost:${PORT}`;
console.log(`\nThe bench is ready: ${url}\nPress Ctrl+C to stop everything.`);
if (!flags.has("--no-open")) {
  const [command, ...args] = process.platform === "darwin" ? ["open"] : process.platform === "win32" ? ["cmd", "/c", "start", ""] : ["xdg-open"];
  spawn(command!, [...args, url], { stdio: "ignore", detached: true }).on("error", () => {}).unref();
}
