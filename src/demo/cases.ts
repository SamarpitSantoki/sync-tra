import { randomUUID } from "node:crypto";
import { setTimeout as sleep } from "node:timers/promises";
import type { Side } from "../fields.js";
import { compose, SIDES, stubPost, type Snapshot, type StackView } from "./stack.js";

export interface Step { text: string; at: number }
export interface Check { text: string; ok: boolean; detail: string }
export interface Run {
  caseId: string;
  ids: string[];
  startedAt: number;
  /** When the case itself began, after its contacts were made. */
  readyAt: number | null;
  steps: Step[];
  checks: Check[];
  status: "running" | "passed" | "failed";
  service: "running" | "stopped" | "starting";
  error?: string;
}

const START_CITY = "Pune";

/** What a case can do, and how it waits for the real stack. */
class Bench {
  constructor(readonly run: Run, private readonly view: StackView, readonly cap: number) {}

  step(text: string): void {
    this.run.steps.push({ text, at: Date.now() });
  }
  check(text: string, ok: boolean, detail: string): void {
    this.run.checks.push({ text, ok, detail });
  }
  read = (): Promise<Snapshot> => this.view.read(this.run.ids);

  /** Waits until something is true of the running stack. */
  async until(what: string, test: (s: Snapshot) => boolean, seconds = 40): Promise<Snapshot> {
    const deadline = Date.now() + seconds * 1000;
    while (Date.now() < deadline) {
      const snapshot = await this.read();
      if (test(snapshot)) return snapshot;
      await sleep(150);
    }
    throw new Error(`Waited ${seconds} seconds, but this never happened: ${what}`);
  }

  /** Waits until nothing has moved for two seconds. Webhooks can take half a second to leave. */
  async untilQuiet(): Promise<Snapshot> {
    let quietSince = 0;
    let last = "";
    return this.until("everything is quiet", (s) => {
      const moving = s.outbox.length + s.queues.salesforce.length + s.queues.portal.length;
      const now = JSON.stringify([s.decisions.length, s.systems.salesforce.webhooks.length, s.systems.portal.webhooks.length]);
      if (moving || now !== last) quietSince = Date.now();
      last = now;
      return Date.now() - quietSince > 2_000;
    }, 90);
  }

  edit = (side: Side, id: string, city: string) => stubPost(side, `/edit/contact/${id}`, { city });

  /** New contacts each time, so earlier runs cannot affect the result. */
  async makeContacts(count: number): Promise<void> {
    this.step(count === 1 ? "Making a new contact on both sides." : `Making ${count} new contacts on both sides.`);
    const names = ["Asha Rao", "Vikram Shah", "Meera Iyer", "Kabir Das", "Nisha Jain"];
    const run = randomUUID().slice(0, 6);
    this.run.ids = names.slice(0, count).map((_, i) => `demo-${run}-${i + 1}`);
    for (const [i, id] of this.run.ids.entries()) {
      await stubPost("salesforce", `/edit/contact/${id}`, { fullName: names[i], customerId: "demo-customer", email: `${id}@client.example` });
    }
    await this.until("the contacts reach the portal", (s) => this.run.ids.every((id) => s.systems.portal.records[id]));
    await this.untilQuiet();
    this.run.readyAt = Date.now();
  }
}

/** Successful writes for this run's contacts since the case began. */
const writes = (s: Snapshot, side: Side, run: Run) =>
  s.systems[side].calls.filter((c) => c.kind === "write" && c.status === 200 && c.at >= run.readyAt! && c.recordIds.some((id) => run.ids.includes(id)));
const webhooks = (s: Snapshot, side: Side, run: Run) => s.systems[side].webhooks.filter((w) => w.at >= run.readyAt!);
const cityOn = (s: Snapshot, side: Side, id: string) => String(s.systems[side].records[id]?.city ?? "empty");

export function busiestSecond(times: number[]): number {
  return Math.max(0, ...times.map((start) => times.filter((t) => t >= start && t < start + 1000).length));
}

interface Case { id: string; title: string; summary: string; contacts: number; run: (b: Bench) => Promise<void> }

export const CASES: Case[] = [
  {
    id: "duplicate",
    title: "The same event twice",
    summary: "Salesforce sends one webhook two times. Only the first may count.",
    contacts: 1,
    async run(b) {
      const [id] = b.run.ids as [string];
      b.step("Sales sets the city to Noida in Salesforce.");
      await b.edit("salesforce", id, "Noida");
      await b.until("Salesforce sends its webhook", (s) => webhooks(s, "salesforce", b.run).length === 1);
      await sleep(600);
      await stubPost("salesforce", `/resend/${id}`);
      await b.until("both copies are in the queue", (s) => s.queues.salesforce.length === 2, 5);
      b.step("Salesforce sends the same webhook again. Both are now in the queue, with the same event ID.");
      await b.until("the engine takes the event", (s) => s.decisions.some((d) => d.newValue === "Noida"));
      b.step("The engine records the event ID with the first one. The second has the same ID, so it is dropped.");
      const s = await b.untilQuiet();

      const sent = webhooks(s, "salesforce", b.run);
      const eventId = String(sent[0]?.payload.eventId);
      const sameId = sent.every((w) => w.payload.eventId === eventId);
      const recorded = s.events.filter((e) => e.eventId === eventId).length;
      const calls = writes(s, "portal", b.run).length;
      b.check("Salesforce sent the same event twice", sent.length === 2 && sameId, `${sent.length} webhooks, ${sameId ? "one event ID" : "different IDs"}`);
      b.check("The engine counted it once", recorded === 1, `${recorded} recorded`);
      b.check("The portal was updated once", calls === 1, `${calls} ${calls === 1 ? "call" : "calls"}`);
      b.check("The portal shows Noida", cityOn(s, "portal", id) === "Noida", cityOn(s, "portal", id));
    },
  },
  {
    id: "late",
    title: "An older event after a newer one",
    summary: "Two edits arrive in the wrong order. The later edit must win.",
    contacts: 1,
    async run(b) {
      const [id] = b.run.ids as [string];
      await stubPost("salesforce", "/hold", { held: true });
      b.step("Sales sets the city to Delhi, then corrects it to Mumbai a second later.");
      await b.edit("salesforce", id, "Delhi");
      await sleep(1_200);
      await b.edit("salesforce", id, "Mumbai");
      b.step("The webhooks arrive in the wrong order: Mumbai first, then the older Delhi.");
      await stubPost("salesforce", "/release", { gapMs: 3_500 });
      await b.until("the older event is judged", (s) => s.decisions.some((d) => d.newValue === "Delhi"));
      b.step("The engine compares the time of each edit, not when it arrived. Delhi is older, so it is ignored.");
      const s = await b.untilQuiet();

      const order = s.decisions.filter((d) => d.source === "salesforce" && d.field === "city").map((d) => String(d.newValue));
      const outcome = s.decisions.find((d) => d.newValue === "Delhi")?.outcome;
      const calls = writes(s, "portal", b.run).length;
      b.check("The newer edit arrived first", order[0] === "Mumbai" && order[1] === "Delhi", order.join(", then "));
      b.check("The older edit was ignored", outcome === "stale", outcome === "stale" ? "older than what we have" : String(outcome));
      b.check("The portal was updated once", calls === 1, `${calls} ${calls === 1 ? "call" : "calls"}`);
      b.check("Both sides show Mumbai", SIDES.every((side) => cityOn(s, side, id) === "Mumbai"), SIDES.map((side) => cityOn(s, side, id)).join(" and "));
    },
  },
  {
    id: "echo",
    title: "Our own change coming back",
    summary: "Salesforce reports a change we made ourselves. It must not be sent back.",
    contacts: 1,
    async run(b) {
      const [id] = b.run.ids as [string];
      b.step("Finance sets the city to Chennai in the portal.");
      await b.edit("portal", id, "Chennai");
      await b.until("the change reaches Salesforce", (s) => writes(s, "salesforce", b.run).length > 0);
      b.step("The engine saves Chennai in Salesforce. Salesforce sees a change and sends us a webhook about it.");
      await b.until("the webhook is judged", (s) => s.decisions.some((d) => d.source === "salesforce" && d.newValue === "Chennai"));
      b.step("The engine recognises its own write, so the trail ends here. Without this check it would go round forever.");
      const s = await b.untilQuiet();

      const returned = webhooks(s, "salesforce", b.run).length;
      const outcome = s.decisions.find((d) => d.source === "salesforce" && d.newValue === "Chennai")?.outcome;
      const toSalesforce = writes(s, "salesforce", b.run).length;
      const toPortal = writes(s, "portal", b.run).length;
      b.check("Salesforce reported our change back", returned === 1, `${returned} ${returned === 1 ? "webhook" : "webhooks"}`);
      b.check("The engine knew it was its own", outcome === "echo", outcome === "echo" ? "recognised" : String(outcome));
      b.check("Nothing was sent back to Salesforce", toSalesforce === 1, `${toSalesforce} ${toSalesforce === 1 ? "call, the original" : "calls"}`);
      b.check("Nothing was sent back to the portal", toPortal === 0, `${toPortal} calls`);
    },
  },
  {
    id: "restart",
    title: "A restart while Salesforce is down",
    summary: "Calls are waiting when our service is killed. They must survive, and respect the cap.",
    contacts: 5,
    async run(b) {
      const { ids } = b.run;
      const cities = ["Jaipur", "Kochi", "Surat", "Indore", "Mysuru"];
      b.step("Salesforce goes down.");
      await stubPost("salesforce", "/down", { down: true });
      b.step(`Finance changes the city of ${ids.length} contacts in the portal.`);
      for (const [i, id] of ids.entries()) await b.edit("portal", id, cities[i]!);
      const waiting = (s: Snapshot) => s.outbox.filter((o) => o.side === "salesforce");
      const before = await b.until("all calls are waiting", (s) =>
        waiting(s).length === ids.length && waiting(s).every((o) => !o.sending) && s.outages.includes("salesforce") && !s.queues.portal.length);
      b.step(`${ids.length} calls to Salesforce are waiting in Postgres.`);
      await sleep(2_000);

      b.step("Our service is killed without warning, both the receiver and the worker.");
      await compose("kill", "receiver", "worker");
      b.run.service = "stopped";
      await sleep(3_500);
      b.run.service = "starting";
      b.step("The service starts again, with nothing in memory.");
      await compose("start", "receiver", "worker");
      b.run.service = "running";
      await sleep(5_000);
      const after = await b.read();
      const key = (s: Snapshot) => JSON.stringify(waiting(s).map((o) => [o.recordId, o.waitingSince]).sort());
      const survived = key(before) === key(after);
      const early = writes(after, "salesforce", b.run).length;
      b.check("Every waiting call survived the restart", survived, `${waiting(before).length} before, ${waiting(after).length} after`);
      b.check("Nothing reached Salesforce while it was down", early === 0, `${early} saved`);

      b.step("Salesforce comes back. First we check what changed there, then the calls go out one by one.");
      const backAt = Date.now();
      await stubPost("salesforce", "/down", { down: false });
      const s = await b.untilQuiet();
      const calls = s.systems.salesforce.calls.filter((c) => c.at >= b.run.readyAt!);
      const refused = calls.filter((c) => c.status === 429).length;
      const busiest = busiestSecond(calls.map((c) => c.at));
      const saved = writes(s, "salesforce", b.run);
      const right = ids.filter((id, i) => cityOn(s, "salesforce", id) === cities[i]).length;
      b.check("Each change was saved exactly once", saved.length === ids.length, `${saved.length} saved, ${((saved.at(-1)?.at ?? backAt) - backAt) / 1000 | 0} seconds after it came back`);
      b.check(`Never more than ${b.cap} ${b.cap === 1 ? "call" : "calls"} a second`, busiest <= b.cap && !refused, `busiest second had ${busiest}, ${refused} refused`);
      b.check("Salesforce has every new city", right === ids.length, `${right} of ${ids.length}`);
    },
  },
];

export function newRun(caseId: string): Run {
  return { caseId, ids: [], startedAt: Date.now(), readyAt: null, steps: [], checks: [], status: "running", service: "running" };
}

export async function runCase(run: Run, view: StackView, cap: number): Promise<void> {
  const bench = new Bench(run, view, cap);
  const demo = CASES.find((c) => c.id === run.caseId)!;
  try {
    await bench.makeContacts(demo.contacts);
    await demo.run(bench);
    run.status = run.checks.every((c) => c.ok) ? "passed" : "failed";
  } catch (error) {
    run.error = (error as Error).message;
    run.status = "failed";
  } finally {
    // Leave the stack ready for the next case, whatever happened.
    if (run.service !== "running") await compose("start", "receiver", "worker").then(() => (run.service = "running"), () => {});
    await stubPost("salesforce", "/down", { down: false }).catch(() => {});
    await stubPost("salesforce", "/hold", { held: false }).catch(() => {});
  }
}
