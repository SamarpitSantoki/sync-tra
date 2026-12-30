import { afterAll, beforeAll, beforeEach, describe, expect, it } from "vitest";
import { Comparison } from "../src/comparison.js";
import type { SyncConfig } from "../src/config.js";
import { RateLimitedError } from "../src/connector.js";
import type { Pool } from "../src/db.js";
import { RecordBusyError, SyncEngine, type ProcessResult } from "../src/engine.js";
import { parseEvent } from "../src/events.js";
import { checkWaiting, cleanUp } from "../src/housekeeping.js";
import type { Side } from "../src/fields.js";
import { MAX_ATTEMPTS, OutboxWriter } from "../src/outbox.js";
import { SystemStub } from "../src/stubs/system-stub.js";
import { openTestDatabase } from "./database.js";

let pool: Pool;
const SIDES: Side[] = ["salesforce", "portal"];
const SYNC_USER = "sync@service.example";
const CONTACT = "0031A00000Abc";
const base = { fullName: "Asha Rao", customerId: "001C1", phone: "+911111111111", city: "Pune" };

let time: number;
let alerts: string[];
let stubs: Record<Side, SystemStub>;
let engine: SyncEngine;
let comparison: Comparison;
let config: SyncConfig;
let writers: Record<Side, OutboxWriter>;

const now = () => new Date(time);
const wait = (seconds: number) => void (time += seconds * 1000);

beforeAll(async () => void (pool = await openTestDatabase("sync_test")));
afterAll(() => pool.end());
beforeEach(async () => {
  await pool.query("TRUNCATE sync_record, inbound_event, change_log, outbox, sent_write, review_item, comparison_run, comparison_difference, side_outage, repeated_alert");
  time = Date.parse("2026-11-02T11:30:00.000Z");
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
  engine = new SyncEngine(pool, stubs, config);
  const queue = { send: async () => { throw new Error("Not used"); } };
  comparison = new Comparison({
    pool, connectors: stubs, engine, queues: { salesforce: queue, portal: queue }, config,
    nightlyRepair: false, nightlyHour: 2, timeZone: "UTC",
  });
  writers = {
    salesforce: new OutboxWriter(pool, stubs.salesforce, config),
    portal: new OutboxWriter(pool, stubs.portal, config),
  };
});

/** Retries a busy record, as the queue would. */
async function processPayload(side: Side, payload: unknown): Promise<ProcessResult> {
  for (;;) {
    try {
      return await engine.process(parseEvent(side, payload, now()));
    } catch (error) {
      if (!(error instanceof RecordBusyError)) throw error;
      await new Promise((resolve) => setTimeout(resolve, 5));
    }
  }
}
async function receive(side: Side) {
  const results = [];
  for (const payload of stubs[side].outgoing.splice(0)) results.push(await processPayload(side, payload));
  return results;
}
async function send(side: Side) {
  while (await writers[side].sendBatch());
}
/** Runs everything until nothing is moving. */
async function settle(rounds = 30) {
  for (let i = 0; i < rounds; i++) {
    for (const side of SIDES) await receive(side);
    wait(20);
    await comparison.runNext();
    for (const side of SIDES) await send(side);
    const { rows } = await pool.query("SELECT 1 FROM outbox WHERE cardinality(fields || sending) > 0");
    if (!rows.length && SIDES.every((s) => !stubs[s].outgoing.length)) return;
  }
  throw new Error("Never settled");
}
const valuesOn = (side: Side, id = CONTACT) => stubs[side].records.get(id)!.values;
async function createContact() {
  stubs.salesforce.edit("contact", CONTACT, base);
  await settle();
  for (const side of SIDES) stubs[side].requests.length = 0;
}

describe("payloads", () => {
  it("accepts both formats, cleans values and ignores fields that do not sync", () => {
    const sf = parseEvent("salesforce", {
      eventId: "evt_1001", recordId: CONTACT, objectType: "Contact",
      occurredAt: "2026-11-02T11:30:04.000Z", changedBy: "sales.user@client.example",
      changedFields: { phone: "+91 98765-43210", email: " A@B.Example ", city: "", twitter: "x" },
    }, new Date("2026-11-02T11:31:00Z"));
    expect(sf.changes).toEqual({ phone: "+919876543210", email: "a@b.example", city: null });

    const portal = {
      recordId: CONTACT, objectType: "Contact", editedBy: "finance.user@client.example",
      occurredAt: "2026-11-02T11:30:04.000Z", changedFields: { city: "Noida" },
    };
    const at = new Date("2026-11-02T11:31:00Z");
    expect(parseEvent("portal", portal, at).eventId).toBe(parseEvent("portal", portal, at).eventId);
    expect(() => parseEvent("portal", portal, new Date("2026-11-02T11:20:00Z"))).toThrow(/future/);
    expect(() => parseEvent("portal", { ...portal, occurredAt: undefined }, at)).toThrow();
  });
});

describe("sync", () => {
  it("creates the record on the other side and then goes quiet", async () => {
    await createContact();
    expect(valuesOn("portal")).toEqual(base);
    wait(3600);
    await settle();
    expect(SIDES.flatMap((s) => stubs[s].requests)).toEqual([]);
  });

  it("reads the full record when the first event we see is only an update", async () => {
    stubs.salesforce.edit("contact", CONTACT, base);
    stubs.salesforce.outgoing.length = 0;
    stubs.salesforce.edit("contact", CONTACT, { city: "Noida" });
    await settle();
    expect(valuesOn("portal")).toEqual({ ...base, city: "Noida" });
  });

  it("never creates a record in Salesforce, but accepts the portal edit once the record arrives", async () => {
    stubs.salesforce.edit("contact", CONTACT, base);
    const [created] = stubs.salesforce.outgoing.splice(0);
    wait(1);
    stubs.portal.edit("contact", CONTACT, { ...base, city: "Noida" });
    const [edited] = stubs.portal.outgoing.splice(0);
    await expect(processPayload("portal", edited)).rejects.toThrow("has not arrived from Salesforce");
    await settle();
    expect(stubs.salesforce.requests).toEqual([]);

    await processPayload("salesforce", created);
    await processPayload("portal", edited);
    await settle();
    expect(SIDES.map((s) => valuesOn(s).city)).toEqual(["Noida", "Noida"]);
  });

  it("merges edits to one record that are waiting to be sent", async () => {
    await createContact();
    stubs.portal.edit("contact", CONTACT, { city: "Noida" });
    await receive("portal");
    wait(5);
    stubs.portal.edit("contact", CONTACT, { phone: "+912222222222" });
    stubs.portal.edit("contact", CONTACT, { city: "Delhi" });
    await settle();
    expect(stubs.salesforce.requests).toEqual([
      [{ recordId: CONTACT, values: expect.objectContaining({ city: "Delhi", phone: "+912222222222" }) }],
    ]);
  });

  it("ignores repeats and keeps the later edit when events arrive out of order", async () => {
    await createContact();
    stubs.salesforce.edit("contact", CONTACT, { city: "Old" });
    wait(1);
    stubs.salesforce.edit("contact", CONTACT, { city: "New" });
    const [older, newer] = stubs.salesforce.outgoing.splice(0);
    expect(await processPayload("salesforce", newer)).toMatchObject({ outcomes: { city: "applied" } });
    expect(await processPayload("salesforce", older)).toMatchObject({ outcomes: { city: "stale" } });
    expect(await processPayload("salesforce", newer)).toEqual({ duplicate: true });
    await settle();
    expect(valuesOn("portal").city).toBe("New");
  });

  it("does not let our own older write undo a newer edit when it comes back", async () => {
    await createContact();
    stubs.portal.edit("contact", CONTACT, { phone: "B" });
    await receive("portal");
    wait(16);
    await send("salesforce");
    const [echo] = stubs.salesforce.outgoing.splice(0) as [Record<string, unknown>];
    stubs.portal.edit("contact", CONTACT, { phone: "+913" });
    await receive("portal");
    // The report of our write is dated after the newer edit.
    echo.occurredAt = new Date(time + 1000).toISOString();
    expect(await processPayload("salesforce", echo)).toMatchObject({ outcomes: { phone: "echo" } });
    await settle();
    expect(SIDES.map((s) => valuesOn(s).phone)).toEqual(["+913", "+913"]);
  });

  it("treats a change made by automation after our write as a real change", async () => {
    await createContact();
    stubs.salesforce.automation = (v) => ({ city: String(v.city).toUpperCase() });
    stubs.portal.edit("contact", CONTACT, { city: "Noida" });
    await settle();
    expect(SIDES.map((s) => valuesOn(s).city)).toEqual(["NOIDA", "NOIDA"]);
  });

  it("stops when automation on both sides keeps rewriting a field", async () => {
    await createContact();
    stubs.salesforce.automation = (v) => ({ city: String(v.city).toUpperCase() });
    stubs.portal.automation = (v) => ({ city: String(v.city).toLowerCase() });
    stubs.portal.edit("contact", CONTACT, { city: "Noida" });
    await settle();
    expect(alerts).toContain("Stopped sending a field that keeps changing");
  });

  it("soft deletes and restores", async () => {
    await createContact();
    stubs.salesforce.edit("contact", CONTACT, { deleted: true });
    await settle();
    expect(valuesOn("portal").deleted).toBe(true);
    stubs.portal.edit("contact", CONTACT, { deleted: false });
    await settle();
    expect(valuesOn("salesforce").deleted).toBe(false);
  });

  it("holds an unknown status but syncs the other fields", async () => {
    stubs.salesforce.edit("customer", "001C1", { name: "Acme", status: "active" });
    await settle();
    stubs.salesforce.edit("customer", "001C1", { name: "Acme Ltd", status: "on ice" });
    await settle();
    expect(valuesOn("portal", "001C1")).toEqual({ name: "Acme Ltd", status: "active" });
    expect(alerts).toEqual(["Unknown status needs review"]);
    const { rows } = await pool.query("SELECT kind, record_id, event->'changes' AS changes FROM review_item");
    expect(rows).toEqual([{ kind: "unknown_status", record_id: "001C1", changes: { status: "on ice" } }]);
  });
});

describe("failures", () => {
  it("sends the other fields when one is refused, and tries it again after a new edit", async () => {
    await createContact();
    stubs.salesforce.refuse = (field) => (field === "owner" ? "inactive user" : undefined);
    stubs.portal.edit("contact", CONTACT, { owner: "left@client.example", city: "Noida" });
    await settle();
    expect(valuesOn("salesforce")).toMatchObject({ city: "Noida" });
    expect(valuesOn("salesforce").owner).toBeUndefined();
    const { rows } = await pool.query("SELECT failed FROM outbox");
    expect(rows).toEqual([{ failed: { owner: "inactive user" } }]);

    stubs.salesforce.refuse = () => undefined;
    stubs.portal.edit("contact", CONTACT, { city: "Delhi" });
    await settle();
    expect(valuesOn("salesforce").owner).toBe("left@client.example");
    expect((await pool.query("SELECT 1 FROM outbox")).rowCount).toBe(0);
  });

  it("retries a lost reply without creating a duplicate", async () => {
    stubs.portal.loseNextReply = true;
    stubs.salesforce.edit("contact", CONTACT, base);
    await settle();
    expect(stubs.portal.requests).toHaveLength(2);
    expect(stubs.portal.records.size).toBe(1);
  });

  it("gives up after the last attempt and says so", async () => {
    await createContact();
    stubs.salesforce.writeBatch = async () => { throw new Error("server error"); };
    stubs.portal.edit("contact", CONTACT, { city: "Noida" });
    await receive("portal");
    for (let i = 0; i < MAX_ATTEMPTS + 2; i++) {
      wait(2 * 3600);
      await writers.salesforce.sendBatch();
    }
    const { rows } = await pool.query("SELECT attempts, failed FROM outbox WHERE side = 'salesforce'");
    expect(rows).toEqual([{ attempts: MAX_ATTEMPTS, failed: { city: "server error" } }]);
    expect(alerts).toEqual(["Gave up after repeated failures"]);
  });

  it("keeps changes through an outage without using up attempts", async () => {
    await createContact();
    stubs.salesforce.down = true;
    stubs.portal.edit("contact", CONTACT, { city: "Noida" });
    await receive("portal");
    for (let i = 0; i < 50; i++) {
      wait(60);
      await writers.salesforce.sendBatch();
    }
    expect((await pool.query("SELECT attempts FROM outbox WHERE side = 'salesforce'")).rows).toEqual([{ attempts: 0 }]);
    expect(alerts).toEqual(["System is down, changes are waiting"]);
    stubs.salesforce.down = false;
    await settle();
    expect(valuesOn("salesforce").city).toBe("Noida");
    expect(alerts).toHaveLength(2);
  });

  it.each([0, 366])("does not replace an edit we missed during an outage, on a record untouched for %i days", async (days) => {
    await createContact();
    wait(days * 24 * 3600);
    await cleanUp(pool, now());
    stubs.salesforce.down = true;
    stubs.portal.edit("contact", CONTACT, { city: "Noida", phone: "+933" });
    await receive("portal");
    await send("salesforce");
    wait(60);
    stubs.salesforce.muted = true;
    stubs.salesforce.edit("contact", CONTACT, { city: "Agra" });
    stubs.salesforce.muted = false;
    wait(60);
    stubs.salesforce.down = false;
    await settle();
    expect(SIDES.map((s) => [valuesOn(s).city, valuesOn(s).phone])).toEqual([["Agra", "+933"], ["Agra", "+933"]]);
    expect(alerts).toEqual(["System is down, changes are waiting", "System is back, sending waiting changes"]);
  });

  it("waits when told it is too fast, without using up attempts or calling it an outage", async () => {
    await createContact();
    const write = stubs.salesforce.writeBatch.bind(stubs.salesforce);
    stubs.salesforce.writeBatch = async () => { throw new RateLimitedError("too fast"); };
    stubs.portal.edit("contact", CONTACT, { city: "Noida" });
    await receive("portal");
    for (let i = 0; i < 15; i++) {
      await writers.salesforce.sendBatch();
      wait(3);
    }
    stubs.salesforce.writeBatch = write;
    await settle();
    expect(valuesOn("salesforce").city).toBe("Noida");
    expect(alerts).toEqual([]);
  });

  it("sends customers before contacts, in the batch size it is given", async () => {
    config.batchSize = { portal: 1 };
    stubs.salesforce.edit("contact", CONTACT, base);
    wait(1);
    stubs.salesforce.edit("customer", "001C1", { name: "Acme" });
    stubs.salesforce.edit("customer", "001C2", { name: "Beta" });
    await settle();
    expect(stubs.portal.requests.map((r) => r.map((w) => w.recordId))).toEqual([["001C1"], ["001C2"], [CONTACT]]);
  });

  it("alerts once when changes wait too long, and deletes only old, finished rows", async () => {
    await createContact();
    stubs.salesforce.writeBatch = async () => { throw new Error("server error"); };
    stubs.portal.edit("contact", CONTACT, { city: "Noida" });
    await receive("portal");
    for (const side of SIDES) await send(side);
    await checkWaiting(pool, config);
    expect(alerts).toEqual([]);
    wait(6 * 60);
    for (let i = 0; i < 2; i++) await checkWaiting(pool, config);
    expect(alerts).toEqual(["Changes are waiting too long"]);

    const count = async () => (await pool.query(
      `SELECT (SELECT count(*)::int FROM inbound_event) AS events, (SELECT count(*)::int FROM sent_write) AS writes,
         (SELECT count(*)::int FROM change_log) > 0 AS history`)).rows[0];
    const before = await count();
    await cleanUp(pool, now());
    expect(await count()).toEqual(before);
    await cleanUp(pool, new Date(time + 91 * 24 * 3600_000));
    expect(await count()).toEqual({ events: 0, writes: 1, history: true }); // One write was never confirmed.
    await cleanUp(pool, new Date(time + 366 * 24 * 3600_000));
    expect(await count()).toEqual({ events: 0, writes: 1, history: false });
  });

  it("sends again if a writer crashed in the middle of a request", async () => {
    await createContact();
    stubs.portal.edit("contact", CONTACT, { city: "Noida" });
    await receive("portal");
    wait(20);
    stubs.salesforce.writeBatch = () => new Promise(() => {});
    void writers.salesforce.sendBatch();
    await expect.poll(async () => (await pool.query("SELECT 1 FROM outbox WHERE claim_id IS NOT NULL")).rowCount).toBe(1);
    delete (stubs.salesforce as Partial<SystemStub>).writeBatch;
    expect(await writers.salesforce.sendBatch()).toBe(0);
    wait(61);
    await settle();
    expect(valuesOn("salesforce").city).toBe("Noida");
  });
});

describe("random edits on both sides", () => {
  it.each(Array.from({ length: 25 }, (_, i) => i + 1))("always ends equal, with the latest edit (seed %i)", async (seed) => {
    let state = seed * 7919;
    const random = (n: number) => (state = (state * 48271) % 2147483647) % n;
    const ids = ["r1", "r2", "r3"];
    for (const id of ids) stubs.salesforce.edit("contact", id, { ...base });
    await settle();

    const latest = new Map<string, string>();
    const inFlight: [Side, unknown][] = [];
    for (let step = 0; step < 80; step++) {
      wait(random(4) + 0.001);
      const side = SIDES[random(2)]!;
      const roll = random(10);
      if (roll < 5) {
        const id = ids[random(3)]!;
        const field = ["city", "phone"][random(2)]!;
        const value = `+${random(6)}`;
        if (valuesOn(side, id)[field] !== value) latest.set(`${id}.${field}`, value);
        stubs[side].edit("contact", id, { [field]: value });
      } else if (roll < 7) {
        await writers[side].sendBatch();
      } else {
        // Deliver a few waiting events at once, in any order, sometimes twice.
        const batch: [Side, unknown][] = [];
        for (let i = 0; i < 4 && inFlight.length; i++) {
          const event = inFlight.splice(random(inFlight.length), 1)[0]!;
          batch.push(event);
          if (random(4) === 0) batch.push(event);
        }
        await Promise.all(batch.map(([s, payload]) => processPayload(s, payload)));
      }
      for (const s of SIDES) for (const p of stubs[s].outgoing.splice(0)) inFlight.push([s, p]);
    }
    while (inFlight.length) {
      const [s, payload] = inFlight.splice(random(inFlight.length), 1)[0]!;
      await processPayload(s, payload);
    }
    await settle();

    for (const id of ids) expect(valuesOn("portal", id)).toEqual(valuesOn("salesforce", id));
    for (const [key, value] of latest) {
      const [id, field] = key.split(".") as [string, string];
      expect(valuesOn("portal", id)[field], key).toBe(value);
    }
    expect((await pool.query("SELECT 1 FROM outbox")).rowCount).toBe(0);
  });
});
