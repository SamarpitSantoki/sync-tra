import { afterAll, beforeAll, beforeEach, expect, it } from "vitest";
import { Comparison, requestCatchUp } from "../src/comparison.js";
import type { SyncConfig } from "../src/config.js";
import type { Pool } from "../src/db.js";
import { SyncEngine } from "../src/engine.js";
import { parseEvent, type ChangeEvent } from "../src/events.js";
import type { Side } from "../src/fields.js";
import { beat } from "../src/health.js";
import { OutboxWriter } from "../src/outbox.js";
import { SystemStub } from "../src/stubs/system-stub.js";
import { openTestDatabase } from "./database.js";

const SIDES: Side[] = ["salesforce", "portal"];
const SYNC_USER = "sync@service.example";
const base = { fullName: "Asha Rao", customerId: "a1", phone: "+911", city: "Pune" };

let pool: Pool;
let time: number;
let alerts: string[];
let stubs: Record<Side, SystemStub>;
let queued: ChangeEvent[];
let config: SyncConfig;
let engine: SyncEngine;
let writers: OutboxWriter[];

const now = () => new Date(time);
const wait = (minutes: number) => void (time += minutes * 60_000);
const cities = (id = "c1") => SIDES.map((s) => stubs[s].records.get(id)?.values.city);

beforeAll(async () => void (pool = await openTestDatabase("sync_comparison_test")));
afterAll(() => pool.end());
beforeEach(async () => {
  await pool.query(`TRUNCATE sync_record, inbound_event, change_log, outbox, sent_write, review_item,
    comparison_run, comparison_difference, receiver_health, side_outage`);
  time = Date.parse("2026-11-02T01:00:00Z");
  alerts = [];
  queued = [];
  config = {
    syncUsers: { salesforce: SYNC_USER, portal: SYNC_USER },
    customerStatuses: new Set(["active"]),
    sendWaitMs: { salesforce: 0, portal: 0 },
    now,
    alert: (message) => void alerts.push(message),
  };
  stubs = {
    salesforce: new SystemStub("salesforce", SYNC_USER, now),
    portal: new SystemStub("portal", SYNC_USER, now),
  };
  engine = new SyncEngine(pool, stubs, config);
  writers = SIDES.map((s) => new OutboxWriter(pool, stubs[s], config));
  stubs.salesforce.edit("contact", "c1", base);
  await settle();
  wait(10);
});

function comparison(nightlyRepair = true): Comparison {
  const queue = { send: async (events: ChangeEvent[]) => void queued.push(...events) };
  return new Comparison({
    pool, connectors: stubs, engine, queues: { salesforce: queue, portal: queue }, config,
    nightlyRepair, nightlyHour: 2, timeZone: "UTC",
  });
}
async function settle() {
  for (let i = 0; i < 20; i++) {
    const before = queued.length + SIDES.reduce((n, s) => n + stubs[s].outgoing.length, 0);
    for (const event of queued.splice(0)) await engine.process(event);
    for (const s of SIDES) for (const p of stubs[s].outgoing.splice(0)) await engine.process(parseEvent(s, p, now()));
    time += 1_000;
    let sent = 0;
    for (const w of writers) sent += await w.sendBatch();
    if (!before && !sent) return;
  }
  throw new Error("Never settled");
}
async function nightly(repair = true) {
  time = Math.max(time, Date.parse("2026-11-02T02:10:00Z"));
  const job = comparison(repair);
  await job.scheduleNightly();
  expect(await job.runNext()).toBe(true);
  await settle();
  const { rows } = await pool.query(
    "SELECT cause, side, field, action FROM comparison_difference WHERE run_id = (SELECT max(id) FROM comparison_run) ORDER BY id");
  return rows.map((r) => [r.cause, r.side, r.field, r.action].join(" "));
}
/** An edit whose webhook never reaches us. */
function lost(side: Side, id: string, values: Record<string, string | boolean>) {
  stubs[side].muted = true;
  stubs[side].edit("contact", id, values);
  stubs[side].muted = false;
}

it("finds nothing when all is well, and runs once a night", async () => {
  expect(await nightly()).toEqual([]);
  const job = comparison();
  await job.scheduleNightly();
  expect(await job.runNext()).toBe(false);
  expect(alerts).toEqual([]);
});

it("repairs missed edits, new records and deletes, from either side", async () => {
  lost("salesforce", "c1", { city: "Noida" });
  lost("salesforce", "c2", { ...base, fullName: "New" });
  lost("portal", "c1", { phone: "+922" });
  stubs.salesforce.edit("contact", "c3", base);
  await settle();
  wait(5);
  lost("salesforce", "c3", { deleted: true });
  wait(10);
  expect(await nightly()).toEqual([
    "missed salesforce city repaired", "missed salesforce * repaired",
    "missed salesforce deleted repaired", "missed portal phone repaired",
  ]);
  expect(cities()).toEqual(["Noida", "Noida"]);
  expect(stubs.salesforce.records.get("c1")!.values.phone).toBe("+922");
  expect(stubs.portal.records.get("c2")!.values.fullName).toBe("New");
  expect(stubs.portal.records.get("c3")!.values.deleted).toBe(true);
  wait(24 * 60);
  expect(await nightly()).toEqual([]);
});

it("only reports when repair is off", async () => {
  lost("salesforce", "c1", { city: "Noida" });
  wait(10);
  expect(await nightly(false)).toEqual(["missed salesforce city "]);
  expect(cities()).toEqual(["Noida", "Pune"]);
});

it("keeps the later edit when both sides changed one field, and says so", async () => {
  lost("portal", "c1", { city: "Agra" });
  wait(5);
  lost("salesforce", "c1", { city: "Noida" });
  wait(10);
  expect(await nightly()).toEqual(["conflict salesforce city repaired", "conflict portal city repaired"]);
  expect(cities()).toEqual(["Noida", "Noida"]);
  expect(alerts).toEqual(["Comparison found records to look at"]);
});

it("sends a write again that never arrived, and never reverts the edit", async () => {
  stubs.salesforce.refuse = (field) => (field === "city" ? "not allowed" : undefined);
  stubs.portal.edit("contact", "c1", { city: "Noida" });
  await settle();
  wait(10);
  stubs.salesforce.edit("contact", "c1", { phone: "+933" }); // Makes the Salesforce record look newer.
  await settle();
  wait(10);
  stubs.salesforce.refuse = () => undefined;
  expect(await nightly()).toEqual(["unsent salesforce city sent_again"]);
  expect(cities()).toEqual(["Noida", "Noida"]);
});

it("reports, but never touches, missing records, portal-only records and hidden fields", async () => {
  stubs.portal.records.delete("c1");
  lost("portal", "p1", { ...base });
  const list = stubs.salesforce.listRecords.bind(stubs.salesforce);
  // The sync user can no longer see the city field.
  stubs.salesforce.listRecords = async (type, options) =>
    (await list(type, options)).map(({ values: { city, ...values }, ...r }) => ({ ...r, values }));
  wait(10);
  expect((await nightly()).sort()).toEqual(["missing portal * none", "unknown_record portal * none"]);
  expect(stubs.salesforce.records.has("p1")).toBe(false);
  expect(stubs.portal.records.has("c1")).toBe(false);
});

it("catches up after the receiver was down, looking only at that period", async () => {
  const healthy = async () => {};
  await beat(pool, healthy, now(), true);
  lost("salesforce", "old", base);
  wait(60);
  await beat(pool, healthy, now());
  expect((await pool.query("SELECT 1 FROM comparison_run")).rowCount).toBe(1);
  await pool.query("TRUNCATE comparison_run, comparison_difference, side_outage");
  wait(1);
  await expect(beat(pool, async () => { throw new Error("queue is down"); }, now())).rejects.toThrow();
  lost("salesforce", "c1", { city: "Noida" });
  wait(30);
  await beat(pool, healthy, now());
  await beat(pool, healthy, now());
  const { rows } = await pool.query("SELECT kind, reason, since FROM comparison_run");
  expect(rows).toEqual([{ kind: "catch_up", reason: "Receiver could not queue events", since: new Date(time - 46 * 60_000) }]);
  expect(await comparison(false).runNext()).toBe(true);
  await settle();
  expect(cities()).toEqual(["Noida", "Noida"]);
  expect(stubs.portal.records.has("old")).toBe(false);
});

it("waits out an outage, then catches up once the system is back", async () => {
  await requestCatchUp(pool, now(), now(), "test");
  stubs.salesforce.down = true;
  const job = comparison();
  await job.runNext();
  expect(await job.runNext()).toBe(false);
  expect(alerts).toEqual(["Comparison failed, will try again"]);
  stubs.portal.edit("contact", "c1", { phone: "+944" });
  await settle();
  lost("salesforce", "c1", { city: "Noida" });
  wait(6);
  stubs.salesforce.down = false;
  await settle();
  while (await job.runNext());
  await settle();
  expect(cities()).toEqual(["Noida", "Noida"]);
  const { rows } = await pool.query("SELECT reason, error FROM comparison_run WHERE finished_at IS NOT NULL ORDER BY id");
  expect(rows).toEqual([{ reason: "test", error: null }, { reason: "salesforce was down", error: null }]);
});

it("runs one comparison at a time", async () => {
  await requestCatchUp(pool, now(), now(), "one");
  let release = () => {};
  const list = stubs.salesforce.listRecords.bind(stubs.salesforce);
  const blocked = new Promise<void>((resolve) => (release = resolve));
  stubs.salesforce.listRecords = async (...args) => (await blocked, list(...args));
  const first = comparison().runNext();
  await expect.poll(async () => (await pool.query("SELECT 1 FROM comparison_run WHERE started_at IS NOT NULL")).rowCount).toBe(1);
  expect(await comparison().runNext()).toBe(false);
  release();
  expect(await first).toBe(true);
});
