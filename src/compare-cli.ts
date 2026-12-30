import { createPool } from "./db.js";
import { loadSettings } from "./settings.js";

// compare: shows recent runs and what the last one found. compare now: starts a full one.
const [action = "show"] = process.argv.slice(2);
const settings = loadSettings();
const pool = createPool(settings.DATABASE_URL);
try {
  if (action === "now") {
    const repair = settings.NIGHTLY_MODE === "repair";
    const { rows } = await pool.query(
      `INSERT INTO comparison_run (kind, repair, reason, requested_at, next_try_at)
       VALUES ('nightly', $1, 'Started by hand', now(), now()) RETURNING id`, [repair]);
    console.log(`Run #${rows[0].id} will start within 10 seconds, mode: ${settings.NIGHTLY_MODE}`);
  } else if (action === "show") {
    const { rows: runs } = await pool.query("SELECT * FROM comparison_run ORDER BY id DESC LIMIT 5");
    if (!runs.length) console.log("No comparisons yet");
    for (const r of runs) {
      const state = r.finished_at ? (r.error ? "gave up" : "done") : r.started_at ? "running" : "waiting";
      console.log(`#${r.id}  ${r.kind}  ${state}  ${r.reason}  ${r.checked} records read${r.error ? `  ${r.error}` : ""}`);
    }
    const { rows } = await pool.query(
      `SELECT * FROM comparison_difference WHERE run_id = $1
       ORDER BY cause IN ('conflict', 'unknown_record', 'missing') DESC, id LIMIT 100`, [runs[0]?.id ?? null]);
    if (rows.length) console.log("\nLast run, first 100 differences:");
    for (const d of rows) {
      console.log(`${d.cause}  ${d.side}  ${d.record_id}  ${d.field}  ours ${JSON.stringify(d.stored)}  theirs ${JSON.stringify(d.actual)}  ${d.action ?? "reported"}`);
    }
  } else {
    console.error("Usage: compare | compare now");
    process.exitCode = 1;
  }
} finally {
  await pool.end();
}
