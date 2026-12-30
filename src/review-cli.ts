import { SQSClient } from "@aws-sdk/client-sqs";
import { createPool } from "./db.js";
import { Queue } from "./queue.js";
import { dismiss, listOpen, retry } from "./review.js";
import { loadSettings } from "./settings.js";

const [action = "list", id] = process.argv.slice(2);
const settings = loadSettings();
const pool = createPool(settings.DATABASE_URL);
try {
  if (action === "list") {
    const items = await listOpen(pool);
    if (!items.length) console.log("Nothing to review");
    for (const i of items) {
      console.log(`#${i.id}  ${i.kind}  ${i.source}  ${i.record_id}  ${i.reason}  ${JSON.stringify(i.event.changes)}`);
    }
  } else if ((action === "retry" || action === "dismiss") && id && /^\d+$/.test(id)) {
    const sqs = new SQSClient({});
    const done = action === "dismiss" ? await dismiss(pool, id) : await retry(pool, {
      salesforce: await Queue.open(sqs, settings.SALESFORCE_QUEUE),
      portal: await Queue.open(sqs, settings.PORTAL_QUEUE),
    }, id);
    console.log(done ? `#${id} ${action === "retry" ? "is back on the queue" : "was dismissed"}` : `#${id} is not open`);
    if (!done) process.exitCode = 1;
  } else {
    console.error("Usage: review list | retry <id> | dismiss <id>");
    process.exitCode = 1;
  }
} finally {
  await pool.end();
}
