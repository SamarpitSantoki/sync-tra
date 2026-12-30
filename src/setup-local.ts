import { SQSClient } from "@aws-sdk/client-sqs";
import { createPool, migrate } from "./db.js";
import { createQueueWithDeadLetters } from "./queue.js";
import { loadSettings } from "./settings.js";

// Creates the tables and the LocalStack queues. Safe to run again.
if (!process.env.AWS_ENDPOINT_URL) throw new Error("AWS_ENDPOINT_URL is not set. This script is for LocalStack only.");
const settings = loadSettings();
const pool = createPool(settings.DATABASE_URL);
await migrate(pool);
await pool.end();
const sqs = new SQSClient({});
for (const name of [settings.SALESFORCE_QUEUE, settings.PORTAL_QUEUE]) await createQueueWithDeadLetters(sqs, name);
console.log("Tables and queues are ready");
