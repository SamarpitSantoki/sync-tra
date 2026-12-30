import { z } from "zod";

const list = z.string().transform((v) => v.split(",").map((s) => s.trim()).filter(Boolean)).pipe(z.array(z.string()).min(1));

const schema = z.object({
  ROLE: z.enum(["receiver", "worker", "all"]).default("all"),
  PORT: z.coerce.number().default(3000),
  DATABASE_URL: z.string(),
  REDIS_URL: z.string(),
  SALESFORCE_QUEUE: z.string().default("salesforce-ingest"),
  PORTAL_QUEUE: z.string().default("portal-ingest"),
  /** Comma separated, so a secret can be replaced without downtime. */
  SALESFORCE_WEBHOOK_SECRETS: list,
  PORTAL_WEBHOOK_SECRETS: list,
  SALESFORCE_URL: z.url(),
  PORTAL_URL: z.url(),
  SALESFORCE_SYNC_USER: z.string().toLowerCase(),
  PORTAL_SYNC_USER: z.string().toLowerCase(),
  CUSTOMER_STATUSES: list,
  /** Never exceeded, across all workers. Salesforce is assumed to allow 100. */
  SALESFORCE_REQUESTS_PER_SECOND: z.coerce.number().positive().default(85),
  SALESFORCE_BATCH_SIZE: z.coerce.number().int().min(1).max(200).default(200),
  OUTAGE_CHECK_SECONDS: z.coerce.number().positive().default(30),
  /** Raise to 1000 or 2000 only if we get close to the daily Salesforce quota. */
  SALESFORCE_SEND_WAIT_MS: z.coerce.number().int().nonnegative().default(0),
  /** Workers per queue. Each one handles up to 10 events at a time. */
  POLLERS_PER_QUEUE: z.coerce.number().int().positive().default(2),
  /** Silence only matters while people work, Monday to Friday. */
  BUSINESS_TIME_ZONE: z.string().default("UTC"),
  BUSINESS_START_HOUR: z.coerce.number().default(9),
  BUSINESS_END_HOUR: z.coerce.number().default(18),
  /** Local hour the nightly comparison starts, in BUSINESS_TIME_ZONE. */
  NIGHTLY_HOUR: z.coerce.number().int().min(0).max(20).default(2),
  /** Leave on "report" for the first two weeks, then switch to "repair". */
  NIGHTLY_MODE: z.enum(["report", "repair"]).default("report"),
});
export type Settings = z.infer<typeof schema>;

export const loadSettings = (env = process.env): Settings => schema.parse(env);
