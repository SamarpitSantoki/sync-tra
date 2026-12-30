import { execFile, spawn } from "node:child_process";
import { promisify } from "node:util";
import { SetQueueAttributesCommand, GetQueueUrlCommand, SQSClient } from "@aws-sdk/client-sqs";
import { createPool } from "../db.js";
import type { Side } from "../fields.js";

const COMPOSE = ["compose", "-p", "sync-tra-demo", "-f", "docker-compose.yml", "-f", "docker-compose.demo.yml"];
const LOCALSTACK = "http://localhost:14566";
const STUBS: Record<Side, string> = { salesforce: "http://localhost:14001", portal: "http://localhost:14002" };
const QUEUES: Record<Side, string> = { salesforce: "salesforce-ingest", portal: "portal-ingest" };
export const SIDES: Side[] = ["salesforce", "portal"];
/** SQS holds each message this long, so you can see it in the queue. */
export const QUEUE_DELAY_SECONDS = 2;

/** Shows Docker's own output, for the slow start. */
export function composeLoud(...args: string[]): Promise<void> {
  return new Promise((resolve, reject) => {
    const child = spawn("docker", [...COMPOSE, ...args], { stdio: "inherit" });
    child.on("error", reject);
    child.on("exit", (code) => (code === 0 ? resolve() : reject(new Error(`docker compose ${args[0]} failed`))));
  });
}
const run = promisify(execFile);
export const compose = (...args: string[]) => run("docker", [...COMPOSE, ...args]);

export async function stubPost(side: Side, path: string, body: unknown = {}): Promise<void> {
  const response = await fetch(STUBS[side] + path, {
    method: "POST", headers: { "content-type": "application/json" }, body: JSON.stringify(body),
  });
  if (!response.ok) throw new Error(`${side} stub: ${path} answered ${response.status}`);
}

export interface QueueItem {
  id: string;
  eventId: string;
  recordId: string;
  changes: Record<string, unknown>;
  fromSync: boolean;
  taken: boolean;
}
export interface Pending {
  recordId: string;
  side: Side;
  fields: string[];
  sending: boolean;
  waitingSince: string;
}
export interface Decision {
  id: string;
  recordId: string;
  source: Side;
  eventId: string;
  field: string;
  oldValue: unknown;
  newValue: unknown;
  outcome: string;
}
export interface Call { at: number; kind: string; status: number; recordIds: string[] }
export interface SystemState {
  down: boolean;
  records: Record<string, Record<string, unknown> | null>;
  calls: Call[];
  webhooks: { at: number; payload: Record<string, unknown> }[];
}
export interface Snapshot {
  systems: Record<Side, SystemState>;
  queues: Record<Side, QueueItem[]>;
  outbox: Pending[];
  decisions: Decision[];
  events: { source: Side; eventId: string }[];
  outages: Side[];
}

/** Reads the real state of the running stack. Changes nothing. */
export class StackView {
  private readonly pool = createPool("postgres://postgres@localhost:15432/sync");
  private readonly sqs = new SQSClient({
    endpoint: LOCALSTACK, region: "us-east-1", credentials: { accessKeyId: "test", secretAccessKey: "test" },
  });
  private queueUrls!: Record<Side, string>;

  async prepare(): Promise<void> {
    const open = async (side: Side) => {
      const { QueueUrl } = await this.sqs.send(new GetQueueUrlCommand({ QueueName: QUEUES[side] }));
      await this.sqs.send(new SetQueueAttributesCommand({ QueueUrl, Attributes: { DelaySeconds: String(QUEUE_DELAY_SECONDS) } }));
      return QueueUrl!;
    };
    this.queueUrls = { salesforce: await open("salesforce"), portal: await open("portal") };
  }

  close = () => this.pool.end();

  async read(ids: string[]): Promise<Snapshot> {
    const query = <T extends object>(sql: string) => this.pool.query<T>(sql, [ids]).then((r) => r.rows);
    const [salesforce, portal, sfQueue, portalQueue, outbox, decisions, events, outages] = await Promise.all([
      this.system("salesforce", ids), this.system("portal", ids), this.queue("salesforce", ids), this.queue("portal", ids),
      query<Pending>(
        `SELECT record_id AS "recordId", side, fields || sending AS fields, claim_id IS NOT NULL AS sending,
           waiting_since::text AS "waitingSince"
         FROM outbox WHERE record_id = ANY ($1) AND cardinality(fields || sending) > 0 ORDER BY waiting_since, record_id`),
      query<Decision>(
        `SELECT id, record_id AS "recordId", source, event_id AS "eventId", field,
           old_value AS "oldValue", new_value AS "newValue", outcome
         FROM change_log WHERE record_id = ANY ($1) ORDER BY id`),
      query<{ source: Side; eventId: string }>(
        `SELECT source, event_id AS "eventId" FROM inbound_event WHERE record_id = ANY ($1) ORDER BY received_at`),
      this.pool.query<{ side: Side }>("SELECT side FROM side_outage").then((r) => r.rows.map((o) => o.side)),
    ]);
    return { systems: { salesforce, portal }, queues: { salesforce: sfQueue, portal: portalQueue }, outbox, decisions, events, outages };
  }

  private async system(side: Side, ids: string[]): Promise<SystemState> {
    const response = await fetch(`${STUBS[side]}/state?ids=${ids.join(",")}`);
    return (await response.json()) as SystemState;
  }

  /** LocalStack can list a queue without taking messages from it. Real SQS cannot. */
  private async queue(side: Side, ids: string[]): Promise<QueueItem[]> {
    const url = `${LOCALSTACK}/_aws/sqs/messages?ShowInvisible=true&ShowDelayed=true&QueueUrl=${encodeURIComponent(this.queueUrls[side])}`;
    const response = await fetch(url, { headers: { accept: "application/json" } });
    const body = (await response.json()) as {
      ReceiveMessageResponse?: { ReceiveMessageResult?: { Message?: RawMessage | RawMessage[] } | null };
    };
    const messages = [body.ReceiveMessageResponse?.ReceiveMessageResult?.Message ?? []].flat();
    return messages.map((m) => {
      const event = JSON.parse(m.Body) as { eventId: string; recordId: string; changes: Record<string, unknown>; actor: string };
      return {
        id: m.MessageId, eventId: event.eventId, recordId: event.recordId, changes: event.changes,
        fromSync: event.actor === "sync@service.example",
        taken: m.Attribute.some((a) => a.Name === "IsVisible" && a.Value === "false"),
      };
    }).filter((m) => ids.includes(m.recordId));
  }
}
interface RawMessage { MessageId: string; Body: string; Attribute: { Name: string; Value: string }[] }
