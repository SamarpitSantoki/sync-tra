import { z } from "zod";
import { OutageError, RateLimitedError, type Connector, type ListOptions, type RecordWrite } from "./connector.js";
import type { RecordType, Side } from "./fields.js";

/** Must stay well under the outbox lock of 60 seconds. */
const TIMEOUT_MS = 30_000;

const resultsSchema = z.object({
  results: z.array(z.union([
    z.object({ recordId: z.string(), ok: z.literal(true) }),
    z.object({ recordId: z.string(), ok: z.literal(false), error: z.string(), field: z.string().optional() }),
  ])),
});

const listSchema = z.object({
  records: z.array(z.object({
    recordId: z.string().min(1),
    values: z.record(z.string(), z.unknown()),
    deleted: z.boolean(),
    modifiedAt: z.coerce.date(),
  })),
});

/**
 * Talks to the stubs today. The portal's internal endpoint can follow the same
 * contract; Salesforce will need its own connector.
 */
export class HttpConnector implements Connector {
  constructor(readonly side: Side, private readonly baseUrl: string) {}

  async getRecord(type: RecordType, recordId: string) {
    const response = await this.request(`/records/${type}/${encodeURIComponent(recordId)}`);
    if (response.status === 404) return null;
    return z.record(z.string(), z.unknown()).parse(await this.json(response));
  }

  async writeBatch(type: RecordType, writes: RecordWrite[]) {
    const response = await this.request(`/records/${type}/batch`, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ writes }),
    });
    return resultsSchema.parse(await this.json(response)).results;
  }

  async listRecords(type: RecordType, { after, limit, modifiedSince }: ListOptions) {
    const query = new URLSearchParams({ after, limit: String(limit) });
    if (modifiedSince) query.set("modifiedSince", modifiedSince.toISOString());
    const response = await this.request(`/records/${type}?${query}`);
    return listSchema.parse(await this.json(response)).records;
  }

  private async request(path: string, init?: RequestInit): Promise<Response> {
    try {
      const response = await fetch(this.baseUrl + path, { ...init, signal: AbortSignal.timeout(TIMEOUT_MS) });
      if (response.status === 429) throw new RateLimitedError(`${this.side} says we are too fast`);
      if ([502, 503, 504].includes(response.status)) throw new OutageError(`${this.side} answered ${response.status}`);
      return response;
    } catch (error) {
      const code = (error as { cause?: { code?: string } }).cause?.code;
      if (code === "ECONNREFUSED" || code === "ENOTFOUND" || code === "EAI_AGAIN" || code === "UND_ERR_CONNECT_TIMEOUT") {
        throw new OutageError(`${this.side} cannot be reached: ${code}`);
      }
      throw error;
    }
  }

  private async json(response: Response): Promise<unknown> {
    if (!response.ok) throw new Error(`${this.side} answered ${response.status}: ${(await response.text()).slice(0, 200)}`);
    return response.json();
  }
}
