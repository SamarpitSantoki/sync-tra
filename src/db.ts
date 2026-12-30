import { readdir, readFile } from "node:fs/promises";
import pg from "pg";

export type Pool = pg.Pool;
export type Client = pg.PoolClient;

export function createPool(connectionString: string, max = 20): Pool {
  const pool = new pg.Pool({ connectionString, max, connectionTimeoutMillis: 5_000 });
  // A dropped connection without a listener crashes the process. The pool only listens
  // while a connection is idle. In use, the query fails too, so nothing is hidden here.
  pool.on("error", (error) => console.error("Idle database connection lost:", error.message));
  pool.on("connect", (client) => void client.on("error", () => {}));
  return pool;
}

/** True when the database itself is unavailable, not when a query is wrong. */
export function isDatabaseDown(error: unknown): boolean {
  const { code, message } = error as { code?: string; message?: string };
  if (code && /^(08...|57P0[123]|53300|ECONNREFUSED|ECONNRESET|ETIMEDOUT|EPIPE|ENOTFOUND|EAI_AGAIN|EHOSTUNREACH)$/.test(code)) {
    return true;
  }
  return /^(Connection terminated|timeout exceeded when trying to connect)/.test(message ?? "");
}

export async function inTransaction<T>(pool: Pool, work: (tx: Client) => Promise<T>): Promise<T> {
  const tx = await pool.connect();
  try {
    await tx.query("BEGIN");
    const result = await work(tx);
    await tx.query("COMMIT");
    return result;
  } catch (error) {
    await tx.query("ROLLBACK").catch(() => {});
    throw error;
  } finally {
    tx.release();
  }
}

/** Applies each file in migrations/ once, in name order. */
export async function migrate(pool: Pool): Promise<void> {
  const dir = new URL("../migrations/", import.meta.url);
  const files = (await readdir(dir)).filter((f) => f.endsWith(".sql")).sort();
  await inTransaction(pool, async (tx) => {
    await tx.query("SELECT pg_advisory_xact_lock(727001)");
    await tx.query("CREATE TABLE IF NOT EXISTS schema_migration (name text PRIMARY KEY)");
    for (const name of files) {
      const { rowCount } = await tx.query(
        "INSERT INTO schema_migration VALUES ($1) ON CONFLICT DO NOTHING",
        [name],
      );
      if (rowCount) await tx.query(await readFile(new URL(name, dir), "utf8"));
    }
  });
}
