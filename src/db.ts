import { readdir, readFile } from "node:fs/promises";
import pg from "pg";

export type Pool = pg.Pool;
export type Client = pg.PoolClient;

export const createPool = (connectionString: string): Pool => new pg.Pool({ connectionString });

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
