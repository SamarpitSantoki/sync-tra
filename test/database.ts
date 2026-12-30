import { createPool, migrate, type Pool } from "../src/db.js";

export const postgresUrl = process.env.TEST_POSTGRES_URL ?? "postgres://postgres@localhost:5432";

/** Each test file has its own database, so files can run side by side. */
export async function openTestDatabase(name: string): Promise<Pool> {
  const admin = createPool(`${postgresUrl}/postgres`);
  await admin.query(`CREATE DATABASE ${name}`).catch((error: { code?: string }) => {
    if (error.code !== "42P04") throw error; // Already exists.
  });
  await admin.end();
  const pool = createPool(`${postgresUrl}/${name}`);
  await migrate(pool);
  return pool;
}
