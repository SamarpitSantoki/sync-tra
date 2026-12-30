import { createPool, migrate } from "./db.js";

const url = process.env.DATABASE_URL;
if (!url) throw new Error("DATABASE_URL is not set");
const pool = createPool(url);
await migrate(pool);
await pool.end();
console.log("Migrations applied");
