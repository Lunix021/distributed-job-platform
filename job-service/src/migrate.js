const fs = require("fs");
const path = require("path");

async function runMigrations(pool) {
  const migrationPath = path.resolve(__dirname, "../../db/migrations/002-reliability-engine.sql");
  if (!fs.existsSync(migrationPath)) {
    throw new Error(`Required migration file is missing: ${migrationPath}`);
  }

  const sql = fs.readFileSync(migrationPath, "utf8");
  const client = await pool.connect();
  try {
    await client.query(sql);
    console.log("[Migration] Migration 002-reliability-engine applied or already up-to-date.");
  } catch (err) {
    await client.query("ROLLBACK").catch(() => {});
    console.error("[Migration] Error applying migration 002:", err.message);
    throw err;
  } finally {
    client.release();
  }
}

module.exports = { runMigrations };
