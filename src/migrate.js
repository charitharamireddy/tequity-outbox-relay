// Applies migrations/*.sql in filename order, each once, then exits.
// docker compose starts api and worker only after this exits with code 0.
import { readdir, readFile } from 'node:fs/promises';
import { pathToFileURL } from 'node:url';
import pg from 'pg';
import { config } from './config.js';

const MIGRATIONS_DIR = new URL('../migrations/', import.meta.url);
const CONNECT_ATTEMPTS = 30;
const MIGRATION_LOCK_ID = 727_001; // any fixed number; serialises concurrent migrate runs

function log(msg, extra = {}) {
  console.log(JSON.stringify({ component: 'migrate', msg, ...extra }));
}

// The healthcheck should mean Postgres is ready, but retry anyway in case it
// restarts right after becoming healthy.
async function connectWithRetry(connectionString) {
  for (let attempt = 1; ; attempt++) {
    const client = new pg.Client({ connectionString });
    try {
      await client.connect();
      return client;
    } catch (err) {
      await client.end().catch(() => {});
      if (attempt >= CONNECT_ATTEMPTS) throw err;
      log('postgres not ready, retrying', { attempt, error: err.message });
      await new Promise((resolve) => setTimeout(resolve, 1_000));
    }
  }
}

// Exported so tests can migrate their own test database.
export async function runMigrations(connectionString = config.databaseUrl) {
  const client = await connectWithRetry(connectionString);
  try {
    await client.query('SELECT pg_advisory_lock($1)', [MIGRATION_LOCK_ID]);
    await client.query(`
      CREATE TABLE IF NOT EXISTS schema_migrations (
        filename   text        PRIMARY KEY,
        applied_at timestamptz NOT NULL DEFAULT now()
      )`);

    const { rows } = await client.query('SELECT filename FROM schema_migrations');
    const applied = new Set(rows.map((row) => row.filename));
    // Only numbered migrations (001_name.sql): ignores editor/OS leftovers such as
    // macOS "._001_init.sql" metadata files.
    const files = (await readdir(MIGRATIONS_DIR)).filter((f) => /^\d+_[\w-]+\.sql$/.test(f)).sort();

    for (const file of files) {
      if (applied.has(file)) continue;
      const sql = await readFile(new URL(file, MIGRATIONS_DIR), 'utf8');
      // Each migration and its bookkeeping row commit together, or not at all.
      await client.query('BEGIN');
      try {
        await client.query(sql);
        await client.query('INSERT INTO schema_migrations (filename) VALUES ($1)', [file]);
        await client.query('COMMIT');
        log('applied', { file });
      } catch (err) {
        await client.query('ROLLBACK');
        throw new Error(`migration ${file} failed: ${err.message}`);
      }
    }
    log('up to date', { total: files.length });
  } finally {
    await client.end();
  }
}

// Run only when started as a program (node src/migrate.js), not when imported.
if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) {
  runMigrations().catch((err) => {
    log('failed', { error: err.message });
    process.exit(1);
  });
}
