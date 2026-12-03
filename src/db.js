import pg from 'pg';
import { config } from './config.js';

// Each process (api or worker) creates one pool sized to how many queries it
// runs at the same time.
//   applicationName                shows up in pg_stat_activity (who holds what)
//   idleInTransactionTimeoutMs     Postgres ends a session that sits inside an
//                                  open transaction longer than this: the bound
//                                  on how long a stuck worker can hold a lock
export function createPool({
  max,
  connectionString = config.databaseUrl,
  applicationName,
  idleInTransactionTimeoutMs,
}) {
  const pool = new pg.Pool({
    connectionString,
    max,
    connectionTimeoutMillis: 5_000,
    keepAlive: true,
    application_name: applicationName,
    idle_in_transaction_session_timeout: idleInTransactionTimeoutMs,
  });

  // An idle connection can fail (e.g. Postgres restarted). Without this handler
  // the error would crash the process; the pool simply replaces the connection.
  pool.on('error', (err) => {
    console.error(JSON.stringify({ msg: 'idle db connection error', error: err.message }));
  });

  return pool;
}
