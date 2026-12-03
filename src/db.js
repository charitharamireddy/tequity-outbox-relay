import pg from 'pg';
import { config } from './config.js';

// Each process (api or worker) creates one pool sized to how many queries it
// runs at the same time.
export function createPool({ max, connectionString = config.databaseUrl }) {
  const pool = new pg.Pool({
    connectionString,
    max,
    connectionTimeoutMillis: 5_000,
    keepAlive: true,
  });

  // An idle connection can fail (e.g. Postgres restarted). Without this handler
  // the error would crash the process; the pool simply replaces the connection.
  pool.on('error', (err) => {
    console.error(JSON.stringify({ msg: 'idle db connection error', error: err.message }));
  });

  return pool;
}
