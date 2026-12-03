// All settings in one place. Every value has a default, so the service runs
// without a .env file; docker-compose.yml sets them explicitly for visibility.

function intFromEnv(name, fallback) {
  const raw = process.env[name];
  if (raw === undefined || raw === '') return fallback;
  const value = Number(raw);
  if (!Number.isInteger(value) || value <= 0) {
    throw new Error(`${name} must be a positive integer, got "${raw}"`);
  }
  return value;
}

export const config = Object.freeze({
  databaseUrl:
    process.env.DATABASE_URL ?? 'postgres://outbox:outbox@127.0.0.1:55432/outbox',
  receiverUrl: process.env.RECEIVER_URL ?? 'http://localhost:9000/events',
  apiPort: intFromEnv('API_PORT', 8080),
  workerConcurrency: intFromEnv('WORKER_CONCURRENCY', 50),
  receiverTimeoutMs: intFromEnv('RECEIVER_TIMEOUT_MS', 60_000),
});
