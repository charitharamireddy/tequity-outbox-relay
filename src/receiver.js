// The only code that talks to the downstream endpoint.
// Sends one event and classifies what happened. The receiver is NOT idempotent,
// so what matters is whether it could have saved the event:
//
//   outcome     reason          receiver saved it?   what the worker does
//   ---------   -------------   ------------------   --------------------------------
//   delivered   ok              yes (2xx)            mark delivered
//   retry       http_status     no  (5xx, 4xx, 3xx)  retry this user after backoff
//   retry       rate_limited    no  (429)            this user waits Retry-After, others continue
//   retry       unreachable     no  (no connection)  retry after backoff; pause all slots briefly
//   unknown     timeout         MAYBE                retry (at-least-once), count as uncertain
//   unknown     connection_lost MAYBE                retry (at-least-once), count as uncertain

// Errors raised before the request is sent: the receiver cannot have it.
const NOT_SENT_CODES = new Set([
  'ECONNREFUSED',
  'ENOTFOUND',
  'EAI_AGAIN',
  'EHOSTUNREACH',
  'ENETUNREACH',
  'UND_ERR_CONNECT_TIMEOUT',
]);

const DEFAULT_RETRY_AFTER_MS = 1_000;

// Retry-After is a whole number of seconds (per the assignment). Anything
// missing or unparsable falls back to 1 s.
export function parseRetryAfter(header) {
  if (header === null || header === undefined || header.trim() === '') return DEFAULT_RETRY_AFTER_MS;
  const seconds = Number(header);
  if (!Number.isFinite(seconds) || seconds < 0) return DEFAULT_RETRY_AFTER_MS;
  return Math.round(seconds * 1000);
}

export async function sendToReceiver(url, payload, timeoutMs) {
  let res;
  try {
    res = await fetch(url, {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: payload, // the stored original text, unchanged
      // Following a 302/303 would turn the POST into a GET: treat 3xx as "not saved".
      redirect: 'manual',
      // Long timeout: a slow answer is "still coming". Giving up early is the most
      // common way a non-idempotent receiver ends up with duplicates.
      signal: AbortSignal.timeout(timeoutMs),
    });
  } catch (err) {
    const code = err.cause?.code ?? err.name;
    if (NOT_SENT_CODES.has(code)) {
      return { outcome: 'retry', reason: 'unreachable', error: `receiver unreachable (${code})` };
    }
    if (err.name === 'TimeoutError') {
      return { outcome: 'unknown', reason: 'timeout', error: `no answer within ${timeoutMs} ms` };
    }
    return { outcome: 'unknown', reason: 'connection_lost', error: `connection lost (${code})` };
  }

  // Read the body so the connection can be reused. The status line has already
  // told us the outcome, so a failure here does not change it.
  await res.arrayBuffer().catch(() => {});

  if (res.status >= 200 && res.status < 300) {
    return { outcome: 'delivered', reason: 'ok', status: res.status };
  }
  if (res.status === 429) {
    return {
      outcome: 'retry',
      reason: 'rate_limited',
      status: 429,
      error: 'HTTP 429',
      retryAfterMs: parseRetryAfter(res.headers.get('retry-after')),
    };
  }
  return { outcome: 'retry', reason: 'http_status', status: res.status, error: `HTTP ${res.status}` };
}
