// The only code that talks to the downstream endpoint.
// Sends one event and classifies what happened:
//   delivered -> receiver answered 2xx: saved
//   retry     -> receiver definitely did NOT save it (500, 429, other status,
//                or we could not even connect): safe to send again
//   unknown   -> the request may have reached the receiver but we got no answer
//                (timeout, connection reset): it MAY be saved. We still retry
//                (at-least-once) and log it as a possible duplicate.

// Errors that happen before the request is sent: the receiver cannot have it.
const NOT_SENT_CODES = new Set([
  'ECONNREFUSED',
  'ENOTFOUND',
  'EAI_AGAIN',
  'EHOSTUNREACH',
  'ENETUNREACH',
  'UND_ERR_CONNECT_TIMEOUT',
]);

const DEFAULT_RETRY_AFTER_MS = 1_000;

// Retry-After is a whole number of seconds (per the assignment).
export function parseRetryAfter(header) {
  const seconds = Number(header);
  if (header === null || header === '' || !Number.isFinite(seconds) || seconds < 0) {
    return DEFAULT_RETRY_AFTER_MS;
  }
  return Math.round(seconds * 1000);
}

export async function sendToReceiver(url, payload, timeoutMs) {
  let res;
  try {
    res = await fetch(url, {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: payload, // the stored original text, unchanged
      // Long timeout: a slow answer is "still coming", and giving up early is
      // the main way a non-idempotent receiver ends up with duplicates.
      signal: AbortSignal.timeout(timeoutMs),
    });
  } catch (err) {
    const code = err.cause?.code ?? err.name;
    if (NOT_SENT_CODES.has(code)) {
      return { outcome: 'retry', error: `connection failed (${code})` };
    }
    return { outcome: 'unknown', error: `no response (${code})` };
  }

  // Read the body so the connection can be reused. A failure here does not
  // change the outcome: the status line already told us the result.
  await res.arrayBuffer().catch(() => {});

  if (res.status >= 200 && res.status < 300) {
    return { outcome: 'delivered', status: res.status };
  }
  if (res.status === 429) {
    return {
      outcome: 'retry',
      status: 429,
      error: 'HTTP 429',
      retryAfterMs: parseRetryAfter(res.headers.get('retry-after')),
    };
  }
  return { outcome: 'retry', status: res.status, error: `HTTP ${res.status}` };
}
