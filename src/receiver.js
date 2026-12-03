// Sends ONE event to the endpoint (POST localhost:9000/events) and reports what
// happened. This is the only code that talks to the endpoint.
//
// The endpoint is NOT idempotent (it saves repeats), so the question that matters
// is: could it have saved the event?
//
//   endpoint answer              saved?   we return
//   ---------------------------  -------  ------------------------------------------
//   2xx                          yes      outcome 'delivered'
//   429                          no       outcome 'retry', retryAfterMs from Retry-After
//   any other status (5xx, 4xx,  no       outcome 'retry'
//     3xx, which is not followed)
//   could not connect            no       outcome 'retry', reason 'unreachable'
//   no answer in time            MAYBE    outcome 'unknown', reason 'timeout'
//   connection lost mid-request  MAYBE    outcome 'unknown', reason 'connection_lost'
//
// 'unknown' is retried too (at-least-once), and the worker records it as a
// possible duplicate.

// Connection errors that happen BEFORE the request is sent: the endpoint cannot
// have the event, so a retry is safe.
const NOT_SENT_CODES = new Set([
  'ECONNREFUSED',
  'ENOTFOUND',
  'EAI_AGAIN',
  'EHOSTUNREACH',
  'ENETUNREACH',
  'UND_ERR_CONNECT_TIMEOUT',
]);

// Retry-After is a whole number of seconds. Missing or invalid: wait 1 second.
export function parseRetryAfter(header) {
  const text = (header ?? '').trim();
  const seconds = Number(text);
  if (text === '' || !Number.isFinite(seconds) || seconds < 0) return 1_000;
  return Math.round(seconds * 1000);
}

export async function sendToReceiver(url, payload, timeoutMs) {
  let res;
  try {
    res = await fetch(url, {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: payload, // the stored original text, unchanged
      // Following a 302/303 would turn the POST into a GET, so we don't follow redirects.
      redirect: 'manual',
      // A slow answer is "still coming", so we wait long. Giving up early is the
      // most common way a non-idempotent endpoint ends up with duplicates.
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

  // Read the response body so the connection can be reused. The status code has
  // already told us the outcome, so a failure while reading changes nothing.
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
