// Talking to the dashboard backend: JSON requests and the live Server-Sent Events feed.
//
// Every request resolves (never throws): a network failure or a non-JSON answer becomes
// {ok: false, code: 'NETWORK' | 'BAD_RESPONSE', error: '...'} so views can show it like any
// other rejection.

const TIMEOUT_MS = 12000;

async function request(method, path, body, timeoutMs = TIMEOUT_MS) {
  const ctrl = new AbortController();
  const timer = setTimeout(() => ctrl.abort(), timeoutMs);
  try {
    const res = await fetch(path, {
      method,
      headers: body === undefined ? {} : { 'Content-Type': 'application/json' },
      body: body === undefined ? undefined : JSON.stringify(body),
      signal: ctrl.signal,
      cache: 'no-store',
    });
    let data;
    try { data = await res.json(); } catch (e) {
      return { ok: false, code: 'BAD_RESPONSE', error: `HTTP ${res.status}`, status: res.status };
    }
    if (data && typeof data === 'object' && !Array.isArray(data)) data.status = res.status;
    return data;
  } catch (e) {
    const code = e && e.name === 'AbortError' ? 'TIMEOUT' : 'NETWORK';
    return { ok: false, code, error: code === 'TIMEOUT' ? 'the dashboard did not answer in time'
      : 'the dashboard backend is not reachable', status: 0 };
  } finally {
    clearTimeout(timer);
  }
}

export const getJSON = (path, timeoutMs) => request('GET', path, undefined, timeoutMs);
export const postJSON = (path, body, timeoutMs) => request('POST', path, body, timeoutMs);

/**
 * Open the live feed. `handlers`: {hello, event, status}. `status(kind)` is called with
 * 'open', 'reconnecting' or 'lagged'. EventSource reconnects by itself and sends the
 * Last-Event-ID header, so the server replays only what was missed.
 */
export function openEvents(handlers) {
  let source = null;
  let closed = false;

  function connect() {
    source = new EventSource('/api/events');
    source.addEventListener('open', () => handlers.status && handlers.status('open'));
    source.addEventListener('hello', (e) => handlers.hello && handlers.hello(JSON.parse(e.data)));
    source.addEventListener('auction', (e) => {
      try { handlers.event(JSON.parse(e.data)); } catch (err) { console.error('bad event', err); }
    });
    source.addEventListener('lagged', () => {
      handlers.status && handlers.status('lagged');
      source.close();
      if (!closed) setTimeout(connect, 500);
    });
    source.addEventListener('error', () => {
      handlers.status && handlers.status('reconnecting');
      // readyState CLOSED means the browser gave up (for example a 503): try again ourselves.
      if (source.readyState === EventSource.CLOSED && !closed) {
        source.close();
        setTimeout(connect, 2000);
      }
    });
  }

  connect();
  return { close() { closed = true; if (source) source.close(); } };
}
