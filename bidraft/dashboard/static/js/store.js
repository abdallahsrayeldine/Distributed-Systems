// Shared page state: the latest snapshot from /api/state, the current user, the event ticker.
//
// Views never fetch on their own; app.js polls and pushes into the store, and views subscribe.
// The browser keeps nothing that matters: balances, prices and auctions all come from the nodes.

const listeners = new Set();

export const store = {
  snapshot: null,          // last /api/state answer
  metrics: null,           // last /api/metrics answer (admin view)
  backendOk: true,         // false while the dashboard backend itself cannot be reached
  user: '',                // acting user name
  feed: 'connecting',      // 'open' | 'reconnecting' | 'connecting' | 'lagged'
  events: [],              // newest first: {key, ev, at, quiet}
  extended: new Map(),     // auction id -> {deadline, at} of the latest anti-sniping extension
  flash: new Set(),        // auction ids to animate on the next render
};

export function subscribe(fn) {
  listeners.add(fn);
  return () => listeners.delete(fn);
}

export function emit(reason) {
  for (const fn of listeners) {
    try { fn(reason); } catch (e) { console.error('listener failed', e); }
  }
}

const MAX_EVENTS = 80;

export function addEvent(entry) {
  store.events.unshift(entry);
  if (store.events.length > MAX_EVENTS) store.events.length = MAX_EVENTS;
}

// ------------------------------------------------------------ user name and remembered maxima

const USER_KEY = 'bidraft.user';
const MAXES_KEY = 'bidraft.maxes';
export const USER_RE = /^[A-Za-z0-9_.-]{1,32}$/;

export function loadUser() {
  try { return localStorage.getItem(USER_KEY) || ''; } catch (e) { return ''; }
}

export function saveUser(name) {
  store.user = name;
  try { localStorage.setItem(USER_KEY, name); } catch (e) { /* storage blocked */ }
}

/** The maximum this browser's user last gave on an auction (the cluster never reveals it). */
export function myMax(user, auctionId) {
  try {
    const all = JSON.parse(localStorage.getItem(MAXES_KEY) || '{}');
    return (all[user] || {})[auctionId] || null;
  } catch (e) { return null; }
}

export function rememberMax(user, auctionId, value) {
  try {
    const all = JSON.parse(localStorage.getItem(MAXES_KEY) || '{}');
    all[user] = all[user] || {};
    all[user][auctionId] = Math.max(value, all[user][auctionId] || 0);
    localStorage.setItem(MAXES_KEY, JSON.stringify(all));
  } catch (e) { /* storage blocked: the card just does not show the hint */ }
}
