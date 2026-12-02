// Small helpers shared by every view: DOM building, formatting, clocks, debouncing.
//
// User-supplied text (item names, user names) is only ever put into the page with
// textContent (through `h`), never innerHTML, so a hostile item name cannot inject markup.

/** Create an element: h('div', {class: 'x', onclick: fn, dataset: {id: 1}}, 'text', child...). */
export function h(tag, attrs, ...children) {
  const el = document.createElement(tag);
  for (const [key, value] of Object.entries(attrs || {})) {
    if (value === null || value === undefined || value === false) continue;
    if (key === 'class') el.className = value;
    else if (key === 'dataset') Object.assign(el.dataset, value);
    else if (key.startsWith('on') && typeof value === 'function') {
      el.addEventListener(key.slice(2).toLowerCase(), value);
    } else if (value === true) el.setAttribute(key, '');
    else el.setAttribute(key, String(value));
  }
  append(el, children);
  return el;
}

/** Append strings, numbers, nodes and nested arrays to `el`. */
export function append(el, children) {
  for (const child of children.flat(Infinity)) {
    if (child === null || child === undefined || child === false) continue;
    el.append(child instanceof Node ? child : document.createTextNode(String(child)));
  }
  return el;
}

/** Replace all children of `el`. */
export function setChildren(el, ...children) {
  el.replaceChildren();
  return append(el, children);
}

/** SVG element helper (namespace-aware). */
export function svg(tag, attrs, ...children) {
  const el = document.createElementNS('http://www.w3.org/2000/svg', tag);
  for (const [key, value] of Object.entries(attrs || {})) {
    if (value === null || value === undefined || value === false) continue;
    el.setAttribute(key, String(value));
  }
  append(el, children);
  return el;
}

export const $ = (selector, root = document) => root.querySelector(selector);
export const $$ = (selector, root = document) => Array.from(root.querySelectorAll(selector));

/** Set text only when it changed (avoids needless DOM work and screen-reader chatter). */
export function setText(el, text) {
  const s = String(text);
  if (el.textContent !== s) el.textContent = s;
}

/** Toggle a class from a boolean. */
export function toggle(el, cls, on) { el.classList.toggle(cls, !!on); }

export function debounce(fn, ms) {
  let timer = null;
  return (...args) => {
    clearTimeout(timer);
    timer = setTimeout(() => fn(...args), ms);
  };
}

// ---------------------------------------------------------------- time

/** Clock offset: how far the dashboard server's clock is ahead of this browser's (ms). */
let offsetMs = 0;
export function setServerOffset(serverNowMs) { offsetMs = serverNowMs - Date.now(); }
/** Current time in the server's frame of reference (deadlines are server/leader time). */
export function serverNow() { return Date.now() + offsetMs; }

const pad = (n) => String(n).padStart(2, '0');

/** mm:ss, or h:mm:ss, for a duration in ms (never negative). */
export function fmtCountdown(ms) {
  const total = Math.max(0, Math.ceil(ms / 1000));
  const s = total % 60;
  const m = Math.floor(total / 60) % 60;
  const hrs = Math.floor(total / 3600);
  return hrs > 0 ? `${hrs}:${pad(m)}:${pad(s)}` : `${pad(m)}:${pad(s)}`;
}

/** HH:MM:SS local time of an epoch-ms value. */
export function fmtClock(ms) {
  const d = new Date(ms);
  return `${pad(d.getHours())}:${pad(d.getMinutes())}:${pad(d.getSeconds())}`;
}

/** 12.3 ms / 1.25 s style number for a duration in ms. */
export function fmtMs(ms) {
  if (ms === null || ms === undefined || Number.isNaN(ms)) return '-';
  if (ms >= 10000) return `${(ms / 1000).toFixed(1)} s`;
  if (ms >= 1000) return `${(ms / 1000).toFixed(2)} s`;
  return `${ms >= 100 ? Math.round(ms) : ms.toFixed(1)} ms`;
}

export function fmtUptime(s) {
  if (s === null || s === undefined) return '-';
  if (s < 90) return `${Math.round(s)} s`;
  if (s < 5400) return `${Math.round(s / 60)} min`;
  return `${(s / 3600).toFixed(1)} h`;
}

export function fmtRate(v) {
  if (v === null || v === undefined) return '-';
  return v >= 10 ? v.toFixed(0) : v.toFixed(1);
}

export const plural = (n, one, many) => `${n} ${n === 1 ? one : (many || one + 's')}`;

/** A request id the server can use to make a resend harmless (letters, digits, dash). */
export function newRequestId() {
  const rand = Math.random().toString(36).slice(2, 10);
  return `w${Date.now().toString(36)}-${rand}`;
}

export function shortJson(obj, max = 90) {
  let s;
  try { s = JSON.stringify(obj); } catch (e) { s = String(obj); }
  return s.length > max ? `${s.slice(0, max - 1)}...` : s;
}

// ---------------------------------------------------------------- result boxes

/**
 * Fill a `.result` element: {tone: ok|info|warn|bad, title, code, lines[]}. Passing null clears
 * it. The machine code always sits next to the sentence so it can be matched to the logs.
 */
export function showResult(el, result) {
  el.className = 'result';
  el.replaceChildren();
  if (!result) return;
  el.classList.add(result.tone || 'info');
  el.append(h('div', { class: 'head' }, result.title || '', result.code
    ? h('span', { class: 'code' }, result.code) : null));
  for (const line of result.lines || []) el.append(h('p', null, line));
}

// ---------------------------------------------------------------- idempotent resends

const pending = new Map();

/**
 * Request id for an action. While the previous attempt of the *same* action ended without a
 * verdict (network error, timeout, no leader) the same id is reused, so pressing the button
 * again can never apply it twice (the cluster answers a repeated id from its stored result).
 */
export function requestIdFor(signature) {
  if (!pending.has(signature)) pending.set(signature, newRequestId());
  return pending.get(signature);
}

/** Forget the id once the action got a verdict (accepted or rejected). */
export function settleRequest(signature) { pending.delete(signature); }

/** True when the answer carries no verdict, so the same request may be repeated. */
export function isInconclusive(result) {
  return ['NETWORK', 'TIMEOUT', 'UNAVAILABLE', 'BAD_RESPONSE'].includes(result.code);
}
