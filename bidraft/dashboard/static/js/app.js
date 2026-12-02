// Entry point: view switching, polling, the live feed, banners, theme and the clock tick.
//
// Data flow: poll() -> store.snapshot -> render the visible view. The server-sent feed adds
// events to the ticker and asks for an early refresh so a committed bid shows up at once.

import {
  initAdmin, loadChecker, loadLog, loadMetrics, renderAdmin, setAdminRefresher,
} from './admin.js';
import { getJSON, openEvents } from './api.js';
import { describeEvent } from './messages.js';
import {
  addEvent, emit, loadUser, saveUser, store, USER_RE,
} from './store.js';
import { renderTickers } from './ticker.js';
import { initUser, renderUser, setRefresher, tickCountdowns } from './user.js';
import {
  $, $$, debounce, fmtClock, h, plural, setServerOffset, setText,
} from './util.js';

const POLL_MS = 1000;
let view = 'user';
let polling = false;
let timer = null;
let failures = 0;
let backlogLeft = 0;

// ------------------------------------------------------------------ views

function pickView(path) {
  return path.replace(/\/+$/, '') === '/admin' ? 'admin' : 'user';
}

function showView(next, push) {
  view = next;
  $('#view-user').hidden = view !== 'user';
  $('#view-admin').hidden = view !== 'admin';
  for (const a of $$('.tabs a')) {
    if (a.dataset.nav === view) a.setAttribute('aria-current', 'page');
    else a.removeAttribute('aria-current');
  }
  document.title = view === 'admin' ? 'BidRaft - Cluster admin' : 'BidRaft - Auctions';
  if (push) history.pushState({ view }, '', view === 'admin' ? '/admin' : '/');
  render();
  if (view === 'admin') {
    loadMetrics();
    loadLog();
    loadChecker(false);
  }
}

function render() {
  const snap = store.snapshot;
  renderBanners(snap);
  renderPill(snap);
  if (!snap) return;
  if (view === 'user') renderUser();
  else renderAdmin(snap);
  renderTickers();
}

// ------------------------------------------------------------------ header and banners

function renderPill(snap) {
  const pill = $('#cluster-pill');
  let cls = 'pill-muted';
  let text = 'Connecting...';
  if (!store.backendOk) {
    cls = 'pill-bad'; text = 'Dashboard offline';
  } else if (snap) {
    const nodes = Object.values(snap.nodes);
    const up = nodes.filter((n) => n.up).length;
    if (snap.has_leader) {
      const term = snap.nodes[snap.leader].status.term;
      cls = up === nodes.length ? 'pill-ok' : 'pill-warn';
      text = `Leader ${snap.leader} - term ${term} - ${up}/${nodes.length} up`;
    } else if (snap.any_up) {
      cls = 'pill-bad'; text = `No leader - ${up}/${nodes.length} up`;
    } else {
      cls = 'pill-bad'; text = 'No node reachable';
    }
  }
  pill.className = `pill ${cls}`;
  setText($('#cluster-pill-text'), text);
}

function renderBanners(snap) {
  const box = $('#banners');
  const wanted = [];
  if (!store.backendOk) {
    wanted.push(['bad', 'dashboard-offline', 'The dashboard backend cannot be reached.',
      ' This page keeps retrying; the cluster itself may be fine.']);
  } else if (snap) {
    const nodes = Object.values(snap.nodes);
    const up = nodes.filter((n) => n.up).length;
    if (!snap.any_up) {
      wanted.push(['bad', 'no-nodes', 'No node answers.',
        ' Check the SSH tunnels and the addresses in cluster.json. The data below is the last known state.']);
    } else if (!snap.has_leader) {
      const q = snap.quorum;
      wanted.push(['bad', 'no-leader', 'No leader.',
        ` The cluster is electing one (${up} of ${nodes.length} nodes reachable, ${q.needed} of ${q.voters} voters needed). Bids and deposits wait or fail until an election succeeds; auction data stays readable.`]);
    } else if (up < nodes.length) {
      const down = nodes.filter((n) => !n.up).map((n) => n.id).join(', ');
      wanted.push(['warn', 'node-down', `${plural(nodes.length - up, 'node')} unreachable: ${down}.`,
        ' The cluster keeps working while a majority is up.']);
    }
    if (snap.auctions_stale && snap.any_up) {
      wanted.push(['warn', 'stale', 'Auction data may be out of date.', ' No node could be read just now.']);
    }
  }
  const sig = wanted.map((w) => w[1]).join();
  if (box.dataset.sig === sig) {
    // refresh the text of the no-leader banner, which carries counts
    wanted.forEach((w, i) => { const t = box.children[i]; if (t) t.querySelector('span.t').lastChild.textContent = w[3]; });
    return;
  }
  box.dataset.sig = sig;
  box.replaceChildren(...wanted.map(([tone, id, strong, rest]) => h('div', {
    class: `banner banner-${tone}`, dataset: { banner: id }, 'data-testid': `banner-${id}`,
    role: tone === 'bad' ? 'alert' : null,
  }, h('span', { class: 'dot' }), h('span', { class: 't' }, h('strong', null, strong), rest))));
}

function renderLive() {
  const el = $('#live-indicator');
  const text = { open: 'Live', reconnecting: 'Reconnecting...', connecting: 'Connecting...', lagged: 'Resyncing...' }[store.feed];
  el.className = `live ${store.feed === 'open' ? '' : store.feed === 'reconnecting' ? 'is-warn' : 'is-off'}`;
  el.dataset.state = store.feed;
  setText($('#live-text'), text);
}

// ------------------------------------------------------------------ polling

async function poll(fresh) {
  if (polling) return;
  polling = true;
  const out = await getJSON(fresh ? '/api/state?fresh=1' : '/api/state', 8000);
  polling = false;
  if (!out || !out.nodes) {
    failures += 1;
    if (failures >= 2) { store.backendOk = false; render(); }
    return;
  }
  failures = 0;
  store.backendOk = true;
  store.snapshot = out;
  setServerOffset(out.server_now_ms);
  render();
  emit('snapshot');
}

function schedule() {
  clearTimeout(timer);
  timer = setTimeout(async () => {
    if (!document.hidden) await poll(false);
    schedule();
  }, POLL_MS);
}

const refreshSoon = debounce(() => poll(true), 120);

// ------------------------------------------------------------------ live feed

function onEvent(msg) {
  const ev = msg.event || {};
  const quiet = backlogLeft > 0;
  if (quiet) backlogLeft -= 1;
  addEvent({ key: `${msg.index}.${msg.seq}`, ev: { ...ev, index: msg.index }, at: Date.now(), quiet });
  if (ev.type === 'EXTENDED') store.extended.set(ev.auction_id, { deadline: ev.deadline, at: Date.now() });
  if (!quiet && ev.auction_id) store.flash.add(ev.auction_id);
  if (!quiet) personalToast(ev);
  renderTickers();
  if (!quiet) refreshSoon();
}

/** Tell the user about events that concern them (outbid, won, sold). */
function personalToast(ev) {
  const me = store.user;
  if (!me) return;
  const prev = store.snapshot && (store.snapshot.auctions || []).find((a) => a.id === ev.auction_id);
  if (ev.type === 'BID' && prev && prev.leader === me && ev.leader !== me) {
    toast('warn', 'You were outbid', `${ev.leader} now leads ${ev.auction_id} at ${ev.price} cr.`);
  } else if (ev.type === 'SETTLED' && ev.winner === me) {
    toast('ok', 'You won', `${ev.auction_id} is yours for ${ev.price} cr.`);
  } else if (ev.type === 'SETTLED' && ev.seller === me) {
    toast('ok', 'Your item sold', `${ev.winner} paid ${ev.price} cr for ${ev.auction_id}.`);
  } else if (ev.type === 'EXTENDED' && prev && prev.leader === me) {
    toast('info', 'Deadline extended', `${ev.auction_id} now closes at ${fmtClock(ev.deadline)}.`);
  }
}

export function toast(tone, title, text) {
  const el = h('div', { class: `toast ${tone}`, 'data-testid': 'toast' }, h('b', null, title), text);
  $('#toasts').append(el);
  setTimeout(() => el.remove(), 6000);
  while ($('#toasts').children.length > 4) $('#toasts').firstChild.remove();
}

// ------------------------------------------------------------------ theme and user name

function initTheme() {
  $('#theme-toggle').addEventListener('click', () => {
    const next = document.documentElement.dataset.theme === 'dark' ? 'light' : 'dark';
    document.documentElement.dataset.theme = next;
    try { localStorage.setItem('bidraft.theme', next); } catch (e) { /* storage blocked */ }
  });
}

function initUserName() {
  const input = $('#user-name');
  input.value = loadUser();
  store.user = input.value;
  input.addEventListener('input', () => {
    const name = input.value.trim();
    input.setAttribute('aria-invalid', String(name !== '' && !USER_RE.test(name)));
    if (name === '' || USER_RE.test(name)) {
      saveUser(name);
      if (store.snapshot) render();
    }
  });
}

// ------------------------------------------------------------------ start

function init() {
  initTheme();
  initUserName();
  initUser();
  initAdmin();
  setRefresher(refreshSoon);
  setAdminRefresher(refreshSoon);
  for (const a of $$('[data-nav]')) {
    a.addEventListener('click', (e) => {
      if (e.metaKey || e.ctrlKey || e.shiftKey || e.button !== 0) return;
      e.preventDefault();
      showView(a.dataset.nav, true);
    });
  }
  window.addEventListener('popstate', () => showView(pickView(location.pathname), false));
  showView(pickView(location.pathname), false);

  openEvents({
    status: (s) => { store.feed = s === 'open' ? 'open' : s; renderLive(); },
    hello: (d) => { backlogLeft = d.buffered || 0; },
    event: onEvent,
  });
  renderLive();
  poll(false);
  schedule();
  setInterval(tickCountdowns, 250);
  setInterval(() => {
    if (document.hidden || view !== 'admin') return;
    loadMetrics();
    loadLog();
  }, 2000);
  setInterval(() => { if (!document.hidden && view === 'admin') loadChecker(false); }, 6000);
  document.addEventListener('visibilitychange', () => { if (!document.hidden) poll(true); });
}

init();
