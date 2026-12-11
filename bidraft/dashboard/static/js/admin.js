// The admin view: node cards, replication topology, metrics, log tail, checker verdict.
//
// Node cards are created once and updated in place (so an open fault form keeps its content
// while the numbers refresh every second). Buttons turn into POST /api/fault and /api/proc.

import { getJSON, postJSON } from './api.js';
import { describeRejection } from './messages.js';
import { store } from './store.js';
import {
  $, fmtClock, fmtMs, fmtRate, fmtUptime, h, setChildren, setText, shortJson, showResult, svg,
} from './util.js';

const nodeCards = new Map();
const history = { commits: [], p95: [], bids: [] };
let refreshSoon = () => {};
const lastLogIndex = new Map();

export function setAdminRefresher(fn) { refreshSoon = fn; }

const ROLE_BADGE = {
  LEADER: 'badge-leader', FOLLOWER: 'badge-follower', CANDIDATE: 'badge-candidate',
  LEARNER: 'badge-learner',
};

// ------------------------------------------------------------------ fault state helpers

/** Human-readable chips for the rules active on one node. */
function faultChips(faults) {
  if (!faults) return [];
  const chips = [];
  if ((faults.partition || []).length) chips.push(`partition ${faults.partition.join(', ')}`);
  if ((faults.drop_to || []).length) chips.push(`drop to ${faults.drop_to.join(', ')}`);
  if ((faults.drop_from || []).length) chips.push(`drop from ${faults.drop_from.join(', ')}`);
  for (const [target, d] of Object.entries(faults.delay_to || {})) {
    chips.push(`delay ${target} ${d.ms}${d.jitter_ms ? `+${d.jitter_ms}` : ''} ms`);
  }
  return chips;
}

/** True when traffic between two nodes is cut by a rule on either side. */
function linkCut(a, b, cards) {
  const cut = (x, y) => {
    const f = cards[x] && cards[x].status && cards[x].status.faults;
    return !!f && ((f.partition || []).includes(y) || (f.drop_to || []).includes(y)
      || (f.drop_from || []).includes(y));
  };
  return cut(a, b) || cut(b, a);
}

// ------------------------------------------------------------------ sparkline and tiles

function sparkline(values) {
  const el = svg('svg', { class: 'spark', viewBox: '0 0 100 26', preserveAspectRatio: 'none', 'aria-hidden': 'true' });
  const v = values.filter((x) => x !== null && x !== undefined);
  if (v.length < 2) return el;
  const max = Math.max(...v, 1e-9);
  const pts = v.map((x, i) => `${(i / (v.length - 1)) * 100},${24 - (x / max) * 22}`);
  el.append(svg('path', { class: 'area', d: `M0,26 L${pts.join(' L')} L100,26 Z` }),
    svg('path', { d: `M${pts.join(' L')}` }));
  return el;
}

function tile(label, value, unit, sub, spark) {
  return h('div', { class: 'tile' },
    h('div', { class: 'k' }, label),
    h('div', { class: 'v' }, value, unit ? h('small', null, unit) : null),
    sub ? h('div', { class: 'sub' }, sub) : null,
    spark || null);
}

function renderTiles(snap, metrics) {
  const nodes = Object.values(snap.nodes);
  const up = nodes.filter((n) => n.up);
  const leader = snap.leader ? snap.nodes[snap.leader] : null;
  const commit = Math.max(0, ...up.map((n) => n.status.commit || 0));
  const m = (metrics && metrics.summary) || {};
  const lat = m.bid_latency_ms || {};
  const q = snap.quorum || { up: 0, voters: 0, needed: 0 };
  $('#metric-tiles').replaceChildren(
    tile('Leader', leader ? snap.leader : 'none', '', leader ? `term ${leader.status.term}` : 'election in progress'),
    tile('Quorum', `${q.up}/${q.voters}`, 'voters up', `needs ${q.needed} to commit`),
    tile('Commit index', commit, '', `${snap.applied} applied on ${snap.auctions_node || '-'}`),
    tile('Bid latency p50', lat.p50 === undefined ? '-' : fmtMs(lat.p50), '', `p95 ${lat.p95 === undefined ? '-' : fmtMs(lat.p95)}, max ${lat.max === undefined ? '-' : fmtMs(lat.max)}`, sparkline(history.p95)),
    tile('Commits / s', fmtRate(m.commits_per_s), '', 'leader, last 5 s', sparkline(history.commits)),
    tile('Bids / s', fmtRate(m.bids_per_s), '', `${m.bids_total ?? 0} bids committed`, sparkline(history.bids)),
    tile('Last failover', m.failover_ms === null || m.failover_ms === undefined ? '-' : fmtMs(m.failover_ms), '', 'leader lost to new leader known'));
}

// ------------------------------------------------------------------ topology

function layout(ids) {
  const n = ids.length;
  const cx = 300; const cy = n >= 4 ? 150 : 128; const rx = 200; const ry = n >= 4 ? 100 : 82;
  const pos = {};
  ids.forEach((id, i) => {
    const a = -Math.PI / 2 + (2 * Math.PI * i) / n;
    pos[id] = { x: cx + rx * Math.cos(a) * (n === 1 ? 0 : 1), y: cy + ry * Math.sin(a) * (n === 1 ? 0 : 1) };
  });
  return pos;
}

function renderTopology(snap) {
  const ids = Object.keys(snap.nodes);
  const pos = layout(ids);
  const tall = ids.length >= 4;
  const root = svg('svg', { viewBox: `0 0 600 ${tall ? 300 : 232}`, role: 'img', 'aria-label': 'Replication topology' });
  const cards = snap.nodes;
  // faint mesh
  for (let i = 0; i < ids.length; i++) {
    for (let j = i + 1; j < ids.length; j++) {
      const [a, b] = [ids[i], ids[j]];
      const cut = linkCut(a, b, cards);
      root.append(svg('line', { class: `link${cut ? ' cut' : ''}`, x1: pos[a].x, y1: pos[a].y, x2: pos[b].x, y2: pos[b].y }));
    }
  }
  // replication arrows from the leader
  const leader = snap.leader ? cards[snap.leader] : null;
  if (leader && leader.up) {
    for (const [pid, p] of Object.entries(leader.status.peers || {})) {
      if (!pos[pid]) continue;
      const cut = linkCut(snap.leader, pid, cards);
      const lag = (leader.status.last_index || 0) - (p.match || 0);
      const x1 = pos[snap.leader].x; const y1 = pos[snap.leader].y;
      const x2 = pos[pid].x; const y2 = pos[pid].y;
      if (!cut && cards[pid].up) {
        root.append(svg('line', { class: `link repl${lag > 0 ? ' lag' : ''}`, x1, y1, x2, y2 }));
      }
      const mx = (x1 * 0.42 + x2 * 0.58); const my = (y1 * 0.42 + y2 * 0.58);
      root.append(svg('text', { class: 'lbl', x: mx, y: my - 6 }, `match ${p.match ?? '-'}${lag > 0 ? ` (-${lag})` : ''}`));
    }
  }
  // nodes
  for (const id of ids) {
    const c = cards[id];
    const role = !c.up ? 'down' : String(c.status.role || '').toLowerCase();
    const isolated = c.up && (c.status.faults.partition || []).length >= ids.length - 1;
    const g = svg('g', { class: `node ${role}${isolated ? ' cut' : ''}`, transform: `translate(${pos[id].x},${pos[id].y})` });
    g.append(svg('circle', { class: 'halo', r: 36 }), svg('circle', { class: 'node-circle', r: 36 }),
      svg('text', { class: 'id', y: -3 }, id),
      svg('text', { class: 'role', y: 15 }, c.up ? String(c.status.role) : 'DOWN'));
    root.append(g);
  }
  $('#topology').replaceChildren(root);
}

// ------------------------------------------------------------------ node cards

function peerChip(id, p) {
  const ms = p.last_heard_ms;
  const cls = ms === null || ms === undefined ? 'stale' : ms < 500 ? 'good' : ms < 1500 ? 'slow' : 'stale';
  const text = ms === null || ms === undefined ? 'never' : `${Math.round(ms)} ms`;
  return h('span', { class: `peer-chip ${cls}`, title: `last heard from ${id}` }, `${id} ${text}`);
}

function createNodeCard(id) {
  const r = {};
  const kv = (label, dd) => [h('dt', null, label), dd];
  r.role = h('span', { class: 'badge', 'data-testid': 'node-role' });
  r.ready = h('span', { class: 'ready' }, h('span', { class: 'dot' }), h('span', { class: 'ready-text' }));
  r.addr = h('div', { class: 'node-addr' });
  r.term = h('dd', { 'data-testid': 'node-term' });
  r.commit = h('dd', { 'data-testid': 'node-commit' });
  r.barFill = h('span');
  r.bar = h('div', { class: 'bar', title: 'applied index relative to the longest log' }, r.barFill);
  r.load = h('dd');
  r.uptime = h('dd');
  r.ns = h('dd');
  r.watchers = h('dd');
  r.faults = h('dd', { 'data-testid': 'node-faults' });
  r.heard = h('dd', { class: 'peer-chips' });
  r.match = h('dd', { class: 'peer-chips' });
  r.matchRow = kv('Replication', r.match);
  r.msg = h('div', { class: 'msg', role: 'status', 'aria-live': 'polite' });

  // fault form
  r.action = h('select', { 'aria-label': `Fault type for ${id}` },
    ...[['partition', 'Partition (drop both ways)'], ['drop_to', 'Drop messages to'],
      ['drop_from', 'Drop messages from'], ['delay_to', 'Delay messages to'], ['heal', 'Heal (remove rules)']]
      .map(([v, t]) => h('option', { value: v }, t)));
  r.targets = h('div', { class: 'targets', role: 'group', 'aria-label': 'Targets' });
  r.ms = h('input', { type: 'number', min: 0, step: 10, value: 200, 'aria-label': 'Delay in ms' });
  r.jitter = h('input', { type: 'number', min: 0, step: 10, value: 0, 'aria-label': 'Jitter in ms' });
  r.delayRow = h('div', { class: 'two', hidden: true },
    h('div', { class: 'field' }, h('label', null, 'Delay (ms)'), r.ms),
    h('div', { class: 'field' }, h('label', null, 'Jitter (ms)'), r.jitter));
  r.apply = h('button', { class: 'btn btn-small', type: 'submit' }, 'Apply fault');
  r.form = h('form', { class: 'fault-form' },
    h('div', { class: 'field' }, h('label', null, 'Fault'), r.action), r.targets, r.delayRow, r.apply);
  r.action.addEventListener('change', () => { r.delayRow.hidden = r.action.value !== 'delay_to'; });

  const button = (text, attrs, onclick) => h('button', { class: 'btn btn-small', type: 'button', ...attrs, onclick }, text);
  r.isolate = button('Isolate', { 'data-testid': 'btn-isolate', title: 'Cut this node off from every other node' }, () => fault({ node: id, action: 'isolate' }, 'Isolated'));
  r.heal = button('Heal', { 'data-testid': 'btn-heal', title: 'Remove every fault rule on this node' }, () => fault({ node: id, action: 'heal' }, 'Healed'));
  r.more = button('Fault...', { 'aria-expanded': 'false' }, () => {
    const open = !r.form.classList.contains('open');
    r.form.classList.toggle('open', open);
    r.more.setAttribute('aria-expanded', String(open));
  });
  r.logs = button('Log tail', {}, () => {
    $('#log-node').value = id;
    loadLog();
    $('#logtail-panel').scrollIntoView({ behavior: 'smooth', block: 'center' });
  });
  r.kill = armedButton('Kill', 'Confirm kill', { 'data-testid': 'btn-kill' }, () => proc({ node: id, action: 'kill' }, 'Killed'));
  r.restart = armedButton('Restart', 'Confirm restart', { 'data-testid': 'btn-restart' }, () => proc({ node: id, action: 'restart' }, 'Restarted'));
  r.start = button('Start', { 'data-testid': 'btn-start' }, () => proc({ node: id, action: 'spawn' }, 'Started'));

  const el = h('article', { class: 'node', dataset: { node: id }, 'data-testid': 'node-card' },
    h('div', { class: 'node-head' }, h('div', null, h('div', { class: 'node-id' }, id), r.addr), r.role),
    r.ready,
    h('dl', { class: 'kv' },
      ...kv('Term', r.term), ...kv('Commit / applied', h('dd', null, r.commit, r.bar)),
      ...kv('Load', r.load), ...kv('Uptime', r.uptime), ...kv('Name server', r.ns),
      ...kv('Watchers', r.watchers), ...kv('Faults', r.faults), ...kv('Last heard', r.heard),
      ...r.matchRow),
    h('div', { class: 'node-actions' }, r.isolate, r.heal, r.more, r.logs, r.kill, r.restart, r.start),
    r.form, r.msg);

  let targetsSig = '';
  async function fault(body, verb) {
    setMsg(r.msg, '', 'Working...');
    const out = await postJSON('/api/fault', body);
    reportAction(r.msg, out, `${verb} ${id}`);
    refreshSoon();
  }
  async function proc(body, verb) {
    setMsg(r.msg, '', 'Working...');
    const out = await postJSON('/api/proc', body);
    reportAction(r.msg, out, `${verb} ${id}`);
    refreshSoon();
  }
  r.form.addEventListener('submit', (event) => {
    event.preventDefault();
    const action = r.action.value;
    const targets = Array.from(r.targets.querySelectorAll('input:checked')).map((c) => c.value);
    const body = { node: id, action, targets };
    if (action === 'delay_to') { body.ms = Number(r.ms.value); body.jitter_ms = Number(r.jitter.value); }
    fault(body, `Applied ${action} on`);
  });

  function update(c, ctx) {
    const up = c.up;
    const st = c.status || {};
    el.classList.toggle('is-leader', up && st.role === 'LEADER');
    el.classList.toggle('is-down', !up);
    setText(r.addr, `${c.address}${c.launcher ? ` - launcher ${c.launcher}` : ''}`);
    setText(r.role, up ? st.role : 'DOWN');
    r.role.className = `badge ${up ? ROLE_BADGE[st.role] || 'badge-down' : 'badge-down'}`;
    r.ready.classList.toggle('yes', up && !!st.ready);
    setText(r.ready.querySelector('.ready-text'), !up ? (c.error || 'unreachable') : st.ready ? 'ready' : 'not ready (catching up or no leader)');
    setText(r.term, up ? st.term : '-');
    setText(r.commit, up ? `${st.commit} / ${st.applied}  (log ends at ${st.last_index})` : '-');
    r.barFill.style.width = up && ctx.maxLast ? `${Math.min(100, (st.applied / ctx.maxLast) * 100)}%` : '0%';
    setText(r.load, up ? st.load : '-');
    setText(r.uptime, up ? fmtUptime(st.uptime_s) : '-');
    setText(r.ns, up ? st.name_server : '-');
    setText(r.watchers, up ? st.watchers : '-');
    // faults
    const chips = up ? faultChips(st.faults) : [];
    r.faults.replaceChildren(...(chips.length ? chips.map((t) => h('span', { class: 'fault-chip' }, t)) : [up ? 'none' : '-']));
    // peers
    const peers = up ? Object.entries(st.peers || {}) : [];
    const seenByLeader = ctx.leaderPeers && ctx.leaderPeers[id];
    if (peers.length) r.heard.replaceChildren(...peers.map(([pid, p]) => peerChip(pid, p)));
    else if (seenByLeader) r.heard.replaceChildren(peerChip('leader heard me', seenByLeader).cloneNode(true));
    else r.heard.replaceChildren('-');
    const leading = up && st.role === 'LEADER';
    r.matchRow.forEach((n) => { n.hidden = !leading; });
    if (leading) {
      r.match.replaceChildren(...peers.map(([pid, p]) => h('span', { class: 'peer-chip' }, `${pid} match ${p.match}`)));
    }
    // fault form targets (other nodes), rebuilt only if the node list changed
    const others = ctx.ids.filter((n) => n !== id);
    if (others.join() !== targetsSig) {
      targetsSig = others.join();
      r.targets.replaceChildren(...others.map((n) => h('label', null, h('input', { type: 'checkbox', value: n, checked: true }), n)));
    }
    // enable / disable
    for (const b of [r.isolate, r.heal, r.apply]) b.disabled = !up;
    const noLauncher = !c.launcher;
    const why = noLauncher ? 'No launcher is configured for this node (see "launchers" in cluster.json)' : '';
    r.kill.disabled = noLauncher || !up;
    r.restart.disabled = noLauncher;
    r.start.disabled = noLauncher || up;
    for (const b of [r.kill, r.restart, r.start]) b.title = why;
  }

  return { el, update };
}

/** A danger button that needs a second click within three seconds. */
function armedButton(label, armedLabel, attrs, action) {
  let timer = null;
  const b = h('button', { class: 'btn btn-small btn-danger', type: 'button', ...attrs });
  b.textContent = label;
  b.addEventListener('click', () => {
    if (b.classList.contains('is-armed')) {
      clearTimeout(timer);
      b.classList.remove('is-armed');
      b.textContent = label;
      action();
      return;
    }
    b.classList.add('is-armed');
    b.textContent = armedLabel;
    timer = setTimeout(() => { b.classList.remove('is-armed'); b.textContent = label; }, 3000);
  });
  return b;
}

function setMsg(el, tone, text) {
  el.className = `msg ${tone}`;
  el.textContent = text;
}

function reportAction(el, out, what) {
  if (out && out.ok) {
    setMsg(el, 'ok', `${what}.`);
  } else {
    const d = describeRejection(out || { code: 'ERROR' });
    const detail = (out && (out.error || (out.data && out.data.error))) || d.text;
    setMsg(el, 'bad', `${what} failed (${(out && out.code) || d.code}): ${detail}`);
  }
}

// ------------------------------------------------------------------ log tail

let logBusy = false;

export async function loadLog() {
  const node = $('#log-node').value;
  if (!node || logBusy) return;
  const known = store.snapshot && store.snapshot.nodes[node];
  if (known && !known.up) {
    setText($('#log-note'), `${node} is unreachable, so its log cannot be read. Pick another node.`);
    return;
  }
  logBusy = true;
  const n = $('#log-count').value;
  const out = await getJSON(`/api/log_tail?node=${encodeURIComponent(node)}&n=${encodeURIComponent(n)}`);
  logBusy = false;
  const body = $('#log-body');
  if (!out || out.ok === false || !Array.isArray(out.entries)) {
    setText($('#log-note'), `Could not read the log of ${node}: ${(out && out.error) || 'no answer'}`);
    return;
  }
  const seen = lastLogIndex.get(node) || 0;
  const rows = out.entries.slice().reverse().map((e) => h('tr', { class: e.index > seen && seen ? 'new' : '' },
    h('td', { class: 'i' }, e.index), h('td', { class: 'i' }, e.term),
    h('td', null, h('span', { class: `etype ${e.type}` }, e.type)),
    h('td', { class: 'i' }, e.req_id),
    h('td', { class: 'd', title: JSON.stringify(e.data) }, shortJson(e.data, 120))));
  body.replaceChildren(...rows);
  lastLogIndex.set(node, out.entries.length ? out.entries[out.entries.length - 1].index : seen);
  const secret = out.redacted === false
    ? 'Automatic bids show their real maximum here (dashboard started with --show-secrets): this is the raw replicated log.'
    : 'The maximum of each automatic bid is hidden; start the dashboard with --show-secrets to see it.';
  setText($('#log-note'), `Committed entries of ${node}, newest first. Commit index ${out.commit}. ${secret}`);
}

// ------------------------------------------------------------------ checker

export async function loadChecker(fresh) {
  const out = await getJSON(`/api/checker${fresh ? '?fresh=1' : ''}`, 30000);
  const v = $('#checker-verdict');
  const d = $('#checker-detail');
  d.replaceChildren();
  const set = (cls, title, sub) => {
    v.className = `verdict verdict-${cls}`;
    setChildren(v, title, sub ? h('small', null, sub) : null);
  };
  if (!out || out.configured === undefined) {
    set('warn', 'Checker unavailable', (out && out.error) || 'no answer from the dashboard');
    return;
  }
  if (!out.configured) {
    set('muted', 'Not configured', 'Start the dashboard with --data-dir <folder of node data directories> to verify the logs here.');
    return;
  }
  if (out.ok === null || out.ok === undefined) {
    set('warn', 'Could not run the checker', out.error);
    return;
  }
  const at = fmtClock(out.ran_at_ms);
  if (out.ok) {
    set('ok', 'All invariants hold', `${out.stats.nodes} nodes, ${out.stats.canonical_length} committed entries, checked ${at}`);
  } else {
    set('bad', `${out.violations.length} violation${out.violations.length === 1 ? '' : 's'}`, `checked ${at}`);
    d.append(h('ul', null, ...out.violations.map((x) => h('li', { class: 'viol' }, `Invariant ${x.invariant}: ${x.message}`))));
  }
  const s = out.stats || {};
  const facts = ['auctions', 'settled', 'deposits'].filter((k) => s[k] !== undefined).map((k) => `${k} ${s[k]}`);
  if (facts.length) d.append(h('div', { class: 'muted' }, facts.join(' - ')));
}

// ------------------------------------------------------------------ view

export function renderAdmin(snap) {
  if (!snap) return;
  const ids = Object.keys(snap.nodes);
  const maxLast = Math.max(0, ...ids.map((i) => (snap.nodes[i].up ? snap.nodes[i].status.last_index : 0)));
  const list = $('#node-cards');
  for (const id of ids) {
    if (!nodeCards.has(id)) nodeCards.set(id, createNodeCard(id));
  }
  if (Array.from(list.children).map((c) => c.dataset.node).join() !== ids.join()) {
    list.replaceChildren(...ids.map((id) => nodeCards.get(id).el));
  }
  const lead = snap.leader ? snap.nodes[snap.leader] : null;
  const leaderPeers = lead && lead.up ? lead.status.peers : null;
  for (const id of ids) nodeCards.get(id).update(snap.nodes[id], { ids, maxLast, leaderPeers });
  renderTiles(snap, store.metrics);
  renderTopology(snap);
  const select = $('#log-node');
  if (Array.from(select.options).map((o) => o.value).join() !== ids.join()) {
    const keep = select.value;
    select.replaceChildren(...ids.map((id) => h('option', { value: id }, id)));
    if (keep && ids.includes(keep)) select.value = keep;
    else if (snap.leader) select.value = snap.leader;
  }
  setText($('#admin-subtitle'), `${ids.length} nodes polled every second: ${ids.map((i) => `${i} @ ${snap.nodes[i].address}`).join(', ')}`);
}

export function initAdmin() {
  $('#heal-all').addEventListener('click', async () => {
    const out = await postJSON('/api/fault', { action: 'heal_all' });
    const box = $('#admin-result');
    if (out && out.ok) {
      showResult(box, { tone: 'ok', title: 'All fault rules removed', code: 'OK', lines: ['Every reachable node was told to heal.'] });
    } else {
      const failed = Object.entries((out && out.results) || {}).filter(([, v]) => !v.ok).map(([k, v]) => `${k}: ${v.error || 'failed'}`);
      showResult(box, { tone: 'warn', title: 'Not every node could be healed', code: (out && out.code) || 'PARTIAL', lines: failed.length ? failed : [(out && out.error) || 'unknown error'] });
    }
    refreshSoon();
  });
  $('#log-node').addEventListener('change', loadLog);
  $('#log-count').addEventListener('change', loadLog);
  $('#checker-run').addEventListener('click', () => loadChecker(true));
}

export async function loadMetrics() {
  const out = await getJSON('/api/metrics');
  if (out && out.summary) {
    store.metrics = out;
    const m = out.summary;
    history.commits.push(m.commits_per_s ?? 0);
    history.p95.push((m.bid_latency_ms || {}).p95 ?? 0);
    history.bids.push(m.bids_per_s ?? 0);
    for (const k of Object.keys(history)) if (history[k].length > 60) history[k].shift();
  }
  if (store.snapshot) renderTiles(store.snapshot, store.metrics);
}
