// The user view: auction cards, bidding, deposits, creating auctions.
//
// All numbers shown here (prices, balances, leaders, deadlines) come from the cluster through
// /api/state; this file only formats them and turns clicks into POST /api/write requests.
// Cards are built once per auction and then updated in place, so typing in a bid box is never
// interrupted by the one-second refresh.

import { postJSON } from './api.js';
import { describeBid, describeRejection, statusInfo } from './messages.js';
import { myMax, rememberMax, store, USER_RE } from './store.js';
import {
  $, fmtClock, fmtCountdown, h, isInconclusive, requestIdFor, serverNow, setChildren, setText,
  settleRequest, showResult, toggle,
} from './util.js';

const cards = new Map();          // auction id -> card controller
let filter = 'all';
let refreshSoon = () => {};

export function setRefresher(fn) { refreshSoon = fn; }

const cr = (n) => `${n} cr`;

/** The acting user, or null (after telling the user what is wrong). */
function requireUser(resultEl) {
  if (USER_RE.test(store.user)) return store.user;
  showResult(resultEl, {
    tone: 'warn', title: 'Enter your name first', code: 'NO_USER',
    lines: ['Type your name in the top bar (letters, digits, "_", "." or "-"). There are no passwords.'],
  });
  const input = $('#user-name');
  input.focus();
  return null;
}

function busy(button, on) {
  button.disabled = on;
  button.classList.toggle('btn-busy', on);
}

// ------------------------------------------------------------------ auction card

function createCard(id) {
  const r = {};
  const modeName = `mode-${id}`;
  r.title = h('h3');
  r.badge = h('span', { class: 'badge' });
  r.priceNum = h('span');
  r.price = h('span', { class: 'price-value', 'data-testid': 'price' }, r.priceNum, h('span', { class: 'cr' }, 'cr'));
  r.cdValue = h('div', { class: 'countdown-value', 'data-testid': 'countdown' });
  r.cdLabel = h('div', { class: 'countdown-label' });
  r.countdown = h('div', { class: 'countdown' }, r.cdValue, r.cdLabel);
  r.meta = h('div', { class: 'meta' });
  r.notice = h('div', { class: 'notice extended', 'data-testid': 'extended-notice', hidden: true });
  r.outcome = h('div', { class: 'outcome', 'data-testid': 'outcome', hidden: true });
  r.modeAmount = h('input', { type: 'radio', name: modeName, value: 'amount', checked: true });
  r.modeMax = h('input', { type: 'radio', name: modeName, value: 'max' });
  r.input = h('input', {
    type: 'number', inputmode: 'numeric', min: 1, step: 1, required: true,
    id: `bid-${id}`, placeholder: 'Amount', 'aria-label': `Bid amount for auction ${id}`, 'data-testid': 'bid-input',
  });
  r.submit = h('button', { class: 'btn btn-primary', type: 'submit', 'data-testid': 'bid-submit' }, 'Place bid');
  r.hint = h('div', { class: 'hint' });
  r.result = h('div', { class: 'result', role: 'status', 'aria-live': 'polite', 'data-testid': 'bid-result' });
  r.form = h('form', { class: 'bid-form', autocomplete: 'off', novalidate: true },
    h('div', { class: 'mode', role: 'radiogroup', 'aria-label': 'Bid type' },
      h('label', null, r.modeAmount, 'Fixed bid'),
      h('label', null, r.modeMax, 'Automatic (max)')),
    h('div', { class: 'row' }, r.input, r.submit),
    r.hint);
  r.histSummary = h('summary');
  r.bids = h('ul', { class: 'bids' });
  r.history = h('details', { class: 'history' }, r.histSummary, r.bids);

  const el = h('article', { class: 'auction', dataset: { auction: id }, 'data-testid': 'auction-card' },
    h('div', { class: 'auction-head' },
      h('div', { class: 'auction-title' }, r.title, h('span', { class: 'auction-id' }, id)),
      r.badge),
    h('div', { class: 'price-row' },
      h('div', { class: 'price' }, h('span', { class: 'price-label' }, 'Current price'), r.price),
      r.countdown),
    r.meta, r.notice, r.outcome, r.form, r.result, r.history);

  const state = { auction: null, sig: '', bidsSig: '', price: null, deadline: 0 };

  const mode = () => (r.modeMax.checked ? 'max' : 'amount');
  const updateHint = () => {
    const a = state.auction;
    if (!a) return;
    const min = a.leader ? a.price + a.increment : a.start_price;
    r.input.min = String(min);
    r.hint.textContent = mode() === 'max'
      ? `The system bids for you, one raise at a time, up to this maximum. Others never see it. Minimum ${cr(min)}.`
      : `Bid exactly this amount. Minimum ${cr(min)}.`;
  };
  r.modeAmount.addEventListener('change', updateHint);
  r.modeMax.addEventListener('change', updateHint);

  r.form.addEventListener('submit', async (event) => {
    event.preventDefault();
    const user = requireUser(r.result);
    if (!user) return;
    const value = Number(r.input.value);
    if (!Number.isInteger(value) || value < 1) {
      showResult(r.result, { tone: 'bad', title: 'Enter a whole number', code: 'INVALID', lines: ['Bids are whole credits, at least 1.'] });
      return;
    }
    const kind = mode();
    const signature = `bid:${user}:${id}:${kind}:${value}`;
    const body = { type: 'PLACE_BID', user, auction_id: id, req_id: requestIdFor(signature), [kind]: value };
    busy(r.submit, true);
    const result = await postJSON('/api/write', body);
    busy(r.submit, false);
    if (!isInconclusive(result)) settleRequest(signature);
    if (result.ok) {
      if (kind === 'max') rememberMax(user, id, value);
      const d = describeBid(result, { kind, value }, user);
      showResult(r.result, { tone: d.tone, title: d.title, code: d.code, lines: d.lines });
      r.input.value = '';
    } else {
      const d = describeRejection(result);
      showResult(r.result, { tone: d.tone, title: 'Bid not placed', code: d.code, lines: [d.text] });
    }
    refreshSoon();
  });

  function update(a) {
    state.auction = a;
    const open = a.status === 'open';
    const info = statusInfo(a.status);
    setText(r.title, a.item);
    setText(r.badge, info.label);
    r.badge.className = `badge ${info.cls}`;
    if (state.price !== null && state.price !== a.price) {
      r.price.classList.remove('bump');
      void r.price.offsetWidth;                    // restart the animation
      r.price.classList.add('bump');
    }
    state.price = a.price;
    setText(r.priceNum, a.price);
    state.deadline = a.deadline;

    const mine = store.user && a.leader === store.user;
    toggle(el, 'is-leading', open && mine);
    toggle(el, 'is-done', !open);
    const myMaximum = open ? myMax(store.user, id) : null;
    const nextBid = a.leader ? a.price + a.increment : a.start_price;
    const sig = JSON.stringify([a.seller, a.leader, a.status, nextBid, myMaximum, store.user]);
    if (sig !== state.sig) {
      state.sig = sig;
      setChildren(r.meta,
        h('span', null, 'Seller ', h('b', null, a.seller)),
        a.leader ? h('span', null, 'Leader ', h('b', null, mine ? `${a.leader} (you)` : a.leader))
          : h('span', null, 'No bids yet'),
        open ? h('span', null, 'Next bid from ', h('b', null, cr(nextBid))) : null,
        myMaximum ? h('span', { title: 'Only you can see this: the cluster keeps it secret' },
          'Your maximum ', h('b', null, cr(myMaximum)), ' (hidden)') : null);
    }
    // anti-sniping notice (set from an EXTENDED event)
    const ext = store.extended.get(id);
    const showExt = open && ext && Date.now() - ext.at < 45000;
    r.notice.hidden = !showExt;
    if (showExt) setText(r.notice, `Extended: a late bid moved the deadline to ${fmtClock(ext.deadline)} (anti-sniping).`);

    // outcome of a finished auction
    r.outcome.hidden = open;
    if (!open) {
      if (a.status === 'settled' && a.outcome) {
        r.outcome.replaceChildren('Sold to ', h('b', null, a.outcome.winner), ' for ', h('b', null, cr(a.outcome.price)),
          a.outcome.attempt > 0 ? ' (the highest bidder could not pay, so the next one did)' : '', '.');
      } else if (a.status === 'unsold') {
        r.outcome.textContent = 'Closed without a sale.';
      } else {
        r.outcome.replaceChildren('Closed. Settling the payment from ', h('b', null, a.leader || 'the leader'), '...');
      }
    }

    // bid form
    const isSeller = store.user && a.seller === store.user;
    r.form.hidden = !open;
    r.input.disabled = r.submit.disabled = !!isSeller || r.submit.classList.contains('btn-busy');
    if (isSeller && open) r.hint.textContent = 'You are the seller of this item, so you cannot bid on it.';
    else updateHint();

    // history
    const bidsSig = `${a.bids.length}:${a.bids.length ? a.bids[a.bids.length - 1].index : 0}`;
    if (bidsSig !== state.bidsSig) {
      state.bidsSig = bidsSig;
      setText(r.histSummary, `Bid history (${a.bids.length})`);
      r.bids.replaceChildren(...a.bids.slice().reverse().map((b) => h('li', null,
        h('span', { class: 't' }, fmtClock(b.ts)),
        h('span', { class: 'bidder' }, b.user,
          b.kind === 'MAX_BID' ? h('span', { class: 'kind', title: 'automatic bid, maximum hidden' }, 'auto')
            : h('span', { class: 'kind', title: 'fixed bid' }, `bid ${b.value}`)),
        h('span', { class: 'px', title: 'price after this bid' }, cr(b.price_after)))));
      if (!a.bids.length) r.bids.append(h('li', null, h('span', { class: 't' }, ''), h('span', null, 'No bids yet'), h('span')));
    }
  }

  function tick() {
    const a = state.auction;
    if (!a) return;
    if (a.status !== 'open') {
      setText(r.cdValue, 'Ended');
      setText(r.cdLabel, fmtClock(state.deadline));
      r.countdown.className = 'countdown done';
      return;
    }
    const left = state.deadline - serverNow();
    setText(r.cdValue, fmtCountdown(left));
    if (left <= 0) {
      setText(r.cdLabel, 'closing...');
      r.countdown.className = 'countdown urgent';
    } else if (left <= 10000) {
      setText(r.cdLabel, 'ending now');
      r.countdown.className = 'countdown urgent';
    } else if (left <= 60000) {
      setText(r.cdLabel, 'anti-sniping window');
      r.countdown.className = 'countdown soon';
    } else {
      setText(r.cdLabel, 'time left');
      r.countdown.className = 'countdown';
    }
  }

  function flash() {
    el.classList.remove('flash');
    void el.offsetWidth;
    el.classList.add('flash');
  }

  return { el, update, tick, flash };
}

// ------------------------------------------------------------------ the view

function wanted(a) {
  if (filter === 'open') return a.status === 'open';
  if (filter === 'done') return a.status !== 'open';
  return true;
}

function order(auctions) {
  const num = (a) => Number(String(a.id).replace(/\D/g, '')) || 0;
  return auctions.slice().sort((x, y) => {
    const ox = x.status === 'open' ? 0 : 1;
    const oy = y.status === 'open' ? 0 : 1;
    if (ox !== oy) return ox - oy;
    return ox === 0 ? x.deadline - y.deadline || num(x) - num(y) : num(y) - num(x);
  });
}

/** Render the user view from the latest snapshot. */
export function renderUser() {
  const snap = store.snapshot;
  if (!snap) return;
  const list = $('#auction-list');
  const auctions = order(snap.auctions || []).filter(wanted);
  for (const a of snap.auctions || []) {
    if (!cards.has(a.id)) cards.set(a.id, createCard(a.id));
  }
  const ids = auctions.map((a) => a.id);
  const current = Array.from(list.children).map((c) => c.dataset.auction);
  if (ids.join() !== current.join()) {
    const active = document.activeElement;
    list.replaceChildren(...ids.map((id) => cards.get(id).el));
    if (active && active !== document.body && list.contains(active)) active.focus();
  }
  for (const a of auctions) {
    const card = cards.get(a.id);
    card.update(a);
    if (store.flash.has(a.id)) card.flash();
    card.tick();
  }
  store.flash.clear();
  $('#auctions-empty').hidden = auctions.length > 0;
  $('#auctions-empty').textContent = (snap.auctions || []).length
    ? 'No auctions match this filter.'
    : 'No auctions yet. Create the first one with the form on the right.';

  const balance = (snap.balances || {})[store.user] || 0;
  setText($('#balance-value'), balance);
  fillUserList(snap);
}

function fillUserList(snap) {
  const names = new Set(Object.keys(snap.balances || {}));
  for (const a of snap.auctions || []) {
    names.add(a.seller);
    for (const b of a.bids) names.add(b.user);
  }
  const list = $('#known-users');
  const have = Array.from(list.children).map((o) => o.value).join();
  const want = Array.from(names).sort();
  if (have !== want.join()) list.replaceChildren(...want.map((n) => h('option', { value: n })));
}

/** Called every 250 ms: move the countdown clocks. */
export function tickCountdowns() {
  for (const card of cards.values()) card.tick();
}

// ------------------------------------------------------------------ forms of the side panels

export function initUser() {
  // filter buttons
  for (const btn of document.querySelectorAll('#auction-filter button')) {
    btn.addEventListener('click', () => {
      filter = btn.dataset.filter;
      for (const b of document.querySelectorAll('#auction-filter button')) {
        b.setAttribute('aria-pressed', String(b === btn));
      }
      renderUser();
    });
  }

  // deposit
  const depositForm = $('#deposit-form');
  const depositResult = $('#deposit-result');
  for (const chip of document.querySelectorAll('[data-quick]')) {
    chip.addEventListener('click', () => { $('#deposit-amount').value = chip.dataset.quick; $('#deposit-amount').focus(); });
  }
  depositForm.addEventListener('submit', async (event) => {
    event.preventDefault();
    const user = requireUser(depositResult);
    if (!user) return;
    const amount = Number($('#deposit-amount').value);
    if (!Number.isInteger(amount) || amount < 1) {
      showResult(depositResult, { tone: 'bad', title: 'Enter a whole number', code: 'INVALID', lines: ['Deposits are whole credits, at least 1.'] });
      return;
    }
    const signature = `deposit:${user}:${amount}`;
    const button = depositForm.querySelector('button[type="submit"]');
    busy(button, true);
    const result = await postJSON('/api/write', { type: 'DEPOSIT', user, amount, req_id: requestIdFor(signature) });
    busy(button, false);
    if (!isInconclusive(result)) settleRequest(signature);
    if (result.ok) {
      const bal = result.data && result.data.balance;
      showResult(depositResult, {
        tone: 'ok', title: `Deposited ${cr(amount)}`, code: result.code,
        lines: [bal !== undefined ? `${user} now has ${cr(bal)}.` : `Added to ${user}'s balance.`],
      });
      $('#deposit-amount').value = '';
    } else {
      const d = describeRejection(result);
      showResult(depositResult, { tone: d.tone, title: 'Deposit failed', code: d.code, lines: [d.text] });
    }
    refreshSoon();
  });

  // create auction
  const createForm = $('#create-form');
  const createResult = $('#create-result');
  createForm.addEventListener('submit', async (event) => {
    event.preventDefault();
    const user = requireUser(createResult);
    if (!user) return;
    const item = $('#create-item').value.trim();
    const startPrice = Number($('#create-price').value);
    const durationS = Number($('#create-duration').value);
    const incrementRaw = $('#create-increment').value.trim();
    if (!item) {
      showResult(createResult, { tone: 'bad', title: 'Name the item', code: 'INVALID', lines: ['The item needs a short description.'] });
      return;
    }
    const body = { type: 'CREATE_AUCTION', user, item, start_price: startPrice, duration_ms: durationS * 1000 };
    if (incrementRaw) body.increment = Number(incrementRaw);
    const signature = `create:${user}:${JSON.stringify(body)}`;
    body.req_id = requestIdFor(signature);
    const button = createForm.querySelector('button[type="submit"]');
    busy(button, true);
    const result = await postJSON('/api/write', body);
    busy(button, false);
    if (!isInconclusive(result)) settleRequest(signature);
    if (result.ok) {
      const d = result.data || {};
      showResult(createResult, {
        tone: 'ok', title: `Listed as ${d.auction_id}`, code: result.code,
        lines: [`"${item}" starts at ${cr(startPrice)} and closes at ${fmtClock(d.deadline)} unless late bids extend it.`],
      });
      $('#create-item').value = '';
    } else {
      const d = describeRejection(result);
      showResult(createResult, { tone: d.tone, title: 'Not listed', code: d.code, lines: [d.text] });
    }
    refreshSoon();
  });
}
