// The event ticker: the most recent committed events, shown in the user and admin views.

import { describeEvent } from './messages.js';
import { store } from './store.js';
import { $$, fmtClock, h } from './util.js';

let lastKey = null;

/** Re-render every ticker list (only when the newest event changed). */
export function renderTickers() {
  const newest = store.events.length ? store.events[0].key : 'none';
  if (newest === lastKey) return;
  const isFirst = lastKey === null;
  lastKey = newest;
  for (const list of $$('.ticker')) {
    list.replaceChildren();
    if (!store.events.length) {
      list.append(h('li', null, h('span', { class: 'empty-line' }, 'Waiting for the first committed event...')));
      continue;
    }
    store.events.slice(0, 40).forEach((entry, i) => {
      const info = describeEvent(entry.ev);
      const fresh = i === 0 && !isFirst && !entry.quiet;
      list.append(h('li', { class: fresh ? 'fresh' : '', dataset: { index: entry.ev.index } },
        h('span', { class: `tdot ${info.dot}` }),
        h('span', null, info.text),
        h('span', { class: 'tm' }, fmtClock(entry.ev.ts || entry.at))));
    });
  }
}
