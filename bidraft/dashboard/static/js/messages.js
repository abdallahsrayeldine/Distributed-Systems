// Plain-language wording for results, rejection codes and feed events.
//
// The state machine answers with short codes (BID_TOO_LOW ...). The page always shows the code
// next to a sentence so the operator can match what they see to docs/CONTRACTS.md and the logs.

import { fmtClock } from './util.js';

const cr = (n) => `${n} cr`;

/** Rejection codes from the state machine and the gateway -> sentence. */
const REJECTIONS = {
  BID_TOO_LOW: (d) => `The price is already ${cr(d.price)}, so the smallest bid you can place is ${cr(d.min_bid)}.`,
  NOT_HIGHER: () => 'You are already the leading bidder with a maximum at least that high. Give a higher maximum to raise it.',
  AUCTION_CLOSED: () => 'This auction has closed: its deadline passed, so no more bids are accepted.',
  AUCTION_NOT_FOUND: () => 'There is no such auction.',
  SELLER_CANNOT_BID: () => 'You are the seller of this item, so you cannot bid on it.',
  INVALID: (d) => `The cluster rejected the request as invalid${d && d.reason ? `: ${d.reason}` : '.'}`,
  UNAVAILABLE: () => 'No leader could be reached, so nothing was changed. The request is safe to repeat.',
  TIMEOUT: () => 'The cluster did not commit the request in time. It is safe to repeat.',
  NOT_LEADER: () => 'The node you reached is not the leader. Try again.',
  BAD_REQUEST: (d, r) => `The dashboard refused the input: ${r.error || 'check the fields'}.`,
  NETWORK: () => 'The dashboard backend cannot be reached.',
  BAD_JSON: () => 'The dashboard could not read the request.',
  BUSY: () => 'The dashboard is busy, try again in a moment.',
  STALE_ATTEMPT: () => 'The settlement attempt is out of date.',
  TOO_EARLY: () => 'The close was attempted too early.',
};

/** Result box content for a rejected or failed request. */
export function describeRejection(result) {
  const code = result.code || 'ERROR';
  const fn = REJECTIONS[code];
  const text = fn ? fn(result.data || {}, result) : (result.error || 'The request was not accepted.');
  return { tone: code === 'UNAVAILABLE' || code === 'TIMEOUT' || code === 'NETWORK' ? 'warn' : 'bad', code, text };
}

/**
 * Outcome of an accepted bid, in the voice of the proxy-bidding rules.
 * `req` is what the user asked for: {kind: 'max' | 'amount', value}. `user` is the bidder.
 */
export function describeBid(result, req, user) {
  const d = result.data || {};
  const lines = [];
  let tone = 'ok';
  let title;
  if (d.leading) {
    title = 'You are leading';
    if (req.kind === 'max') {
      lines.push(`You are leading at ${cr(d.price)}. Your maximum of ${cr(req.value)} stays hidden; the price rises only if someone bids above ${cr(d.price)}.`);
    } else if (d.price < req.value) {
      lines.push(`You are leading at ${cr(d.price)}. Your standing bid is ${cr(req.value)}; the price stays at ${cr(d.price)} until someone bids.`);
    } else {
      lines.push(`You are the highest bidder at ${cr(d.price)}.`);
    }
  } else {
    tone = 'warn';
    title = 'Outbid by an automatic bid';
    if (req.kind === 'max') {
      lines.push(`${d.leader} leads at ${cr(d.price)}: their hidden maximum is above your ${cr(req.value)}. Raise your maximum above ${cr(d.price)} to take the lead.`);
    } else {
      lines.push(`Your bid of ${cr(req.value)} was accepted but ${d.leader}'s automatic maximum beat it at once. ${d.leader} leads at ${cr(d.price)}.`);
    }
  }
  if (d.extended) {
    lines.push(`Anti-sniping: the bid came in the last minute, so the deadline moved to ${fmtClock(d.deadline)}.`);
  }
  if (result.duplicate) lines.push('This request had already been applied; nothing was charged twice.');
  return { tone, code: result.code || 'OK', title, lines };
}

/** One-line ticker text, a dot class and an optional highlight, for an EVENT's inner event. */
export function describeEvent(ev) {
  const aid = ev.auction_id;
  switch (ev.type) {
    case 'AUCTION_CREATED':
      return { dot: 'created', text: `${ev.seller} listed "${ev.item}" (${aid}) from ${cr(ev.start_price)}` };
    case 'BID': {
      const who = ev.kind === 'MAX_BID'
        ? `${ev.user} set an automatic bid on ${aid}`
        : `${ev.user} bid ${cr(ev.value)} on ${aid}`;
      return { dot: 'bid', text: `${who}: price ${cr(ev.price)}, ${ev.leader} leads` };
    }
    case 'EXTENDED':
      return { dot: 'ext', text: `${aid} extended: new deadline ${fmtClock(ev.deadline)}` };
    case 'CLOSED':
      return { dot: 'closed', text: ev.leader ? `${aid} closed at ${cr(ev.price)}, ${ev.leader} leads` : `${aid} closed with no bids` };
    case 'SETTLED':
      return { dot: 'settled', text: `${ev.winner} won ${aid} for ${cr(ev.price)} (paid to ${ev.seller})` };
    case 'UNSOLD':
      return { dot: 'closed', text: `${aid} ended unsold` };
    case 'DEPOSIT':
      return { dot: 'deposit', text: `${ev.user} deposited ${cr(ev.amount)} (balance ${cr(ev.balance)})` };
    default:
      return { dot: '', text: `${ev.type} ${aid || ''}`.trim() };
  }
}

/** Status word and badge class of an auction. */
export function statusInfo(status) {
  switch (status) {
    case 'open': return { label: 'Open', cls: 'badge-open' };
    case 'closed': return { label: 'Settling', cls: 'badge-closed' };
    case 'settled': return { label: 'Sold', cls: 'badge-settled' };
    case 'unsold': return { label: 'Unsold', cls: 'badge-unsold' };
    default: return { label: String(status), cls: 'badge-unsold' };
  }
}
