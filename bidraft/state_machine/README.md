# state_machine

The deterministic auction state machine. Raft commits log entries; this package turns each one
into a state change and a `Result`. It knows nothing about networking, clocks or files.

**Plan sections:** 5.2 (bids, proxy bidding, money, idempotency), 5.3 (anti-sniping, closing),
decisions D09, D15, D25, deviations V07 (anti-sniping derived inside the bid) and V09
(replicated idempotency table). Interface: `docs/CONTRACTS.md` sections 1-3.

## Files
| File | Role |
|---|---|
| `state.py` | `AuctionState`: `apply`, queries (`auctions_due`, `pending_settlements`, `get_auction`, `list_auctions`, `balance`, `stored_result`), the gateway's read-only `early_reject` (D35, S24), canonical `to_dict()` / `digest()` |
| `model.py` | `Auction` and `Bid` dataclasses, status and bid-kind constants, `ANTI_SNIPE_WINDOW_MS` |
| `proxy.py` | Pure bid acceptance and pricing: `evaluate_bid`, `min_next_bid` |
| `settle.py` | Candidate order, settlement price per attempt, money transfer |
| `results.py` | `Result` and the error codes |
| `validate.py` | Strict typed field extraction (no bools or floats as integers) |
| `../entries.py` | `LogEntry`, shared with Raft |

## Messages in and out
In: `LogEntry` of type `DEPOSIT`, `CREATE_AUCTION`, `BID`, `MAX_BID`, `CLOSE`, `SETTLE`, `NOOP`
(`EXTEND` is reserved and rejected `INVALID`). Out: `Result(ok, code, data, events, duplicate)`;
events are `AUCTION_CREATED`, `BID`, `EXTENDED`, `CLOSED`, `SETTLED`, `UNSOLD`, `DEPOSIT`, each a
dict with `type`, `index` (log index) and `ts` (entry time) plus the fields listed in the contract.

## Rules worth knowing (where the contract needed a precise reading)
* Idempotency: a seen `req_id` returns the stored result with `duplicate=True` and **no events**.
  Rejections are stored too, except `TOO_EARLY`, `NOT_CLOSED` and a `STALE_ATTEMPT` for an attempt still ahead (`data.ahead=true`), which are state dependent: the
  leader retries CLOSE with the same id `close:<aid>` after an extension, so storing the first
  rejection would block the auction from ever closing.
* Failover extension (D35, S22, V14): `apply(NOOP)` (first entry of every new leader) extends every
  open auction that ends within the anti-sniping window after the NOOP, or is already overdue, to
  `ts + window`, with `EXTENDED` events carrying `reason: failover`.
* Client sessions (D35, ISSUE-427, `sessions.py`): a `req_id` of the form `<client>#<seq>` is kept
  per client session instead of in the plain table. An entry's `data.acked` (lowest sequence
  number the client still waits for) drops older answers; a later entry below that number is
  refused `STALE_REQUEST` and not applied. Sessions idle for 24 h of log time are forgotten (from
  `entry.ts`, so every replica forgets the same ones). `to_dict()` lists `sessions` only when there
  are any, so a state without sessions has the same digest as before.
* Early reject (D35, S24): `early_reject(type, msg)` is read-only and used by the gateway before
  the log. It refuses a `PLACE_BID` only when applying it would certainly be refused, on any
  replica's (possibly lagging) state: closed auction, the seller bidding, or a non-leader below
  `price + increment`. It follows `_apply_bid`'s order, so before the deadline the code matches.
* Reserved ids: a `req_id` starting `close:` is accepted only on a `CLOSE` entry and one starting
  `settle:` only on a `SETTLE` entry; on any other type the entry is rejected `INVALID` and **not
  stored** (ISSUE-101). Otherwise a client reusing `close:a1` would make the leader's real CLOSE a
  stored duplicate and the auction would never close. Cross-component: the gateway should also
  refuse these prefixes from clients so the answer is immediate.
* Rejection order for bids: `INVALID`, `AUCTION_NOT_FOUND`, `AUCTION_CLOSED`, `SELLER_CANNOT_BID`,
  then `BID_TOO_LOW` / `NOT_HIGHER`.
* SETTLE order: `INVALID` (including a payment id that is not `pay-<aid>-<attempt>`),
  `AUCTION_NOT_FOUND`, duplicate payment id (stored answer), `NOT_CLOSED` (auction still open),
  `STALE_ATTEMPT` (finished auction or attempt mismatch). `SETTLE_RETRY` is `ok=True` and means the
  next candidate is now up; unsold after an exhausted chain has code `OK` and `data.status="unsold"`.
* Candidate order: the leader first, then by highest standing amount, ties by earliest first bid.
* Anti-sniping fires when `entry.ts >= deadline - 60000` (so also exactly 60000 ms before, where the
  deadline stays the same but `extended=True` and an `EXTENDED` event is emitted, as the contract says).
* Closing an auction without bids emits `CLOSED` then `UNSOLD`.
* The public view lists `MAX_BID` values in `bids[].value`, as CONTRACTS 3.6 specifies.

## How to test
```
.venv/Scripts/python -m pytest tests/unit/state_machine -q
.venv/Scripts/python -m ruff check bidraft/state_machine bidraft/entries.py tests/unit/state_machine
.venv/Scripts/python -m mypy
```
The randomized invariant test (`test_random_invariants.py`) drives thousands of seeded valid and
invalid entries and checks money conservation, one outcome per auction, price and deadline
monotonicity and "no bid at or after the deadline" after every step.
