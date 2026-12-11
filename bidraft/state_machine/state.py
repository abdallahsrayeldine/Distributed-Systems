"""The replicated auction state and its deterministic ``apply`` (docs/CONTRACTS.md section 3).

Flow: Raft commits an entry and calls ``AuctionState.apply(entry)`` once per entry, in log order,
on every node. The only inputs are the state and the entry (time arrives solely as ``entry.ts``),
so every node ends in the same state; the checker compares ``digest()`` across nodes. The result
goes back to the gateway (reply to the client) and to the feed (``Result.events``).

Rules that keep this deterministic and safe (decisions D25, D15, D09, deviations V07/V09):

* Every handler validates completely before it mutates, so a rejection changes nothing.
* The idempotency table ``requests`` is part of the state: a resent or duplicated entry (same
  ``req_id``) returns the stored answer and changes nothing, even across leader failover. The
  leader's ids (``close:``/``settle:`` prefixes) are reserved for CLOSE/SETTLE entries.
* Anti-sniping is derived inside the bid from ``entry.ts``; a separate EXTEND entry could let a
  CLOSE slip in between.
* Money only changes through DEPOSIT (creates credits) and SETTLE (moves credits between two
  accounts), so ``sum(balances)`` changes only by deposits.
"""
from __future__ import annotations

import hashlib
import json
from collections.abc import Callable
from typing import Any

from bidraft.entries import LogEntry
from bidraft.state_machine import results, sessions, settle
from bidraft.state_machine.model import (
    ANTI_SNIPE_WINDOW_MS,
    CLOSED,
    DEFAULT_INCREMENT,
    KIND_BID,
    KIND_MAX_BID,
    OPEN,
    SETTLED,
    UNSOLD,
    Auction,
    Bid,
)
from bidraft.state_machine.proxy import BidDecision, evaluate_bid, min_next_bid
from bidraft.state_machine.results import Result, reject
from bidraft.state_machine.validate import get_int, get_name, get_pos_int


def _sorted_keys(obj: Any) -> Any:
    """Copy of a JSON-like structure with every dict rebuilt in sorted key order (lists keep
    their order: bids and candidates are ordered histories)."""
    if isinstance(obj, dict):
        return {k: _sorted_keys(obj[k]) for k in sorted(obj)}
    if isinstance(obj, list):
        return [_sorted_keys(v) for v in obj]
    return obj


class AuctionState:
    """All replicated application state: balances, auctions, idempotency and payment tables."""

    def __init__(self) -> None:
        """Create the empty initial state (identical on every node)."""
        self.balances: dict[str, int] = {}
        self.auctions: dict[str, Auction] = {}  # creation order == apply order
        self.next_auction: int = 1  # running counter for ids a1, a2, ...
        self.requests: dict[str, Result] = {}  # req_id -> stored result (V09), ids without '#'
        self.sessions: dict[str, sessions.Session] = {}  # client -> session, least recent first
        self.payments: dict[str, Result] = {}  # payment_id -> stored SETTLE result (D15)
        self._handlers: dict[str, Callable[[LogEntry], Result]] = {
            "DEPOSIT": self._apply_deposit,
            "CREATE_AUCTION": self._apply_create,
            "BID": lambda e: self._apply_bid(e, KIND_BID),
            "MAX_BID": lambda e: self._apply_bid(e, KIND_MAX_BID),
            "CLOSE": self._apply_close,
            "SETTLE": self._apply_settle,
        }

    # ------------------------------------------------------------------ apply

    def apply(self, entry: LogEntry) -> Result:
        """Apply one committed entry in place and return its result.

        ``NOOP`` and ``CONFIG`` (membership, S28) are exempt from idempotency (3.1). Any other
        entry whose ``req_id`` was already applied returns the stored result with
        ``duplicate=True`` and no events. Unknown types (including the reserved ``EXTEND``) are
        rejected ``INVALID``.
        """
        self._expire_sessions(entry.ts)
        if entry.type == "NOOP":
            return self._apply_noop(entry)
        if entry.type == "CONFIG":
            # Membership change (D35, S28): Raft acts on it; the auction state does not change.
            return Result(ok=True, code=results.OK, data={"voters": list(entry.data["voters"])})
        if self._is_foreign_reserved_id(entry):
            # Not stored: a stored answer under ``close:<aid>`` / ``settle:<aid>:<n>`` would be
            # returned to the leader's real CLOSE/SETTLE, which would then never run (ISSUE-101).
            return reject(results.INVALID, reason="req_id is reserved for leader entries")
        session_id = sessions.parse(entry.req_id)
        if session_id is not None:
            return self._apply_in_session(entry, *session_id)
        stored = self.requests.get(entry.req_id)
        if stored is not None:
            return stored.clone(duplicate=True, drop_events=True)
        result = self._run_handler(entry)
        if not self._is_retryable(result):
            self.requests[entry.req_id] = result.clone(duplicate=False)
        return result

    def stored_result(self, req_id: str) -> Result | None:
        """The remembered answer for ``req_id``, if any (used by the gateway before proposing)."""
        session_id = sessions.parse(req_id)
        if session_id is None:
            return self.requests.get(req_id)
        session = self.sessions.get(session_id[0])
        return session.answers.get(session_id[1]) if session is not None else None

    def _run_handler(self, entry: LogEntry) -> Result:
        """Dispatch an entry to its type's handler."""
        handler = self._handlers.get(entry.type)
        if handler is None or not isinstance(entry.data, dict):
            return reject(results.INVALID, reason="unknown type or bad data")
        return handler(entry)

    def _apply_in_session(self, entry: LogEntry, client: str, seq: int) -> Result:
        """Apply an entry whose req_id is ``<client>#<seq>`` (see `sessions`)."""
        session = self.sessions.pop(client, None) or sessions.Session()
        self.sessions[client] = session          # most recently used goes last
        session.last_ts = entry.ts
        if seq < session.low:
            return reject(results.STALE_REQUEST, low=session.low)
        stored = session.answers.get(seq)
        if stored is not None:
            result = stored.clone(duplicate=True, drop_events=True)
        else:
            result = self._run_handler(entry)
            if not self._is_retryable(result):
                session.answers[seq] = result.clone(duplicate=False)
        acked = entry.data.get("acked") if isinstance(entry.data, dict) else None
        session.acknowledge(acked, seq)
        return result

    def _expire_sessions(self, now_ts: int) -> None:
        """Forget sessions idle for ``SESSION_TTL_MS`` of log time. The dict is ordered by last
        use and ``ts`` never decreases (D25), so the expired ones are at the front."""
        limit = now_ts - sessions.SESSION_TTL_MS
        while self.sessions:
            oldest = next(iter(self.sessions))
            if self.sessions[oldest].last_ts >= limit:
                return
            del self.sessions[oldest]

    @staticmethod
    def _is_foreign_reserved_id(entry: LogEntry) -> bool:
        """True if ``req_id`` uses a leader-internal prefix on an entry of another type.

        ``close:`` belongs to CLOSE and ``settle:`` to SETTLE (CONTRACTS.md 3.1). Clients choose
        their own req_ids, and the idempotency table is keyed by req_id alone, so without this
        check any client request could occupy the key and block the leader's entry forever.
        """
        reserved = (("close:", "CLOSE"), ("settle:", "SETTLE"), ("config:", "CONFIG"))
        return any(entry.req_id.startswith(p) and entry.type != t for p, t in reserved)

    @staticmethod
    def _is_retryable(result: Result) -> bool:
        """True for rejections that must not be remembered because the same req_id may become
        valid later: TOO_EARLY, NOT_CLOSED, and a SETTLE for an attempt that is still ahead."""
        return result.code in results.RETRYABLE_REJECTIONS or (
            result.code == results.STALE_ATTEMPT and bool(result.data.get("ahead"))
        )

    # --------------------------------------------------------------- handlers

    def _event(self, entry: LogEntry, etype: str, **fields: Any) -> dict[str, Any]:
        """Build a feed event carrying the entry index (3.7) and the entry time."""
        return {"type": etype, "index": entry.index, "ts": entry.ts, **fields}

    def _apply_deposit(self, entry: LogEntry) -> Result:
        """DEPOSIT: credit ``amount`` to ``user`` (the only way credits are created)."""
        user, amount = get_name(entry.data, "user"), get_pos_int(entry.data, "amount")
        if user is None or amount is None:
            return reject(results.INVALID, reason="deposit needs user and positive integer amount")
        self.balances[user] = self.balances.get(user, 0) + amount
        balance = self.balances[user]
        return Result(
            ok=True,
            code=results.OK,
            data={"user": user, "balance": balance},
            events=[self._event(entry, "DEPOSIT", user=user, amount=amount, balance=balance)],
        )

    def _apply_create(self, entry: LogEntry) -> Result:
        """CREATE_AUCTION: open auction ``a<N>`` with deadline ``ts + duration_ms``."""
        d = entry.data
        seller, item = get_name(d, "seller"), get_name(d, "item")
        start_price, duration = get_pos_int(d, "start_price"), get_pos_int(d, "duration_ms")
        # "increment" is optional: absent or null means the default of 1 credit (D11).
        increment = DEFAULT_INCREMENT if d.get("increment") is None else get_pos_int(d, "increment")
        if (
            seller is None
            or item is None
            or start_price is None
            or duration is None
            or increment is None
        ):
            return reject(results.INVALID, reason="bad CREATE_AUCTION fields")
        auction_id = f"a{self.next_auction}"
        self.next_auction += 1
        auction = Auction(
            id=auction_id,
            seller=seller,
            item=item,
            start_price=start_price,
            increment=increment,
            deadline=entry.ts + duration,
            created_index=entry.index,
            price=start_price,
        )
        self.auctions[auction_id] = auction
        return Result(
            ok=True,
            code=results.OK,
            data={"auction_id": auction_id, "deadline": auction.deadline},
            events=[
                self._event(
                    entry,
                    "AUCTION_CREATED",
                    auction_id=auction_id,
                    seller=seller,
                    item=item,
                    start_price=start_price,
                    increment=increment,
                    deadline=auction.deadline,
                )
            ],
        )

    def _apply_bid(self, entry: LogEntry, kind: str) -> Result:
        """BID / MAX_BID (3.2, 3.3): check, price via ``proxy.evaluate_bid``, anti-snipe."""
        d = entry.data
        value_key = "amount" if kind == KIND_BID else "max"
        auction_id, user = get_name(d, "auction_id"), get_name(d, "user")
        value = get_pos_int(d, value_key)
        if auction_id is None or user is None or value is None:
            return reject(results.INVALID, reason=f"bid needs auction_id, user and {value_key}")
        auction = self.auctions.get(auction_id)
        if auction is None:
            return reject(results.AUCTION_NOT_FOUND, auction_id=auction_id)
        # 3.3: a bid at or after the deadline loses even if CLOSE is not in the log yet. Judged
        # on entry.ts only, so every node reaches the same verdict.
        if auction.status != OPEN or entry.ts >= auction.deadline:
            return reject(results.AUCTION_CLOSED, auction_id=auction_id, deadline=auction.deadline)
        if user == auction.seller:
            return reject(results.SELLER_CANNOT_BID, auction_id=auction_id)
        decision = evaluate_bid(auction, user, kind, value)
        if not isinstance(decision, BidDecision):
            return reject(decision.code, auction_id=auction_id, **decision.data)

        auction.leader = decision.leader
        auction.price = decision.price
        auction.max[user] = decision.standing
        auction.first_bid.setdefault(user, entry.index)
        auction.bids.append(Bid(entry.index, user, kind, value, entry.ts, auction.price))
        events = [
            self._event(
                entry,
                "BID",
                auction_id=auction_id,
                user=user,
                kind=kind,
                value=None if kind == KIND_MAX_BID else value,   # proxy maximum is secret
                price=auction.price,
                leader=auction.leader,
            )
        ]
        # Anti-sniping (V07): inside the last window the remaining time is reset to the window.
        # entry.ts < deadline here, so the new deadline can never move backwards.
        extended = entry.ts >= auction.deadline - ANTI_SNIPE_WINDOW_MS
        if extended:
            auction.deadline = entry.ts + ANTI_SNIPE_WINDOW_MS
            events.append(
                self._event(entry, "EXTENDED", auction_id=auction_id, deadline=auction.deadline)
            )
        return Result(
            ok=True,
            code=results.OK,
            data={
                "auction_id": auction_id,
                "price": auction.price,
                "leader": auction.leader,
                "leading": auction.leader == user,
                "deadline": auction.deadline,
                "extended": extended,
            },
            events=events,
        )

    def _apply_noop(self, entry: LogEntry) -> Result:
        """NOOP, the first entry of every new leader (Raft 5.4.2): failover extension (D35, S22).

        Between the old leader's last entry and this one nobody could bid, so every open auction
        that ends less than the anti-sniping window after this entry (or that is already past its
        deadline because the old leader died before closing it) gets ``deadline = ts + window``
        and an ``EXTENDED`` event with ``reason: failover``. It reads only the entry and the
        state, so every replica extends the same auctions; deadlines never move backwards."""
        horizon = entry.ts + ANTI_SNIPE_WINDOW_MS
        events: list[dict[str, Any]] = []
        for auction in self.auctions.values():
            if auction.status == OPEN and auction.deadline < horizon:
                auction.deadline = horizon
                events.append(self._event(entry, "EXTENDED", auction_id=auction.id,
                                          deadline=horizon, reason="failover"))
        data = {"extended": [e["auction_id"] for e in events]} if events else {}
        return Result(ok=True, code=results.OK, data=data, events=events)

    def _apply_close(self, entry: LogEntry) -> Result:
        """CLOSE (3.4): only when open and ``ts >= deadline``; fixes the candidate order."""
        auction_id = get_name(entry.data, "auction_id")
        if auction_id is None:
            return reject(results.INVALID, reason="CLOSE needs auction_id")
        auction = self.auctions.get(auction_id)
        if auction is None:
            return reject(results.AUCTION_NOT_FOUND, auction_id=auction_id)
        if auction.status != OPEN:
            return reject(results.AUCTION_CLOSED, auction_id=auction_id)
        if entry.ts < auction.deadline:
            # An anti-sniping extension moved the deadline after the leader decided to close.
            return reject(results.TOO_EARLY, auction_id=auction_id, deadline=auction.deadline)
        if auction.leader is None:
            auction.status = UNSOLD
            events = [
                self._event(
                    entry, "CLOSED", auction_id=auction_id, status=UNSOLD, leader=None,
                    price=auction.price,
                ),
                self._event(entry, "UNSOLD", auction_id=auction_id),
            ]
        else:
            auction.status = CLOSED
            auction.candidates = settle.build_candidates(auction)
            auction.attempt = 0
            events = [
                self._event(
                    entry, "CLOSED", auction_id=auction_id, status=CLOSED,
                    leader=auction.leader, price=auction.price,
                )
            ]
        return Result(
            ok=True,
            code=results.OK,
            data={
                "auction_id": auction_id,
                "status": auction.status,
                "leader": auction.leader,
                "price": auction.price,
                "attempt": auction.attempt,
            },
            events=events,
        )

    def _apply_settle(self, entry: LogEntry) -> Result:
        """SETTLE (3.5): charge ``candidates[attempt]`` or fall through to the next candidate."""
        d = entry.data
        auction_id, attempt = get_name(d, "auction_id"), get_int(d, "attempt")
        if (
            auction_id is None
            or attempt is None
            or attempt < 0
            or d.get("payment_id") != settle.expected_payment_id(auction_id, attempt)
        ):
            return reject(results.INVALID, reason="SETTLE needs auction_id, attempt, payment_id")
        auction = self.auctions.get(auction_id)
        if auction is None:
            return reject(results.AUCTION_NOT_FOUND, auction_id=auction_id)
        # A payment id is applied at most once, whatever req_id carried it (D15). Checked before
        # the status test: after success the auction is no longer "closed", yet a repeated
        # payment must still get its original answer.
        payment_id = settle.expected_payment_id(auction_id, attempt)
        previous = self.payments.get(payment_id)
        if previous is not None:
            return previous.clone(duplicate=True, drop_events=True)
        if auction.status == OPEN:
            return reject(results.NOT_CLOSED, auction_id=auction_id)
        if auction.status != CLOSED or attempt != auction.attempt:
            ahead = auction.status == CLOSED and attempt > auction.attempt
            return reject(
                results.STALE_ATTEMPT, auction_id=auction_id, attempt=auction.attempt, ahead=ahead
            )

        payer = auction.candidates[attempt]
        price = settle.settlement_price(auction, attempt)
        if settle.transfer(self.balances, payer, auction.seller, price):
            auction.status = SETTLED
            auction.outcome = {"winner": payer, "price": price, "attempt": attempt}
            result = Result(
                ok=True,
                code=results.OK,
                data={"auction_id": auction_id, "status": SETTLED, "winner": payer,
                      "price": price, "attempt": attempt},
                events=[
                    self._event(
                        entry, "SETTLED", auction_id=auction_id, winner=payer, price=price,
                        attempt=attempt, seller=auction.seller,
                    )
                ],
            )
        else:
            auction.attempt += 1
            if auction.attempt < len(auction.candidates):
                result = Result(
                    ok=True,
                    code=results.SETTLE_RETRY,
                    data={"auction_id": auction_id, "status": CLOSED, "attempt": auction.attempt},
                )
            else:
                auction.status = UNSOLD
                auction.outcome = None
                result = Result(
                    ok=True,
                    code=results.OK,
                    data={"auction_id": auction_id, "status": UNSOLD, "attempt": attempt},
                    events=[self._event(entry, "UNSOLD", auction_id=auction_id)],
                )
        self.payments[payment_id] = result.clone(duplicate=False)
        return result

    # ---------------------------------------------------------------- queries

    def early_reject(self, kind: str, data: dict[str, Any]) -> Result | None:
        """Gateway pre-check for a PLACE_BID (D35, S24), read-only: a rejection, or None.

        Only bids that applying later would certainly reject, judged on any replica's applied
        state (which may lag): the auction is no longer open (a closed auction never reopens),
        the user is the seller, or the value is below what a non-leader must bid now (an open
        auction's price never falls, and a user who later leads holds a maximum above it, so a
        resend is still refused). The checks run in ``_apply_bid``'s order, so before the
        deadline the code is the one the log would give now. Everything else, malformed
        requests included, goes through the log as before."""
        if kind != "PLACE_BID":
            return None
        auction = self.auctions.get(str(data.get("auction_id")))
        value = data.get("max", data.get("amount"))
        user = data.get("user")
        if (auction is None or not isinstance(user, str) or isinstance(value, bool)
                or not isinstance(value, int) or value <= 0):
            return None
        if auction.status != OPEN:
            return reject(results.AUCTION_CLOSED, auction_id=auction.id, deadline=auction.deadline)
        if user == auction.seller:
            return reject(results.SELLER_CANNOT_BID, auction_id=auction.id)
        if user != auction.leader and value < min_next_bid(auction):
            return reject(results.BID_TOO_LOW, auction_id=auction.id, price=auction.price,
                          min_bid=min_next_bid(auction))
        return None

    def auctions_due(self, now_ms: int) -> list[str]:
        """Ids of open auctions whose deadline is at or before ``now_ms`` (leader appends CLOSE)."""
        return [a.id for a in self.auctions.values() if a.status == OPEN and a.deadline <= now_ms]

    def pending_settlements(self) -> list[tuple[str, int]]:
        """``(auction_id, attempt)`` of closed, unsettled auctions (leader appends SETTLE)."""
        return [(a.id, a.attempt) for a in self.auctions.values() if a.status == CLOSED]

    def get_auction(self, auction_id: str) -> dict[str, Any] | None:
        """Public view of one auction (3.6), or None if unknown."""
        auction = self.auctions.get(auction_id)
        return None if auction is None else auction.public_view()

    def list_auctions(self) -> list[dict[str, Any]]:
        """Public views of all auctions in creation order."""
        return [a.public_view() for a in self.auctions.values()]

    def balance(self, user: str) -> int:
        """Credits held by ``user`` (0 for unknown users)."""
        return self.balances.get(user, 0)

    # ------------------------------------------------------------- canonical

    def to_dict(self) -> dict[str, Any]:
        """Canonical JSON-serialisable dump of the whole state.

        Contains plain dicts/lists/ints/strings only, built fresh (no aliasing of live state).
        Every dict is rebuilt with sorted keys, so the text of ``json.dumps`` is the same for two
        states with the same content however their dicts were filled; ``digest`` also sorts keys.
        """
        dump: dict[str, Any] = {
            "balances": self.balances,
            "auctions": {aid: a.to_dict() for aid, a in self.auctions.items()},
            "next_auction": self.next_auction,
            "requests": {rid: r.to_dict() for rid, r in self.requests.items()},
            "payments": {pid: r.to_dict() for pid, r in self.payments.items()},
        }
        if self.sessions:   # absent when empty, so a state without sessions dumps as before
            dump["sessions"] = {c: s.to_dict() for c, s in self.sessions.items()}
        return _sorted_keys(dump)

    def digest(self) -> str:
        """SHA-256 hex of the canonical JSON of ``to_dict()`` (sorted keys, no whitespace)."""
        text = json.dumps(self.to_dict(), sort_keys=True, separators=(",", ":"))
        return hashlib.sha256(text.encode("utf-8")).hexdigest()
