"""Leader duties: close auctions at their deadline and settle them (plan Sections 3 and 5.2).

Role: only the leader appends CLOSE and SETTLE entries, so they appear once in the log and not
once per node. Every tick the leader asks the state machine which auctions are due and which
closed auctions still need a payment attempt, and proposes the matching entries with the
deterministic ids `close:<aid>` and `settle:<aid>:<attempt>` (state machine idempotency makes a
repeat harmless). A proposal is remembered for a short time so the same entry is not appended on
every 50 ms tick; if it never applies (the leader changed meanwhile) it is proposed again.

A leader acts only when `ready()` is true, i.e. it has committed an entry of its own term: before
that its state may lag behind the log (a new leader must first replay what the old one committed).
"""
from __future__ import annotations

from collections.abc import Callable

from bidraft.entries import LogEntry
from bidraft.raft import RaftNode, Role
from bidraft.state_machine import AuctionState

RETRY_MS = 2000


class LeaderDuties:
    """CLOSE and SETTLE proposals of the current leader."""

    def __init__(self, raft: RaftNode, state: AuctionState, now: Callable[[], int],
                 ready: Callable[[], bool], retry_ms: int = RETRY_MS) -> None:
        """`ready()` is the gateway's leader-has-a-committed-entry-of-this-term check."""
        self.raft = raft
        self.state = state
        self._now = now
        self._ready = ready
        self._retry_ms = retry_ms
        self._pending: dict[str, int] = {}   # req_id -> time we proposed it
        self.proposed = 0

    def applied(self, entry: LogEntry) -> None:
        """An entry was applied: its id is no longer pending."""
        self._pending.pop(entry.req_id, None)

    def step(self) -> int:
        """Propose whatever is due; returns how many entries were proposed."""
        if self.raft.role is not Role.LEADER or not self._ready():
            self._pending.clear()
            return 0
        now = self._now()
        count = 0
        for aid in self.state.auctions_due(now):
            count += self._propose("CLOSE", {"auction_id": aid}, "close:%s" % aid, now)
        for aid, attempt in self.state.pending_settlements():
            data = {"auction_id": aid, "attempt": attempt,
                    "payment_id": "pay-%s-%d" % (aid, attempt)}
            count += self._propose("SETTLE", data, "settle:%s:%d" % (aid, attempt), now)
        return count

    def _propose(self, etype: str, data: dict[str, object], req_id: str, now: int) -> int:
        """Append one entry unless the same one was proposed recently."""
        since = self._pending.get(req_id)
        if since is not None and now - since < self._retry_ms:
            return 0
        self._pending[req_id] = now   # before propose: a single voter applies it synchronously
        if self.raft.propose(etype, data, req_id, now) is None:
            self._pending.pop(req_id, None)
            return 0
        self.proposed += 1
        return 1
