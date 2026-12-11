"""Gateway: turns client write requests into log entries and answers when they commit.

Role (CONTRACTS 8): CREATE_AUCTION, DEPOSIT and PLACE_BID arrive at any node.
* A voter that is not the leader answers `NOT_LEADER` and names the leader.
* An edge node forwards the request to the leader and relays the answer.
* The leader first checks the replicated idempotency table or the client's session (a resend of
  an already-applied request id gets the stored answer and appends nothing), then proposes an
  entry and replies when that log index has been applied, with the state machine's result and
  the log index. If leadership is lost first it answers `NOT_LEADER`; after `timeout_s` it
  answers `TIMEOUT`, and the client resends the same request id, which is safe.
* Early reject (D35, S24): the leader, and an edge before forwarding, answer a bid that can never
  succeed (`AuctionState.early_reject`: auction closed, bidder is the seller, or below the price
  plus increment) at once, without a log entry and without an `index`.
* Group commit (D35, S24): writes that arrive in the same event-loop turn are proposed together
  with one `RaftNode.propose_many` (one fsync, one APPEND_ENTRIES round).

Flow: `Node` handler -> `Gateway.handle_write` -> `_propose` (batch) -> `_flush` ->
`RaftNode.propose_many` ... commit ... `on_applied` resolves the waiting request. The class has
no sockets: forwarding is an injected coroutine.
"""
from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable
from typing import Any

from bidraft.entries import LogEntry
from bidraft.raft import RaftNode, Role
from bidraft.state_machine import AuctionState, Result

WRITE_TYPES = ("CREATE_AUCTION", "DEPOSIT", "PLACE_BID")
RESERVED_PREFIXES = ("close:", "settle:", "config:")   # request ids only the leader may use

Forward = Callable[[str, dict[str, Any]], Awaitable[dict[str, Any]]]


def to_entry(msg: dict[str, Any], default_increment: int) -> tuple[str, dict[str, Any]]:
    """Map a client message to `(entry type, entry data)` (CONTRACTS section 2).

    A session write's `acked` (lowest sequence number the client still waits for, D35) is copied
    into the entry so every replica drops the same acknowledged answers."""
    etype, data = _entry_fields(msg, default_increment)
    acked = msg.get("acked")
    if isinstance(acked, int) and not isinstance(acked, bool):
        data["acked"] = acked
    return etype, data


def _entry_fields(msg: dict[str, Any], default_increment: int) -> tuple[str, dict[str, Any]]:
    """Entry type and the request's own fields."""
    kind = msg["type"]
    if kind == "DEPOSIT":
        return "DEPOSIT", {"user": msg.get("user"), "amount": msg.get("amount")}
    if kind == "CREATE_AUCTION":
        data = {k: msg.get(k) for k in ("seller", "item", "start_price", "duration_ms")}
        data["increment"] = msg.get("increment") or default_increment
        return "CREATE_AUCTION", data
    if "max" in msg:
        return "MAX_BID", {"auction_id": msg.get("auction_id"), "user": msg.get("user"),
                           "max": msg.get("max")}
    return "BID", {"auction_id": msg.get("auction_id"), "user": msg.get("user"),
                   "amount": msg.get("amount")}


class Gateway:
    """Write path of one node."""

    def __init__(self, node_id: str, raft: RaftNode, state: AuctionState,
                 now: Callable[[], int], address_of: Callable[[str | None], dict[str, Any] | None],
                 forward: Forward | None = None, *, increment: int = 1,
                 timeout_s: float = 5.0) -> None:
        """`address_of(node_id)` gives `{id, host, port}` for NOT_LEADER; `forward(leader, msg)`
        sends a request to the leader (edge nodes only)."""
        self.node_id = node_id
        self.raft = raft
        self.state = state
        self._now = now
        self._address_of = address_of
        self._forward = forward
        self._increment = increment
        self._timeout_s = timeout_s
        self._waiters: dict[int, list[asyncio.Future[tuple[LogEntry, Result]]]] = {}
        self._inflight: dict[str, int] = {}      # req_id -> log index we proposed it at
        self.req_index: dict[str, int] = {}      # req_id -> index of its first application
        self.inflight_count = 0
        self.stats = {"writes": 0, "proposed": 0, "replayed": 0, "not_leader": 0, "timeouts": 0,
                      "early_rejects": 0, "batches": 0, "max_batch": 0}
        # Group commit (D35, S24): writes that arrive in the same event-loop turn are proposed
        # together, so they share one fsync and one round of APPEND_ENTRIES.
        self._batch: list[tuple[str, dict[str, Any], str]] = []
        self._batch_futs: dict[str, asyncio.Future[int | None]] = {}

    # ------------------------------------------------------------------ state

    def ready(self) -> bool:
        """Leader that has committed an entry of its own term (so its view of commit is current)."""
        r = self.raft
        if r.role is not Role.LEADER or r.commit_index == 0:
            return False
        entry = r.entry(r.commit_index)
        return entry is not None and entry.term == r.term

    def on_applied(self, entry: LogEntry, result: Result) -> None:
        """Raft listener: remember the index of a request and wake the writer waiting for it."""
        self.req_index.setdefault(entry.req_id, entry.index)
        self._inflight.pop(entry.req_id, None)
        for fut in self._waiters.pop(entry.index, []):
            if not fut.done():
                fut.set_result((entry, result))

    def on_role_change(self, role: Role, term: int) -> None:
        """Leadership lost: nobody is going to commit what we proposed, so release the waiters."""
        if role is Role.LEADER:
            return
        self._inflight.clear()
        for futs in self._waiters.values():
            for fut in futs:
                if not fut.done():
                    fut.cancel()
        self._waiters.clear()

    # ------------------------------------------------------------------ replies

    def not_leader(self, req_id: str, leader: str | None = None) -> dict[str, Any]:
        """NOT_LEADER reply; `leader` is None while an election is going on or the leader is new."""
        self.stats["not_leader"] += 1
        return {"type": "NOT_LEADER", "from": self.node_id, "req_id": "%s-nl" % req_id,
                "leader": self._address_of(leader) if leader else None}

    def _result(self, req_id: str, result: Result, index: int | None) -> dict[str, Any]:
        """RESULT reply for an applied entry."""
        msg: dict[str, Any] = {"type": "RESULT", "from": self.node_id, "req_id": "%s-res" % req_id,
                               "ok": result.ok, "code": result.code, "data": dict(result.data)}
        if index is not None:
            msg["index"] = index
        if result.duplicate:
            msg["duplicate"] = True
        return msg

    def _timeout(self, req_id: str) -> dict[str, Any]:
        """RESULT with code TIMEOUT: the commit did not happen in time; resend the same id."""
        self.stats["timeouts"] += 1
        return {"type": "RESULT", "from": self.node_id, "req_id": "%s-res" % req_id,
                "ok": False, "code": "TIMEOUT", "data": {}}

    # ------------------------------------------------------------------ write path

    async def handle_write(self, msg: dict[str, Any]) -> dict[str, Any]:
        """Answer one write request (see the module docstring)."""
        self.stats["writes"] += 1
        if str(msg["req_id"]).startswith(RESERVED_PREFIXES):
            # Leader-internal ids (ISSUE-101): refuse before anything reaches the log.
            return {"type": "RESULT", "from": self.node_id, "req_id": "%s-res" % msg["req_id"],
                    "ok": False, "code": "INVALID",
                    "data": {"reason": "req_id is reserved for leader entries"}}
        self.inflight_count += 1
        try:
            if self.raft.is_learner:
                return await self._forward_to_leader(msg)
            return await self._leader_write(msg)
        finally:
            self.inflight_count -= 1

    def _precheck(self, rid: str, msg: dict[str, Any]) -> dict[str, Any] | None:
        """A stored answer for a resend, or an early rejection (D35, S24), or None."""
        stored = self.state.stored_result(rid)
        if stored is not None:
            self.stats["replayed"] += 1
            return self._result(rid, stored.clone(duplicate=True, drop_events=True),
                                self.req_index.get(rid))
        early = self.state.early_reject(str(msg["type"]), msg)
        if early is not None:
            self.stats["early_rejects"] += 1
            return self._result(rid, early, None)
        return None

    def _propose(self, etype: str, data: dict[str, Any], rid: str) -> asyncio.Future[int | None]:
        """Queue one entry for the next group commit; the future gets its index (None if this
        node is no longer leader). A resend of a queued id shares the first one's future."""
        fut = self._batch_futs.get(rid)
        if fut is not None:
            return fut
        loop = asyncio.get_running_loop()
        fut = loop.create_future()
        self._batch_futs[rid] = fut
        self._batch.append((etype, data, rid))
        if len(self._batch) == 1:
            loop.call_soon(self._flush)
        return fut

    def _flush(self) -> None:
        """Propose everything queued in this loop turn with one `propose_many`."""
        batch, futs = self._batch, self._batch_futs
        self._batch, self._batch_futs = [], {}
        if not batch:
            return
        try:
            indexes = self.raft.propose_many(batch, self._now())
        except Exception as exc:   # e.g. the disk write failed: every writer gets the error
            for fut in futs.values():
                if not fut.done():
                    fut.set_exception(exc)
            return
        self.stats["batches"] += 1
        self.stats["max_batch"] = max(self.stats["max_batch"], len(batch))
        for k, (_, _, rid) in enumerate(batch):
            index = None if indexes is None else indexes[k]
            if index is not None:
                # Recorded now, not when the writer resumes, so a resend in between waits on
                # this entry instead of proposing it again.
                self._inflight[rid] = index
            fut = futs[rid]
            if not fut.done():
                fut.set_result(index)

    async def _forward_to_leader(self, msg: dict[str, Any]) -> dict[str, Any]:
        """Edge node: pass the request on to the leader and relay what comes back."""
        rid = str(msg["req_id"])
        pre = self._precheck(rid, msg)
        if pre is not None:
            return pre
        leader = self.raft.leader_id
        if leader is None or self._forward is None:
            return self.not_leader(rid)
        try:
            reply = await self._forward(leader, dict(msg))
        except (asyncio.TimeoutError, ConnectionError, ValueError):
            return self._timeout(rid)
        out = {k: v for k, v in reply.items() if k not in ("reply_to", "from")}
        out["from"] = self.node_id
        return out

    async def _leader_write(self, msg: dict[str, Any]) -> dict[str, Any]:
        """Voter: reject if not leader, replay a stored answer, or propose and wait for commit."""
        rid = str(msg["req_id"])
        raft = self.raft
        if raft.role is not Role.LEADER:
            return self.not_leader(rid, raft.leader_id)
        if not self.ready():
            return self.not_leader(rid)
        pre = self._precheck(rid, msg)
        if pre is not None:
            return pre
        index = self._inflight.get(rid)
        if index is None:
            etype, data = to_entry(msg, self._increment)
            # shielded: a resend may share this future, and cancelling one writer must not
            # cancel the other
            index = await asyncio.shield(self._propose(etype, data, rid))
            if index is None:
                return self.not_leader(rid, raft.leader_id)
            self.stats["proposed"] += 1
            stored = self.state.stored_result(rid)
            if stored is not None:   # already applied (a single voter commits synchronously)
                self._inflight.pop(rid, None)
                return self._result(rid, stored, index)
        fut: asyncio.Future[tuple[LogEntry, Result]] = asyncio.get_running_loop().create_future()
        self._waiters.setdefault(index, []).append(fut)
        try:
            entry, result = await asyncio.wait_for(fut, self._timeout_s)
        except asyncio.TimeoutError:
            return self._timeout(rid)
        except asyncio.CancelledError:
            if fut.cancelled() and raft.role is not Role.LEADER:
                return self.not_leader(rid, raft.leader_id)   # leadership lost under us
            raise
        finally:
            futs = self._waiters.get(index)
            if futs and fut in futs:
                futs.remove(fut)
        if entry.req_id != rid:   # our slot was overwritten by another leader's entry
            return self.not_leader(rid, raft.leader_id)
        return self._result(rid, result, entry.index)
