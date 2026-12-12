"""User-side client library: writes with leader redirection and retry, reads, and watching.

Role: used by the CLI, the load generator and the dashboard backend. A write is retried with the
**same request id** until it is answered or the deadline passes, so a resend after a timeout or a
crash never counts twice (plan Section 5.2, state-machine idempotency V09). `NOT_LEADER` replies
are followed to the named leader; unreachable nodes are skipped.

Request ids are session ids `<user>.<random>#<seq>` (D35, ISSUE-427): the random part is chosen
once per client, so two processes of one user never share an id. Each write carries `acked`, the
lowest sequence number this client still waits for, so the replicated state can drop answers the
client already has. A write that may have reached the log without an answer ends with `UNKNOWN`
(resend it with the same id); `UNAVAILABLE` means no node ever took it.
"""
import asyncio
import itertools
import json
import secrets
import time
from collections.abc import AsyncIterator
from typing import Any

from bidraft.cli.cluster import Cluster
from bidraft.state_machine.sessions import make_id
from bidraft.state_machine.sessions import parse as parse_session_id
from bidraft.transport.client import PeerClient, RequestNotSent

WRITE_TYPES = ("CREATE_AUCTION", "DEPOSIT", "PLACE_BID")


class UserClient:
    """Talks to a cluster described by a `Cluster`, starting from `entry_nodes`."""

    def __init__(self, user_id: str, cluster: Cluster, entry_nodes: list[str] | None = None,
                 *, request_timeout_s: float = 3.0, sim_rtt_ms: float = 0.0) -> None:
        """`entry_nodes` are tried first, in order (default: all nodes in file order).

        `sim_rtt_ms` simulates a distant user (S29, experiment E1; labelled as simulated): every
        request waits half of it before it is sent and half after the reply arrives, outside the
        request timeout. Feed events (`watch`) are not delayed.
        """
        self.user_id = user_id
        self.cluster = cluster
        self.entry_nodes = entry_nodes or cluster.node_ids()
        self._timeout = request_timeout_s
        self._seq = itertools.count(1)
        self._read_ids = itertools.count(1)   # reads are not writes: own ids, no session number
        self.session = "%s.%s" % (user_id, secrets.token_hex(8))
        self._waiting: set[int] = set()   # our sequence numbers still without a final answer
        self.last_node: str | None = None
        self._client = PeerClient(cluster.resolve, user_id, auth=cluster.authenticator())
        self.sim_rtt_ms = max(0.0, float(sim_rtt_ms))

    async def _request(self, target: str, msg: dict[str, Any], timeout: float) -> dict[str, Any]:
        """One request, with the simulated round trip around it (if any)."""
        half = self.sim_rtt_ms / 2000
        if half:
            await asyncio.sleep(half)
        reply = await self._client.request(target, msg, timeout)
        if half:
            await asyncio.sleep(half)
        return reply

    def new_req_id(self) -> str:
        """The next session request id of this client (unique across processes)."""
        return make_id(self.session, next(self._seq))

    def _own_seq(self, req_id: str) -> int | None:
        """Sequence number of `req_id` if it belongs to this client's session."""
        parsed = parse_session_id(req_id)
        return parsed[1] if parsed is not None and parsed[0] == self.session else None

    async def close(self) -> None:
        """Close connections."""
        await self._client.close()

    async def write(self, type_: str, deadline_s: float = 15.0, req_id: str | None = None,
                    **fields: Any) -> dict[str, Any]:
        """Send a write and return the final RESULT dict (never raises on network trouble).

        Retries with the same `req_id` across nodes and leader changes until `deadline_s`.
        On exhaustion returns `{"ok": False, "code": "UNAVAILABLE", ...}`.
        """
        rid = req_id or self.new_req_id()
        seq = self._own_seq(rid)
        msg = {"type": type_, "from": self.user_id, "req_id": rid, **fields}
        if seq is not None:
            self._waiting.add(seq)
            msg["acked"] = min(self._waiting)
        order = list(self.entry_nodes)
        end = time.monotonic() + deadline_s
        leader_hint: str | None = None
        attempt = 0
        last_error = "no node reachable"
        maybe_sent = False      # True once a node may have put the request in its log
        while time.monotonic() < end:
            target = leader_hint or order[attempt % len(order)]
            attempt += 1
            leader_hint = None
            if self.cluster.resolve(target) is None:
                continue
            try:
                reply = await self._request(
                    target, dict(msg), min(self._timeout, max(0.1, end - time.monotonic())))
            except (ConnectionRefusedError, RequestNotSent) as exc:
                last_error = "%s: %s" % (target, type(exc).__name__)   # never reached the node
                await asyncio.sleep(0.1)
                continue
            except (asyncio.TimeoutError, ConnectionError, ValueError) as exc:
                last_error = "%s: %s" % (target, type(exc).__name__)
                maybe_sent = True
                await asyncio.sleep(0.1)
                continue
            if reply.get("type") == "NOT_LEADER":
                leader = reply.get("leader") or {}
                lid = str(leader.get("id", ""))
                if lid and self.cluster.resolve(lid) is None and "host" in leader:
                    self.cluster.nodes[lid] = {"host": leader["host"], "port": leader["port"]}
                leader_hint = lid if lid and self.cluster.resolve(lid) else None
                if leader_hint is None:
                    await asyncio.sleep(0.2)     # election in progress: try another node later
                continue
            if reply.get("code") == "TIMEOUT":
                last_error = "%s: commit timeout" % target
                maybe_sent = True
                continue
            self.last_node = target
            if seq is not None:
                self._waiting.discard(seq)
            return reply
        if not maybe_sent and seq is not None:
            self._waiting.discard(seq)          # no node took it: nothing left to wait for
        code = "UNKNOWN" if maybe_sent else "UNAVAILABLE"
        return {"type": "RESULT", "ok": False, "code": code, "req_id": rid,
                "data": {"error": last_error, "req_id": rid}}

    async def read(self, type_: str, node: str | None = None, **fields: Any) -> dict[str, Any]:
        """Send a read-only request (QUERY, STATUS, LOG_TAIL, METRICS); falls back across nodes."""
        candidates = [node] if node else list(self.entry_nodes)
        last: Exception | None = None
        for target in candidates:
            msg = {"type": type_, "from": self.user_id,
                   "req_id": "%s-r%d" % (self.session, next(self._read_ids)), **fields}
            try:
                return await self._request(target, msg, self._timeout)
            except (asyncio.TimeoutError, ConnectionError, ValueError) as exc:
                last = exc
        raise ConnectionError("no node answered %s: %r" % (type_, last))

    async def membership(self, type_: str, node_id: str,
                         timeout_s: float = 10.0) -> dict[str, Any]:
        """Send ADD_VOTER or REMOVE_VOTER (D35, S28): try the entry nodes and follow the
        `leader` named in a NOT_LEADER answer. Returns the leader's answer."""
        queue, seen = list(self.entry_nodes), set()
        last: dict[str, Any] | Exception | None = None
        while queue:
            target = queue.pop(0)
            if target in seen:
                continue
            seen.add(target)
            msg = {"type": type_, "from": self.user_id, "node_id": node_id,
                   "req_id": "%s-m%d" % (self.session, next(self._read_ids))}
            try:
                reply = await self._request(target, msg, timeout_s)
            except (asyncio.TimeoutError, ConnectionError, ValueError) as exc:
                last = exc
                continue
            if reply.get("code") != "NOT_LEADER":
                return reply
            last = reply
            leader = (reply.get("data") or {}).get("leader")
            if isinstance(leader, str) and leader not in seen:
                queue.insert(0, leader)
        if isinstance(last, dict):
            return last
        raise ConnectionError("no node answered %s: %r" % (type_, last))

    async def watch(self, auction_id: str, node: str,
                    since: int = 0) -> AsyncIterator[dict[str, Any]]:
        """Yield EVENT messages for an auction (or `*`) from one node, ordered, no duplicates.

        Events are ordered and de-duplicated by (log index, seq): one log entry may yield several
        events (a bid and its EXTENDED), numbered by `seq` (plan Section 5.2). Reconnects to the
        same node after a drop and resumes from the last entry seen.
        """
        last = (since, -1)            # (log index, seq) of the last event yielded
        while True:
            addr = self.cluster.resolve(node)
            if addr is None:
                raise ConnectionError("unknown node %s" % node)
            try:
                reader, writer = await asyncio.open_connection(*addr)
            except OSError:
                await asyncio.sleep(0.5)
                continue
            try:
                req = {"type": "SUBSCRIBE", "from": self.user_id, "req_id": self.new_req_id(),
                       "auction_id": auction_id, "since": max(0, last[0] - 1)}
                writer.write((json.dumps(req) + "\n").encode())
                await writer.drain()
                while True:
                    line = await reader.readline()
                    if not line:
                        break
                    msg = json.loads(line)
                    if msg.get("type") != "EVENT":
                        continue
                    key = (int(msg["index"]), int(msg.get("seq", 0)))
                    if key <= last:
                        continue
                    last = key
                    yield msg
            except (OSError, ValueError):
                pass
            finally:
                writer.close()
            await asyncio.sleep(0.5)
