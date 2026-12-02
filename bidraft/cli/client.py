"""User-side client library: writes with leader redirection and retry, reads, and watching.

Role: used by the CLI, the load generator and the dashboard backend. A write is retried with the
**same request id** until it is answered or the deadline passes, so a resend after a timeout or a
crash never counts twice (plan Section 5.2, state-machine idempotency V09). `NOT_LEADER` replies
are followed to the named leader; unreachable nodes are skipped.
"""
import asyncio
import itertools
import json
import time
from collections.abc import AsyncIterator
from typing import Any

from bidraft.cli.cluster import Cluster
from bidraft.transport.client import PeerClient

WRITE_TYPES = ("CREATE_AUCTION", "DEPOSIT", "PLACE_BID")


class UserClient:
    """Talks to a cluster described by a `Cluster`, starting from `entry_nodes`."""

    def __init__(self, user_id: str, cluster: Cluster, entry_nodes: list[str] | None = None,
                 *, request_timeout_s: float = 3.0) -> None:
        """`entry_nodes` are tried first, in order (default: all nodes in file order)."""
        self.user_id = user_id
        self.cluster = cluster
        self.entry_nodes = entry_nodes or cluster.node_ids()
        self._timeout = request_timeout_s
        self._seq = itertools.count(1)
        self._prefix = "%s-%d" % (user_id, int(time.time() * 1000) % 10_000_000)
        self.last_node: str | None = None
        self._client = PeerClient(cluster.resolve, user_id)

    def new_req_id(self) -> str:
        """A request id unique to this client instance and process start."""
        return "%s-%d" % (self._prefix, next(self._seq))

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
        msg = {"type": type_, "from": self.user_id, "req_id": rid, **fields}
        order = list(self.entry_nodes)
        end = time.monotonic() + deadline_s
        leader_hint: str | None = None
        attempt = 0
        last_error = "no node reachable"
        while time.monotonic() < end:
            target = leader_hint or order[attempt % len(order)]
            attempt += 1
            leader_hint = None
            if self.cluster.resolve(target) is None:
                continue
            try:
                reply = await self._client.request(
                    target, dict(msg), min(self._timeout, max(0.1, end - time.monotonic())))
            except (asyncio.TimeoutError, ConnectionError, ValueError) as exc:
                last_error = "%s: %s" % (target, type(exc).__name__)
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
                continue
            self.last_node = target
            return reply
        return {"type": "RESULT", "ok": False, "code": "UNAVAILABLE", "req_id": rid,
                "data": {"error": last_error}}

    async def read(self, type_: str, node: str | None = None, **fields: Any) -> dict[str, Any]:
        """Send a read-only request (QUERY, STATUS, LOG_TAIL, METRICS); falls back across nodes."""
        candidates = [node] if node else list(self.entry_nodes)
        last: Exception | None = None
        for target in candidates:
            msg = {"type": type_, "from": self.user_id, "req_id": self.new_req_id(), **fields}
            try:
                return await self._client.request(target, msg, self._timeout)
            except (asyncio.TimeoutError, ConnectionError, ValueError) as exc:
                last = exc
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
