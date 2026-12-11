"""Client side of the name server: register, heartbeat, look up, wait for the voters.

Role: used by every node at start-up (bootstrap, plan Section 4: "each one registers with the
name server and waits until three voters are listed, then starts Raft with that list") and by
users to find nodes. If the name server is down, calls raise `ConnectionError`/`TimeoutError`;
a running node simply keeps its Raft peers (the system survives a name-server crash).
"""
import asyncio
from collections.abc import Callable
from typing import Any

from bidraft.transport.auth import Authenticator
from bidraft.transport.client import PeerClient

NS = "name-server"  # destination id used with PeerClient


class NameClient:
    """Talks to one name server at a fixed (host, port)."""

    def __init__(self, self_id: str, ns_host: str, ns_port: int, *, timeout_s: float = 2.0,
                 faults: Any = None, logger: Any = None,
                 auth: Authenticator | None = None) -> None:
        """`self_id` is the caller's node or user id (goes in the `from` field). Nodes pass the
        cluster key as `auth` (REGISTER and HEARTBEAT need a MAC, D35); users have none."""
        self.self_id = self_id
        self._timeout = timeout_s
        self._seq = 0
        self._client = PeerClient(lambda dst: (ns_host, ns_port) if dst == NS else None,
                                  self_id, faults, logger=logger, auth=auth)

    def _rid(self) -> str:
        self._seq += 1
        return "%s-ns-%d" % (self.self_id, self._seq)

    async def _ask(self, type_: str, **fields: Any) -> dict[str, Any]:
        msg = {"type": type_, "from": self.self_id, "req_id": self._rid(), **fields}
        return await self._client.request(NS, msg, self._timeout)

    async def register(self, node_id: str, role: str, host: str, port: int,
                       ttl_s: int = 30, zone: str = "") -> bool:
        """Register this node; returns True when the name server accepted it."""
        fields: dict[str, Any] = {"zone": zone} if zone else {}
        reply = await self._ask("REGISTER", node_id=node_id, role=role, host=host, port=port,
                                ttl_s=ttl_s, **fields)
        return bool(reply.get("ok"))

    async def heartbeat(self, node_id: str, load: float | None = None) -> bool:
        """Heartbeat (with the node's load, D35); False means the name server forgot this node
        (register again)."""
        fields: dict[str, Any] = {} if load is None else {"load": load}
        reply = await self._ask("HEARTBEAT", node_id=node_id, **fields)
        return bool(reply.get("ok"))

    async def lookup(self, role: str | None = None, node_id: str | None = None,
                     zone: str | None = None) -> list[dict[str, Any]]:
        """SRV-style lookup of live nodes; `zone` (the caller's) sets each record's priority."""
        fields: dict[str, Any] = {}
        if role is not None:
            fields["role"] = role
        if node_id is not None:
            fields["node_id"] = node_id
        if zone:
            fields["zone"] = zone
        reply = await self._ask("LOOKUP", **fields)
        return list(reply.get("data", {}).get("records", []))

    async def wait_for_voters(self, count: int, poll_s: float = 0.25,
                              timeout_s: float | None = None) -> list[dict[str, Any]]:
        """Poll until at least `count` voters are listed (Consul `bootstrap_expect` style).

        Returns the voter records sorted by node id. Tolerates a name server that is not up yet.
        Raises asyncio.TimeoutError after `timeout_s` (None waits forever).
        """
        async def poll() -> list[dict[str, Any]]:
            while True:
                try:
                    voters = await self.lookup("voter")
                    if len(voters) >= count:
                        return voters
                except (asyncio.TimeoutError, ConnectionError):
                    pass  # name server not reachable yet: keep waiting
                await asyncio.sleep(poll_s)

        if timeout_s is None:
            return await poll()
        return await asyncio.wait_for(poll(), timeout_s)

    async def keep_alive(self, node_id: str, role: str | Callable[[], str], host: str, port: int,
                         interval_s: float, stop: asyncio.Event, zone: str = "",
                         load: Callable[[], float] | None = None) -> None:
        """Heartbeat every `interval_s` (with `load()` if given) until `stop` is set; re-register
        (with the same zone, and the role `role()` gives now if it is callable) when forgotten.

        Errors (name server down) are swallowed: the node keeps running and retries.
        """
        while not stop.is_set():
            try:
                if not await self.heartbeat(node_id, None if load is None else load()):
                    await self.register(node_id, role() if callable(role) else role, host,
                                        port, zone=zone)
            except (asyncio.TimeoutError, ConnectionError):
                pass
            try:
                await asyncio.wait_for(stop.wait(), interval_s)
            except asyncio.TimeoutError:
                pass

    async def close(self) -> None:
        """Close the connection."""
        await self._client.close()
