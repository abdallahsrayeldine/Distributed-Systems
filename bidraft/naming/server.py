"""The name server process: REGISTER, HEARTBEAT, LOOKUP over the JSON transport.

Role: plan Section 4. One fixed process on a high port. It stores addresses only and never
says which node leads (followers answer NOT_LEADER). Started by `python -m bidraft.naming`.
Called by: `NameClient` in nodes and users. Uses `Registry` for the data and
`transport.MessageServer` for the sockets.
"""
import asyncio
import time
from collections.abc import Callable
from typing import Any

from bidraft import messages
from bidraft.naming.registry import Registry
from bidraft.transport.auth import Authenticator
from bidraft.transport.server import MessageServer, Reply

Logger = Callable[..., None]


class NameServer:
    """Wraps a Registry in a MessageServer and expires silent nodes in the background."""

    def __init__(self, host: str = "0.0.0.0", port: int = 47002, *,
                 heartbeat_interval_s: float = 5.0, logger: Logger | None = None,
                 clock_ms: Callable[[], int] | None = None, node_id: str = "ns",
                 auth: Authenticator | None = None) -> None:
        """`port=0` picks a free port. `clock_ms` is injectable for tests. With `auth`, REGISTER
        and HEARTBEAT need the cluster key (D35, S27); LOOKUP stays open to users."""
        self.node_id = node_id
        self.registry = Registry(heartbeat_interval_s)
        self._clock = clock_ms or (lambda: int(time.monotonic() * 1000))
        self._logger = logger
        self._seq = 0
        self._server = MessageServer(host, port, self._handle, logger=logger, auth=auth)
        self._sweeper: asyncio.Task[None] | None = None

    @property
    def bound_port(self) -> int:
        """The port actually listened on."""
        return self._server.bound_port

    async def start(self) -> None:
        """Start listening and the expiry sweeper."""
        await self._server.start()
        self._sweeper = asyncio.get_running_loop().create_task(self._sweep())

    async def stop(self) -> None:
        """Stop the sweeper and the server."""
        if self._sweeper is not None:
            self._sweeper.cancel()
            try:
                await self._sweeper
            except asyncio.CancelledError:
                pass
            self._sweeper = None
        await self._server.stop()

    async def _sweep(self) -> None:
        """Remove nodes that missed three heartbeats; check about twice per interval."""
        period = max(0.05, self.registry.heartbeat_interval_ms / 2000.0)
        while True:
            await asyncio.sleep(period)
            for node_id in self.registry.expire(self._clock()):
                self._log("node_expired", node=node_id)

    async def _handle(self, msg: dict[str, Any], reply: Reply) -> None:
        """Dispatch one request and always answer with a RESULT."""
        self._seq += 1
        rid = "%s-%d" % (self.node_id, self._seq)
        error = messages.validate(msg)
        if error:
            await reply(self._result(rid, False, "INVALID", {"error": error}))
            return
        now = self._clock()
        kind = msg["type"]
        try:
            if kind == "REGISTER":
                record = self.registry.register(
                    msg["node_id"], msg["role"], msg["host"], msg["port"], now,
                    msg.get("ttl_s", 30), msg.get("zone", ""))
                self._log("node_registered", node=record["node_id"], role=record["role"])
                await reply(self._result(rid, True, "OK", {"record": record}))
            elif kind == "HEARTBEAT":
                ok = self.registry.heartbeat(msg["node_id"], now, msg.get("load"))
                await reply(self._result(rid, ok, "OK" if ok else "UNKNOWN_NODE", {}))
            elif kind == "LOOKUP":
                records = self.registry.lookup(now, msg.get("role"), msg.get("node_id"),
                                               msg.get("zone"))
                await reply(self._result(rid, True, "OK", {"records": records}))
            else:
                await reply(self._result(rid, False, "UNSUPPORTED", {"type": kind}))
        except ValueError as exc:
            await reply(self._result(rid, False, "INVALID", {"error": str(exc)}))

    def _result(self, rid: str, ok: bool, code: str, data: dict[str, Any]) -> dict[str, Any]:
        """Build a RESULT reply (`reply_to` is added by Reply)."""
        return {"type": "RESULT", "from": self.node_id, "req_id": rid, "ok": ok, "code": code,
                "data": data}

    def _log(self, event: str, **fields: Any) -> None:
        if self._logger is not None:
            self._logger(event, **fields)


async def run_forever(host: str, port: int, heartbeat_interval_s: float,
                      auth: Authenticator | None = None) -> None:
    """Run a name server until cancelled (used by `python -m bidraft.naming`)."""
    server = NameServer(host, port, heartbeat_interval_s=heartbeat_interval_s,
                        logger=lambda event, **f: print(event, f, flush=True), auth=auth)
    await server.start()
    print("name server listening on port", server.bound_port, flush=True)
    try:
        await asyncio.Event().wait()
    finally:
        await server.stop()
