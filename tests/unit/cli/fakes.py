"""A fake node for CLI tests: a real MessageServer on its own thread running a scripted handler.

Role: lets the synchronous CLI `main()` and the async `UserClient` be tested over real sockets
without Raft. The handler records every request so tests can assert on request ids.
"""
import asyncio
import threading
from collections.abc import Awaitable, Callable
from typing import Any

from bidraft.transport.server import MessageServer, Reply

Handler = Callable[[dict[str, Any], Reply], Awaitable[None]]


class FakeNode:
    """Runs `handler` behind a MessageServer on 127.0.0.1 and an ephemeral port."""

    def __init__(self, handler: Handler) -> None:
        self.requests: list[dict[str, Any]] = []
        self._handler = handler
        self._loop = asyncio.new_event_loop()
        self._server: MessageServer | None = None
        self._ready = threading.Event()
        self.port = 0
        self._thread = threading.Thread(target=self._run, daemon=True)

    async def _record_and_handle(self, msg: dict[str, Any], reply: Reply) -> None:
        self.requests.append(msg)
        await self._handler(msg, reply)

    def _run(self) -> None:
        asyncio.set_event_loop(self._loop)
        self._server = MessageServer("127.0.0.1", 0, self._record_and_handle,
                                     concurrent_async=True)
        self._loop.run_until_complete(self._server.start())
        self.port = self._server.bound_port
        self._ready.set()
        self._loop.run_forever()

    def __enter__(self) -> "FakeNode":
        self._thread.start()
        assert self._ready.wait(5)
        return self

    def __exit__(self, *exc: object) -> None:
        assert self._server is not None
        asyncio.run_coroutine_threadsafe(self._server.stop(), self._loop).result(5)
        self._loop.call_soon_threadsafe(self._loop.stop)
        self._thread.join(5)

    @property
    def addr(self) -> dict[str, Any]:
        """Cluster entry for this node."""
        return {"host": "127.0.0.1", "port": self.port}


def result(ok: bool = True, code: str = "OK", data: dict[str, Any] | None = None,
           index: int | None = None) -> dict[str, Any]:
    """A RESULT message body."""
    msg: dict[str, Any] = {"type": "RESULT", "from": "fake", "req_id": "fake-1", "ok": ok,
                           "code": code, "data": data or {}}
    if index is not None:
        msg["index"] = index
    return msg
