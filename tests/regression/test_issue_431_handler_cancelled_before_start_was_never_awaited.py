"""ISSUE-431: a handler task cancelled before it started left its coroutine never awaited.

With `concurrent_async=True` the server wraps each handler coroutine in a task. `stop()` cancels
those tasks; one that had not started yet never awaited its coroutine, and Python warned
"coroutine 'Node._handle_client' was never awaited" at shutdown (seen in a load-generator
scenario once membership changes altered the timing). The coroutine is now closed when its task
is cancelled before it ran.
"""
from __future__ import annotations

import asyncio
import inspect
from typing import Any

import pytest

from bidraft.transport.server import MessageServer, _Conn

pytestmark = pytest.mark.regression


def test_a_handler_cancelled_before_it_starts_is_closed() -> None:
    async def handler() -> None:
        await asyncio.sleep(0)

    async def go() -> Any:
        server = MessageServer("127.0.0.1", 0, lambda m, r: None, concurrent_async=True)
        conn = _Conn(writer=None)  # type: ignore[arg-type]
        coro = handler()
        server._spawn(conn, coro, {"type": "STATUS"})
        for task in conn.tasks:
            task.cancel()                     # as stop() does, before the task ever ran
        await asyncio.sleep(0)
        await asyncio.sleep(0)
        return inspect.getcoroutinestate(coro)

    assert asyncio.run(go()) == inspect.CORO_CLOSED
