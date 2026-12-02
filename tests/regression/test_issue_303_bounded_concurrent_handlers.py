"""Regression for ISSUE-303: concurrent_async must not spawn unbounded handler tasks.

With `concurrent_async=True` and a handler that waits (a gateway waiting for a Raft commit),
a client flooding one connection grew the number of live tasks without limit because the read
loop never paused. The server now stops reading while `max_inflight_per_conn` handlers of that
connection are running (TCP back-pressure on the sender). Flow: server read loop -> `_dispatch`.
"""
from __future__ import annotations

import asyncio
from typing import Any

import pytest

from bidraft.transport import MessageServer, Reply
from tests.unit.transport._aio import LOCALHOST, run, wait_until


class Gate:
    """Async handler that blocks on an event and records peak concurrency."""

    def __init__(self) -> None:
        self.event = asyncio.Event()
        self.running = 0
        self.peak = 0
        self.done = 0

    async def __call__(self, msg: dict[str, Any], reply: Reply) -> None:
        self.running += 1
        self.peak = max(self.peak, self.running)
        try:
            await self.event.wait()
        finally:
            self.running -= 1
            self.done += 1


def flood(n: int) -> bytes:
    return b"".join(b'{"type":"X","n":%d}\n' % i for i in range(n))


@pytest.mark.regression
def test_limit_is_enforced_then_everything_is_still_handled():
    async def go() -> None:
        gate = Gate()
        server = MessageServer(
            LOCALHOST, 0, gate, concurrent_async=True, max_inflight_per_conn=8
        )
        await server.start()
        _r, w = await asyncio.open_connection(LOCALHOST, server.bound_port)
        w.write(flood(100))
        await w.drain()
        await wait_until(lambda: gate.running == 8, what="8 handlers running")
        await asyncio.sleep(0.2)
        assert gate.running == 8 and gate.peak == 8  # the read loop paused
        gate.event.set()
        await wait_until(lambda: gate.done == 100, what="all 100 handled")
        assert gate.peak == 8
        w.close()
        await server.stop()

    run(go())


@pytest.mark.regression
def test_default_limit_bounds_a_flood():
    async def go() -> None:
        gate = Gate()
        server = MessageServer(LOCALHOST, 0, gate, concurrent_async=True)
        await server.start()
        _r, w = await asyncio.open_connection(LOCALHOST, server.bound_port)
        w.write(flood(5000))
        await w.drain()
        await asyncio.sleep(0.5)
        assert 0 < gate.peak <= 1024
        gate.event.set()
        await server.stop()
        w.close()

    run(go())


@pytest.mark.regression
def test_invalid_limit_is_rejected():
    with pytest.raises(ValueError):
        MessageServer(LOCALHOST, 0, lambda m, r: None, max_inflight_per_conn=0)
