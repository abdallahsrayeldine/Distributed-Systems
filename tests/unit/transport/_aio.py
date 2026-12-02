"""Async test helpers for the transport tests (no pytest-asyncio needed).

Role: `run` executes a coroutine to completion with a global deadline, `wait_until` polls a
condition instead of sleeping for a fixed time. Tests stay plain `def` functions: an
`async def` test would be silently skipped without a plugin.
"""
from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable
from typing import Any, TypeVar

T = TypeVar("T")

LOCALHOST = "127.0.0.1"  # never "localhost": on Windows that may try ::1 first


def run(coro: Awaitable[T], timeout: float = 30.0) -> T:
    """Run `coro` in a fresh event loop; fail instead of hanging after `timeout` seconds."""

    async def main() -> T:
        return await asyncio.wait_for(coro, timeout)

    return asyncio.run(main())


async def wait_until(
    predicate: Callable[[], Any], timeout: float = 10.0, what: str = "condition"
) -> None:
    """Poll `predicate` every 10 ms until it is truthy; raise AssertionError after `timeout`."""
    loop = asyncio.get_running_loop()
    deadline = loop.time() + timeout
    while not predicate():
        if loop.time() > deadline:
            raise AssertionError(f"timed out waiting for {what}")
        await asyncio.sleep(0.01)
