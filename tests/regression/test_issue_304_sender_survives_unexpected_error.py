"""Regression for ISSUE-304: an unexpected exception must not kill a destination's sender task.

`_connect` only caught OSError/TimeoutError, so a resolver returning an address that makes
`open_connection` raise UnicodeError (or a malformed tuple, IndexError) ended the sender task
silently: queued messages were never sent and no reconnect was attempted. The sender now logs
the error, backs off and carries on. Flow: `PeerClient._run` -> `_connect`.
"""
from __future__ import annotations

from typing import Any

import pytest

from bidraft.transport import MessageServer, PeerClient, Reply
from tests.unit.transport._aio import LOCALHOST, run


async def echo(msg: dict[str, Any], reply: Reply) -> None:
    await reply({"type": "ECHO_REPLY", "ok": True})


@pytest.mark.regression
@pytest.mark.parametrize("bad", [("a" * 100, 1), ("only-host",)])
def test_sender_recovers_after_a_bad_first_resolve(bad: Any):
    async def go() -> None:
        server = MessageServer(LOCALHOST, 0, echo)
        await server.start()
        calls = 0

        def resolve(dst: str) -> Any:
            nonlocal calls
            calls += 1
            return bad if calls == 1 else (LOCALHOST, server.bound_port)

        events: list[str] = []
        client = PeerClient(
            resolve, "c", None, backoff_initial_s=0.02, backoff_cap_s=0.1,
            logger=lambda ev, **kw: events.append(ev),
        )
        reply = await client.request("s", {"type": "Q"}, 3.0)
        assert reply["ok"] is True
        assert client.stats["sender_errors"] >= 1
        assert "sender_error" in events
        await client.close()
        await server.stop()

    run(go())
