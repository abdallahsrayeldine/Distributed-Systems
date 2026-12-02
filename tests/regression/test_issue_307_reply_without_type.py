"""Regression for ISSUE-307: a reply sent without a `type` must still reach the requester.

`Reply` accepted `{"ok": True}` and wrote it, but `PeerClient` (via `decode_line`) dropped it as
malformed, so `request()` just timed out. `Reply` now fills in a default type. Flow: handler ->
Reply -> wire -> PeerClient._read_loop -> request().
"""
from __future__ import annotations

from typing import Any

import pytest

from bidraft.transport import MessageServer, PeerClient, Reply
from tests.unit.transport._aio import LOCALHOST, run


@pytest.mark.regression
def test_reply_without_type_resolves_the_request():
    async def go() -> None:
        async def handler(msg: dict[str, Any], reply: Reply) -> None:
            await reply({"ok": True})

        server = MessageServer(LOCALHOST, 0, handler)
        await server.start()
        client = PeerClient({"s": (LOCALHOST, server.bound_port)}.get, "c", None)
        reply = await client.request("s", {"type": "Q"}, 2.0)
        assert reply["ok"] is True
        assert isinstance(reply["type"], str)
        assert client.stats["malformed"] == 0
        await client.close()
        await server.stop()

    run(go())
