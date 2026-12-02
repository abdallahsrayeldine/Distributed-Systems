"""Regression for ISSUE-301: a deeply nested JSON line must be a MalformedMessage, not a crash.

`json.loads` raises RecursionError (not ValueError) on e.g. 200000 opening brackets. That used
to escape `decode_line`, kill the connection task of `MessageServer` and the reader task of
`PeerClient`, and the line was not counted as malformed. Flow: framing -> server/client read
loops.
"""
from __future__ import annotations

import asyncio
from typing import Any

import pytest

from bidraft.transport import MessageServer, PeerClient, Reply
from bidraft.transport.framing import MalformedMessage, decode_line
from tests.unit.transport._aio import LOCALHOST, run, wait_until

DEEP = b"[" * 200_000 + b"]" * 200_000 + b"\n"


@pytest.mark.regression
def test_decode_line_turns_recursion_error_into_malformed_message():
    with pytest.raises(MalformedMessage):
        decode_line(DEEP)


@pytest.mark.regression
def test_server_survives_deeply_nested_line_and_delivers_the_next_message():
    async def go() -> None:
        got: list[dict[str, Any]] = []
        errors: list[str] = []
        loop = asyncio.get_running_loop()
        loop.set_exception_handler(lambda _l, ctx: errors.append(str(ctx.get("message"))))

        def handler(msg: dict[str, Any], reply: Reply) -> None:
            got.append(msg)

        server = MessageServer(LOCALHOST, 0, handler)
        await server.start()
        _r, w = await asyncio.open_connection(LOCALHOST, server.bound_port)
        w.write(DEEP + b'{"type":"X"}\n')
        await w.drain()
        await wait_until(lambda: got, what="the valid message after the nested line")
        assert server.stats["malformed"] == 1
        assert not errors
        w.close()
        await server.stop()

    run(go())


@pytest.mark.regression
def test_client_reader_survives_deeply_nested_reply():
    async def go() -> None:
        async def serve(r: asyncio.StreamReader, w: asyncio.StreamWriter) -> None:
            line = await r.readline()
            assert line
            w.write(DEEP + b'{"type":"R","reply_to":"q1","ok":true}\n')
            await w.drain()

        srv = await asyncio.start_server(serve, LOCALHOST, 0)
        port = srv.sockets[0].getsockname()[1]
        client = PeerClient({"s": (LOCALHOST, port)}.get, "c", None)
        reply = await client.request("s", {"type": "Q", "req_id": "q1"}, 3.0)
        assert reply["ok"] is True
        assert client.stats["malformed"] == 1
        await client.close()
        srv.close()

    run(go())
