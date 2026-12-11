"""MessageServer and PeerClient with a cluster key (D35, S27), over real localhost sockets."""
from __future__ import annotations

import asyncio
from typing import Any

import pytest

from bidraft.transport import Authenticator, MessageServer, PeerClient, Reply

from ._aio import LOCALHOST, run, wait_until

pytestmark = pytest.mark.unit

KEY = Authenticator(bytes(range(32)))
OTHER = Authenticator(bytes(32))


class Handler:
    """Records messages that reach the handler and answers each one."""

    def __init__(self) -> None:
        """No messages yet."""
        self.seen: list[dict[str, Any]] = []

    async def __call__(self, msg: dict[str, Any], reply: Reply) -> None:
        """Record and answer OK."""
        self.seen.append(msg)
        await reply({"type": "RESULT", "from": "srv", "ok": True, "code": "OK", "data": {}})


async def serve(handler: Handler, auth: Authenticator | None) -> MessageServer:
    """A started server on a free port."""
    server = MessageServer(LOCALHOST, 0, handler, auth=auth)
    await server.start()
    return server


def client(server: MessageServer, auth: Authenticator | None) -> PeerClient:
    """A client that reaches `server` as destination "s"."""
    return PeerClient(lambda _d: (LOCALHOST, server.bound_port), "c", auth=auth,
                      backoff_initial_s=0.02)


def msg(type_: str, rid: str, **fields: Any) -> dict[str, Any]:
    """A message with the common envelope."""
    return {"type": type_, "from": "c", "req_id": rid, **fields}


def test_signed_control_messages_pass_and_replies_are_signed() -> None:
    async def go() -> None:
        h = Handler()
        server = await serve(h, KEY)
        c = client(server, KEY)
        try:
            r = await c.request("s", msg("FAULT", "c-1", action="heal"), 3.0)
            assert r["ok"] and KEY.verify(r)
            assert h.seen and KEY.verify(h.seen[0])
        finally:
            await c.close()
            await server.stop()

    run(go())


def test_unsigned_or_wrongly_signed_control_messages_are_refused_before_the_handler() -> None:
    async def go() -> None:
        h = Handler()
        server = await serve(h, KEY)
        bare, wrong = client(server, None), client(server, OTHER)
        try:
            r = await bare.request("s", msg("FAULT", "c-1", action="partition", targets=["n1"]),
                                   3.0)
            assert not r["ok"] and r["code"] == "UNAUTHENTICATED"
            r = await bare.request("s", msg("KILL", "c-2", node_id="n1"), 3.0)
            assert r["code"] == "UNAUTHENTICATED"
            assert h.seen == [] and server.stats["unauthenticated"] == 2
            # a client with another key does not even accept the server's (validly signed) reply
            with pytest.raises(asyncio.TimeoutError):
                await wrong.request("s", msg("LIST", "c-3"), 0.5)
            assert h.seen == [] and wrong.stats["recv_unauthenticated"] == 1
        finally:
            await bare.close()
            await wrong.close()
            await server.stop()

    run(go())


def test_unsigned_raft_messages_are_dropped_silently() -> None:
    async def go() -> None:
        h = Handler()
        server = await serve(h, KEY)
        bare = client(server, None)
        try:
            bare.send("s", msg("APPEND_ENTRIES", "x-1", term=99, entries=[]))
            await wait_until(lambda: server.stats["unauthenticated"] == 1, 3.0, "the drop")
            with pytest.raises(asyncio.TimeoutError):
                await bare.request("s", msg("REQUEST_VOTE", "x-2", term=99), 0.5)
            assert h.seen == []
        finally:
            await bare.close()
            await server.stop()

    run(go())


def test_user_messages_stay_open_to_clients_without_the_key() -> None:
    async def go() -> None:
        h = Handler()
        server = await serve(h, KEY)
        user = client(server, None)
        try:
            r = await user.request("s", msg("PLACE_BID", "u-1", auction_id="a", user="u",
                                            amount=5), 3.0)
            assert r["ok"] and "auth" in r              # signed, but the user does not check
            assert len(h.seen) == 1
        finally:
            await user.close()
            await server.stop()

    run(go())


def test_a_client_with_the_key_drops_unsigned_replies() -> None:
    async def go() -> None:
        h = Handler()
        server = await serve(h, None)                     # a server without the key
        c = client(server, KEY)
        try:
            with pytest.raises(asyncio.TimeoutError):
                await c.request("s", msg("STATUS", "c-1"), 0.5)
            assert c.stats["recv_unauthenticated"] == 1
            assert len(h.seen) == 1 and "auth" in h.seen[0]   # it accepted our signed request
        finally:
            await c.close()
            await server.stop()

    run(go())


def test_without_keys_nothing_changes() -> None:
    async def go() -> None:
        h = Handler()
        server = await serve(h, None)
        c = client(server, None)
        try:
            r = await c.request("s", msg("FAULT", "c-1", action="heal"), 3.0)
            assert r["ok"] and "auth" not in r and "auth" not in h.seen[0]
        finally:
            await c.close()
            await server.stop()

    run(go())
