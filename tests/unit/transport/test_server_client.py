"""Tests of MessageServer and PeerClient over real localhost sockets.

Module role: proves the transport contract (section 5): request/response by req_id, ordered
delivery, reconnect after a server restart, robustness against malformed and oversize input,
bounded queue with drop-oldest, never blocking the caller, clean shutdown.
All tests are plain functions driving a coroutine through `run`.
"""
from __future__ import annotations

import asyncio
import time
from typing import Any

import pytest

from bidraft.transport import MessageServer, PeerClient, Reply

from ._aio import LOCALHOST, run, wait_until

pytestmark = pytest.mark.unit


class Collector:
    """Handler that records every message it gets (sync, so ordering is exact)."""

    def __init__(self) -> None:
        """Start with an empty list."""
        self.msgs: list[dict[str, Any]] = []

    def __call__(self, msg: dict[str, Any], reply: Reply) -> None:
        """Record the message."""
        self.msgs.append(msg)


async def echo(msg: dict[str, Any], reply: Reply) -> None:
    """Async handler: answer ECHO_REPLY carrying the same payload."""
    await reply({"type": "ECHO_REPLY", "from": "srv", "payload": msg.get("payload")})


def client_for(addrs: dict[str, tuple[str, int]], **kw: Any) -> PeerClient:
    """PeerClient for node 'c' resolving through a mutable dict (so tests can move servers)."""
    kw.setdefault("backoff_initial_s", 0.02)
    kw.setdefault("backoff_cap_s", 0.2)
    return PeerClient(addrs.get, "c", None, **kw)


def test_port_zero_and_bound_port():
    async def go() -> None:
        server = MessageServer(LOCALHOST, 0, Collector())
        await server.start()
        assert server.bound_port > 0
        await server.stop()
        await server.stop()  # idempotent

    run(go())


def test_request_response_round_trip_with_async_handler():
    async def go() -> None:
        server = MessageServer(LOCALHOST, 0, echo)
        await server.start()
        client = client_for({"s": (LOCALHOST, server.bound_port)})
        reply = await client.request(
            "s", {"type": "ECHO", "req_id": "r-1", "payload": {"a": [1, 2]}}, 5.0
        )
        assert reply["type"] == "ECHO_REPLY"
        assert reply["reply_to"] == "r-1"  # Reply sets reply_to
        assert reply["payload"] == {"a": [1, 2]}
        await client.close()
        await server.stop()

    run(go())


def test_request_generates_req_id_and_sync_handler_works():
    async def go() -> None:
        seen: list[dict[str, Any]] = []

        async def reply_later(msg: dict[str, Any], reply: Reply) -> None:
            seen.append(msg)
            await reply({"type": "OK", "from": "srv"})

        server = MessageServer(LOCALHOST, 0, reply_later)
        await server.start()
        client = client_for({"s": (LOCALHOST, server.bound_port)})
        r1 = await client.request("s", {"type": "Q"}, 5.0)
        r2 = await client.request("s", {"type": "Q"}, 5.0)
        assert r1["reply_to"] == seen[0]["req_id"] != seen[1]["req_id"] == r2["reply_to"]
        assert seen[0]["from"] == "c"  # the client stamps its identity
        await client.close()
        await server.stop()

    run(go())


def test_sync_handler_may_schedule_reply():
    async def go() -> None:
        def handler(msg: dict[str, Any], reply: Reply) -> None:
            asyncio.get_running_loop().create_task(reply({"type": "PONG", "from": "s"}))

        server = MessageServer(LOCALHOST, 0, handler)
        await server.start()
        client = client_for({"s": (LOCALHOST, server.bound_port)})
        assert (await client.request("s", {"type": "PING"}, 5.0))["type"] == "PONG"
        await client.close()
        await server.stop()

    run(go())


def test_many_messages_arrive_in_order():
    async def go() -> None:
        col = Collector()
        server = MessageServer(LOCALHOST, 0, col)
        await server.start()
        client = client_for({"s": (LOCALHOST, server.bound_port)})
        for i in range(1000):
            client.send("s", {"type": "SEQ", "i": i})
        await wait_until(lambda: len(col.msgs) == 1000, what="1000 messages")
        assert [m["i"] for m in col.msgs] == list(range(1000))
        assert all(m["from"] == "c" for m in col.msgs)
        assert client.stats["sent"] == 1000
        await client.close()
        await server.stop()

    run(go())


def test_send_does_not_mutate_callers_message():
    async def go() -> None:
        col = Collector()
        server = MessageServer(LOCALHOST, 0, col)
        await server.start()
        client = client_for({"s": (LOCALHOST, server.bound_port)})
        msg = {"type": "M", "x": 1}
        client.send("s", msg)
        msg["x"] = 2  # changed after send: the queued snapshot must be unaffected
        await wait_until(lambda: len(col.msgs) == 1)
        assert col.msgs[0]["x"] == 1
        assert msg == {"type": "M", "x": 2}
        await client.close()
        await server.stop()

    run(go())


def test_request_timeout_raises_asyncio_timeout_and_late_reply_is_ignored():
    async def go() -> None:
        release = asyncio.Event()

        async def slow(msg: dict[str, Any], reply: Reply) -> None:
            await release.wait()
            await reply({"type": "LATE", "from": "s"})

        server = MessageServer(LOCALHOST, 0, slow)
        await server.start()
        client = client_for({"s": (LOCALHOST, server.bound_port)})
        with pytest.raises(asyncio.TimeoutError):
            await client.request("s", {"type": "Q"}, 0.2)
        release.set()
        await wait_until(lambda: client.stats["unmatched_replies"] == 1, what="late reply")
        await client.close()
        await server.stop()

    run(go())


def test_concurrent_async_replies_are_matched_by_req_id():
    async def go() -> None:
        async def handler(msg: dict[str, Any], reply: Reply) -> None:
            await asyncio.sleep(0.3 if msg["n"] == 1 else 0.0)  # first request answers last
            await reply({"type": "R", "from": "s", "n": msg["n"]})

        server = MessageServer(LOCALHOST, 0, handler, concurrent_async=True)
        await server.start()
        client = client_for({"s": (LOCALHOST, server.bound_port)})
        slow = asyncio.ensure_future(client.request("s", {"type": "Q", "n": 1}, 5.0))
        fast = asyncio.ensure_future(client.request("s", {"type": "Q", "n": 2}, 5.0))
        r_fast = await fast
        assert not slow.done()  # not blocked behind the slow handler
        r_slow = await slow
        assert (r_fast["n"], r_slow["n"]) == (2, 1)
        await client.close()
        await server.stop()

    run(go())


def test_inline_async_handler_keeps_arrival_order():
    async def go() -> None:
        order: list[int] = []

        async def handler(msg: dict[str, Any], reply: Reply) -> None:
            await asyncio.sleep(0.05 if msg["n"] == 0 else 0.0)
            order.append(msg["n"])

        server = MessageServer(LOCALHOST, 0, handler)  # default: awaited inline
        await server.start()
        client = client_for({"s": (LOCALHOST, server.bound_port)})
        for n in range(3):
            client.send("s", {"type": "M", "n": n})
        await wait_until(lambda: len(order) == 3)
        assert order == [0, 1, 2]
        await client.close()
        await server.stop()

    run(go())


def test_reconnect_after_server_restart():
    async def go() -> None:
        col = Collector()
        addrs: dict[str, tuple[str, int]] = {}
        server = MessageServer(LOCALHOST, 0, col)
        await server.start()
        addrs["s"] = (LOCALHOST, server.bound_port)
        client = client_for(addrs)
        client.send("s", {"type": "M", "i": 1})
        await wait_until(lambda: len(col.msgs) == 1, what="first message")
        await server.stop()
        await wait_until(lambda: not client.connected("s"), what="client notices the close")

        server2 = MessageServer(LOCALHOST, 0, col)  # new port: resolve is asked again
        await server2.start()
        addrs["s"] = (LOCALHOST, server2.bound_port)
        client.send("s", {"type": "M", "i": 2})
        await wait_until(lambda: len(col.msgs) == 2, what="message after restart")
        assert [m["i"] for m in col.msgs] == [1, 2]
        assert client.stats["connects"] == 2
        await client.close()
        await server2.stop()

    run(go())


def test_messages_queued_while_destination_is_unknown_are_delivered_later():
    async def go() -> None:
        col = Collector()
        addrs: dict[str, tuple[str, int]] = {}
        client = client_for(addrs)
        for i in range(5):
            client.send("s", {"type": "M", "i": i})
        await asyncio.sleep(0.1)
        assert client.queue_len("s") == 5 and client.stats["sent"] == 0
        server = MessageServer(LOCALHOST, 0, col)
        await server.start()
        addrs["s"] = (LOCALHOST, server.bound_port)
        await wait_until(lambda: len(col.msgs) == 5, what="queued messages")
        assert [m["i"] for m in col.msgs] == list(range(5))
        await client.close()
        await server.stop()

    run(go())


def test_queue_overflow_drops_oldest_counts_and_never_blocks():
    async def go() -> None:
        col = Collector()
        addrs: dict[str, tuple[str, int]] = {}  # unresolved: nothing can be sent
        client = client_for(addrs, queue_size=5)
        start = time.perf_counter()
        for i in range(2000):
            client.send("s", {"type": "M", "i": i})
        assert time.perf_counter() - start < 2.0  # synchronous, no I/O
        assert client.queue_len("s") == 5
        assert client.stats["dropped_overflow"] == 1995
        server = MessageServer(LOCALHOST, 0, col)
        await server.start()
        addrs["s"] = (LOCALHOST, server.bound_port)
        await wait_until(lambda: len(col.msgs) == 5, what="survivors")
        assert [m["i"] for m in col.msgs] == [1995, 1996, 1997, 1998, 1999]  # newest kept
        await client.close()
        await server.stop()

    run(go())


def test_overflow_fails_the_dropped_request_fast():
    async def go() -> None:
        client = client_for({}, queue_size=1)
        first = asyncio.ensure_future(client.request("s", {"type": "Q", "req_id": "a"}, 5.0))
        await asyncio.sleep(0)
        client.send("s", {"type": "FILL"})  # evicts the queued request
        with pytest.raises(ConnectionError):
            await asyncio.wait_for(first, 2.0)
        await client.close()

    run(go())


def test_oversize_message_is_dropped_by_sender_and_counted():
    async def go() -> None:
        col = Collector()
        server = MessageServer(LOCALHOST, 0, col)
        await server.start()
        client = client_for({"s": (LOCALHOST, server.bound_port)}, max_line_bytes=1000)
        client.send("s", {"type": "BIG", "p": "x" * 5000})
        client.send("s", {"type": "SMALL"})
        await wait_until(lambda: len(col.msgs) == 1)
        assert col.msgs[0]["type"] == "SMALL"
        assert client.stats["dropped_oversize"] == 1
        with pytest.raises(ValueError):
            await client.request("s", {"type": "BIG", "p": "x" * 5000}, 1.0)
        await client.close()
        await server.stop()

    run(go())


async def _close(writer: asyncio.StreamWriter) -> None:
    """Close a raw connection and wait until it is really closed (no resource warnings)."""
    writer.close()
    try:
        await writer.wait_closed()
    except OSError:
        pass


async def _raw(port: int) -> tuple[asyncio.StreamReader, asyncio.StreamWriter]:
    """Open a raw TCP connection to the server (to send hostile bytes)."""
    return await asyncio.open_connection(LOCALHOST, port)


def test_malformed_lines_are_skipped_and_connection_survives():
    async def go() -> None:
        col = Collector()
        log: list[tuple[str, dict[str, Any]]] = []
        server = MessageServer(
            LOCALHOST, 0, col, logger=lambda event, **f: log.append((event, f))
        )
        await server.start()
        reader, writer = await _raw(server.bound_port)
        writer.write(b"garbage\n\n[1,2]\n\xff\xfe\n{\"no_type\":1}\n")
        writer.write(b'{"type":"GOOD","n":1}\n')
        await writer.drain()
        await wait_until(lambda: len(col.msgs) == 1, what="the good message")
        assert col.msgs[0]["n"] == 1
        assert server.stats["malformed"] == 4  # blank line is ignored, not malformed
        assert [e for e, _ in log].count("malformed_message") == 4
        writer.write(b'{"type":"GOOD","n":2}\n')  # same connection still works
        await writer.drain()
        await wait_until(lambda: len(col.msgs) == 2)
        await _close(writer)
        await server.stop()

    run(go())


def test_oversize_line_closes_that_connection_but_server_keeps_serving():
    async def go() -> None:
        col = Collector()
        server = MessageServer(LOCALHOST, 0, col, max_line_bytes=2000)
        await server.start()
        reader, writer = await _raw(server.bound_port)
        writer.write(b'{"type":"X","p":"' + b"a" * 10000 + b'"}\n')
        await writer.drain()
        # The server closes the offending connection: we read EOF (or a reset).
        try:
            data = await asyncio.wait_for(reader.read(), 5.0)
        except ConnectionError:
            data = b""
        assert data == b""
        assert server.stats["oversize"] == 1
        reader2, writer2 = await _raw(server.bound_port)  # new connection is fine
        writer2.write(b'{"type":"OK"}\n')
        await writer2.drain()
        await wait_until(lambda: len(col.msgs) == 1)
        await _close(writer2)
        await _close(writer)
        await server.stop()

    run(go())


def test_truncated_last_line_is_never_handled():
    async def go() -> None:
        col = Collector()
        server = MessageServer(LOCALHOST, 0, col)
        await server.start()
        _, writer = await _raw(server.bound_port)
        writer.write(b'{"type":"HALF","n":')
        await writer.drain()
        await _close(writer)
        await wait_until(lambda: server.stats["malformed"] == 1, what="truncation noticed")
        assert col.msgs == []
        await server.stop()

    run(go())


def test_handler_exceptions_are_contained():
    async def go() -> None:
        calls: list[str] = []

        def handler(msg: dict[str, Any], reply: Reply) -> None:
            calls.append(msg["type"])
            if msg["type"] == "BOOM":
                raise RuntimeError("bug in handler")

        async def async_handler(msg: dict[str, Any], reply: Reply) -> None:
            handler(msg, reply)

        for h in (handler, async_handler):
            calls.clear()
            server = MessageServer(LOCALHOST, 0, h)
            await server.start()
            client = client_for({"s": (LOCALHOST, server.bound_port)})
            client.send("s", {"type": "BOOM"})
            client.send("s", {"type": "FINE"})
            await wait_until(lambda: calls == ["BOOM", "FINE"], what="both handled")
            assert server.stats["handler_errors"] == 1
            await client.close()
            await server.stop()

    run(go())


def test_request_fails_when_connection_drops_after_write():
    async def go() -> None:
        async def never_replies(msg: dict[str, Any], reply: Reply) -> None:
            return None

        server = MessageServer(LOCALHOST, 0, never_replies)
        await server.start()
        client = client_for({"s": (LOCALHOST, server.bound_port)})
        task = asyncio.ensure_future(client.request("s", {"type": "Q"}, 10.0))
        await wait_until(lambda: client.stats["sent"] == 1, what="request written")
        await server.stop()
        with pytest.raises(ConnectionError):
            await asyncio.wait_for(task, 5.0)
        await client.close()

    run(go())


def test_close_fails_pending_requests_and_ignores_later_sends():
    async def go() -> None:
        async def never_replies(msg: dict[str, Any], reply: Reply) -> None:
            return None

        server = MessageServer(LOCALHOST, 0, never_replies)
        await server.start()
        client = client_for({"s": (LOCALHOST, server.bound_port)})
        task = asyncio.ensure_future(client.request("s", {"type": "Q"}, 10.0))
        await wait_until(lambda: client.stats["sent"] == 1)
        await client.close()
        with pytest.raises(ConnectionError):
            await asyncio.wait_for(task, 5.0)
        client.send("s", {"type": "AFTER"})  # no crash
        assert client.stats["dropped_closed"] == 1
        with pytest.raises(ConnectionError):
            await client.request("s", {"type": "Q"}, 1.0)
        await server.stop()

    run(go())


def test_duplicate_in_flight_req_id_is_rejected():
    async def go() -> None:
        client = client_for({})
        first = asyncio.ensure_future(client.request("s", {"type": "Q", "req_id": "x"}, 0.3))
        await asyncio.sleep(0)
        with pytest.raises(ValueError):
            await client.request("s", {"type": "Q", "req_id": "x"}, 0.3)
        with pytest.raises(asyncio.TimeoutError):
            await first
        await client.close()

    run(go())


def test_two_clients_two_servers_exchange_in_both_directions():
    """Two 'nodes' each with a server and a client, like the real Raft wiring."""

    async def go() -> None:
        got = {"a": Collector(), "b": Collector()}
        servers = {n: MessageServer(LOCALHOST, 0, got[n]) for n in got}
        for s in servers.values():
            await s.start()
        addrs = {n: (LOCALHOST, s.bound_port) for n, s in servers.items()}
        clients = {n: PeerClient(addrs.get, n, None) for n in got}
        clients["a"].send("b", {"type": "HELLO", "k": "from-a"})
        clients["b"].send("a", {"type": "HELLO", "k": "from-b"})
        await wait_until(lambda: got["a"].msgs and got["b"].msgs)
        assert got["b"].msgs[0]["from"] == "a" and got["a"].msgs[0]["from"] == "b"
        for c in clients.values():
            await c.close()
        for s in servers.values():
            await s.stop()

    run(go())


def test_timeout_without_a_connection_says_the_request_was_never_sent():
    """D35: a client must tell "never sent" (safe to call UNAVAILABLE) from "sent, no answer"."""
    from bidraft.transport import RequestNotSent

    async def go() -> None:
        client = client_for({"s": (LOCALHOST, 1)}, connect_timeout_s=0.2)
        with pytest.raises(RequestNotSent):
            await client.request("s", {"type": "ECHO", "req_id": "r-ns"}, 0.3)
        await client.close()

    run(go())


def test_timeout_after_the_request_was_written_is_a_plain_timeout():
    from bidraft.transport import RequestNotSent

    async def go() -> None:
        server = MessageServer(LOCALHOST, 0, Collector())     # records, never answers
        await server.start()
        client = client_for({"s": (LOCALHOST, server.bound_port)})
        with pytest.raises(asyncio.TimeoutError) as info:
            await client.request("s", {"type": "ECHO", "req_id": "r-silent"}, 0.5)
        assert not isinstance(info.value, RequestNotSent)
        await client.close()
        await server.stop()

    run(go())
