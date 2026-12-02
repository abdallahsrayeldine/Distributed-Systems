"""Tests of FaultLayer wired into MessageServer and PeerClient over real sockets.

Module role: proves the hook points work end to end: drop_to at the sender, drop_from and
partition at the receiver, delays that really delay (and keep order), FAULT messages answered
by the server and never faulted themselves (a partitioned node can still be healed).
"""
from __future__ import annotations

import random
import time
from typing import Any

import pytest

from bidraft.faults import FaultLayer
from bidraft.transport import MessageServer, PeerClient, Reply

from ._aio import LOCALHOST, run, wait_until

pytestmark = pytest.mark.unit


class Collector:
    """Records received messages."""

    def __init__(self) -> None:
        """Start empty."""
        self.msgs: list[dict[str, Any]] = []

    def __call__(self, msg: dict[str, Any], reply: Reply) -> None:
        """Record the message."""
        self.msgs.append(msg)


async def settle(client: PeerClient, dst: str, sent: int) -> None:
    """Wait until the client has pushed `sent` messages onto the wire."""
    await wait_until(lambda: client.stats["sent"] >= sent, what="messages written")


def test_drop_to_drops_at_the_sender_then_heal_restores():
    async def go() -> None:
        col = Collector()
        server = MessageServer(LOCALHOST, 0, col)
        await server.start()
        faults = FaultLayer("c")
        client = PeerClient({"s": (LOCALHOST, server.bound_port)}.get, "c", faults)
        faults.apply_rule("drop_to", ["s"])
        client.send("s", {"type": "M", "i": 1})
        assert client.stats["dropped_fault"] == 1 and client.queue_len("s") == 0
        faults.apply_rule("heal")
        client.send("s", {"type": "M", "i": 2})
        await wait_until(lambda: len(col.msgs) == 1)
        assert col.msgs[0]["i"] == 2
        await client.close()
        await server.stop()

    run(go())


def test_drop_to_is_per_destination():
    async def go() -> None:
        cols = {"s1": Collector(), "s2": Collector()}
        servers = {n: MessageServer(LOCALHOST, 0, c) for n, c in cols.items()}
        for s in servers.values():
            await s.start()
        addrs = {n: (LOCALHOST, s.bound_port) for n, s in servers.items()}
        faults = FaultLayer("c")
        faults.apply_rule("drop_to", ["s1"])
        client = PeerClient(addrs.get, "c", faults)
        client.send("s1", {"type": "M"})
        client.send("s2", {"type": "M"})
        await wait_until(lambda: len(cols["s2"].msgs) == 1)
        await settle(client, "s2", 1)
        assert cols["s1"].msgs == []
        await client.close()
        for s in servers.values():
            await s.stop()

    run(go())


def test_drop_from_and_partition_drop_inbound_on_the_server():
    async def go() -> None:
        col = Collector()
        faults = FaultLayer("srv")
        server = MessageServer(LOCALHOST, 0, col, faults=faults)
        await server.start()
        addr = {"s": (LOCALHOST, server.bound_port)}
        a = PeerClient(addr.get, "a", None)
        b = PeerClient(addr.get, "b", None)
        faults.apply_rule("drop_from", ["a"])
        faults.apply_rule("partition", ["b"])
        a.send("s", {"type": "M", "who": "a"})
        b.send("s", {"type": "M", "who": "b"})
        await wait_until(lambda: server.stats["faulted"] == 2, what="both dropped")
        assert col.msgs == []
        faults.apply_rule("heal", ["a"])
        a.send("s", {"type": "M", "who": "a2"})
        await wait_until(lambda: len(col.msgs) == 1)
        assert col.msgs[0]["who"] == "a2"
        b.send("s", {"type": "M", "who": "b2"})  # b is still partitioned
        await wait_until(lambda: server.stats["faulted"] == 3)
        assert len(col.msgs) == 1
        counters = faults.describe()["counters"]
        assert counters["dropped"] == 3
        assert counters["dropped_by_rule"] == {"drop_to": 0, "drop_from": 1, "partition": 2}
        await a.close()
        await b.close()
        await server.stop()

    run(go())


def test_partition_blocks_both_directions_of_a_pair_of_nodes():
    """Two nodes; the partition set on node a cuts a<->b even though b has no rules."""

    async def go() -> None:
        cols = {"a": Collector(), "b": Collector()}
        faults_a = FaultLayer("a")
        servers = {
            "a": MessageServer(LOCALHOST, 0, cols["a"], faults=faults_a),
            "b": MessageServer(LOCALHOST, 0, cols["b"]),
        }
        for s in servers.values():
            await s.start()
        addrs = {n: (LOCALHOST, s.bound_port) for n, s in servers.items()}
        ca = PeerClient(addrs.get, "a", faults_a)
        cb = PeerClient(addrs.get, "b", None)
        faults_a.apply_rule("partition", ["b"])
        ca.send("b", {"type": "M", "d": "a->b"})
        cb.send("a", {"type": "M", "d": "b->a"})
        await wait_until(lambda: servers["a"].stats["faulted"] == 1)
        assert cols["a"].msgs == [] and cols["b"].msgs == []
        faults_a.apply_rule("heal")
        ca.send("b", {"type": "M", "d": "a->b"})
        cb.send("a", {"type": "M", "d": "b->a"})
        await wait_until(lambda: cols["a"].msgs and cols["b"].msgs, what="traffic after heal")
        await ca.close()
        await cb.close()
        for s in servers.values():
            await s.stop()

    run(go())


def test_delay_really_delays_and_keeps_order():
    async def go() -> None:
        col = Collector()
        server = MessageServer(LOCALHOST, 0, col)
        await server.start()
        faults = FaultLayer("c", rng=random.Random(1))
        client = PeerClient({"s": (LOCALHOST, server.bound_port)}.get, "c", faults)
        faults.apply_rule("delay_to", ["s"], ms=300)
        t0 = time.perf_counter()
        client.send("s", {"type": "M", "i": 1})
        client.send("s", {"type": "M", "i": 2})
        await wait_until(lambda: len(col.msgs) == 2, timeout=10)
        assert time.perf_counter() - t0 >= 0.25  # 300 ms injected (with timer tolerance)
        assert [m["i"] for m in col.msgs] == [1, 2]
        assert faults.describe()["counters"]["delayed"] == 2
        # Without the rule messages are prompt again.
        faults.apply_rule("heal")
        t1 = time.perf_counter()
        client.send("s", {"type": "M", "i": 3})
        await wait_until(lambda: len(col.msgs) == 3)
        assert time.perf_counter() - t1 < 0.25
        await client.close()
        await server.stop()

    run(go())


def test_jittered_delay_keeps_per_destination_order():
    async def go() -> None:
        col = Collector()
        server = MessageServer(LOCALHOST, 0, col)
        await server.start()
        faults = FaultLayer("c", rng=random.Random(7))
        client = PeerClient({"s": (LOCALHOST, server.bound_port)}.get, "c", faults)
        faults.apply_rule("delay_to", ["s"], ms=5, jitter_ms=40)
        for i in range(20):
            client.send("s", {"type": "M", "i": i})
        await wait_until(lambda: len(col.msgs) == 20, timeout=15)
        assert [m["i"] for m in col.msgs] == list(range(20))
        await client.close()
        await server.stop()

    run(go())


def test_fault_message_round_trip_through_server_and_heal_of_partitioned_node():
    async def go() -> None:
        col = Collector()
        faults = FaultLayer("n1")
        server = MessageServer(LOCALHOST, 0, col, faults=faults)
        await server.start()
        # "admin" is the tool sending FAULT; "n2" is a peer we partition away.
        admin = PeerClient({"n1": (LOCALHOST, server.bound_port)}.get, "admin", None)
        peer = PeerClient({"n1": (LOCALHOST, server.bound_port)}.get, "n2", None)
        partition = {"type": "FAULT", "action": "partition", "targets": ["admin", "n2"]}
        r = await admin.request("n1", partition, 5.0)
        assert r["type"] == "FAULT_REPLY" and r["ok"] is True and r["from"] == "n1"
        assert r["reply_to"]
        assert r["state"]["partition"] == ["admin", "n2"]
        peer.send("n1", {"type": "M"})
        await wait_until(lambda: server.stats["faulted"] == 1)
        # The admin itself is partitioned, yet its FAULT heal still gets through and is answered.
        r = await admin.request("n1", {"type": "FAULT", "action": "heal"}, 5.0)
        assert r["ok"] is True and r["state"]["partition"] == []
        peer.send("n1", {"type": "M", "after": True})
        await wait_until(lambda: len(col.msgs) == 1)
        assert col.msgs[0]["after"] is True  # FAULT was handled by the layer, not the handler
        r = await admin.request("n1", {"type": "FAULT", "action": "bogus"}, 5.0)
        assert r["ok"] is False and "unknown action" in r["error"]
        await admin.close()
        await peer.close()
        await server.stop()

    run(go())


def test_faults_are_logged_through_the_injected_logger():
    async def go() -> None:
        events: list[tuple[str, dict[str, Any]]] = []
        faults = FaultLayer("c", logger=lambda e, **f: events.append((e, f)))
        client = PeerClient({}.get, "c", faults)
        faults.apply_rule("drop_to", ["s"])
        client.send("s", {"type": "APPEND_ENTRIES"})
        names = [e for e, _ in events]
        assert names == ["fault_rule", "fault_drop"]
        assert events[1][1] == {
            "direction": "send", "peer": "s", "msg_type": "APPEND_ENTRIES", "rule": "drop_to",
        }
        await client.close()

    run(go())


def test_faulted_reply_is_not_delivered_so_request_times_out():
    async def go() -> None:
        async def echo(msg: dict[str, Any], reply: Reply) -> None:
            await reply({"type": "R", "from": "s"})

        faults = FaultLayer("s")
        server = MessageServer(LOCALHOST, 0, echo, faults=faults)
        await server.start()
        client = PeerClient({"s": (LOCALHOST, server.bound_port)}.get, "c", None)
        assert (await client.request("s", {"type": "Q"}, 5.0))["type"] == "R"
        faults.apply_rule("drop_to", ["c"])  # replies to c are lost
        import asyncio

        with pytest.raises(asyncio.TimeoutError):
            await client.request("s", {"type": "Q"}, 0.3)
        assert faults.describe()["counters"]["dropped_by_rule"]["drop_to"] == 1
        await client.close()
        await server.stop()

    run(go())


def test_client_side_on_recv_drops_replies_from_a_dropped_source():
    async def go() -> None:
        async def echo(msg: dict[str, Any], reply: Reply) -> None:
            await reply({"type": "R", "from": "s"})

        server = MessageServer(LOCALHOST, 0, echo)
        await server.start()
        faults = FaultLayer("c")
        client = PeerClient({"s": (LOCALHOST, server.bound_port)}.get, "c", faults)
        faults.apply_rule("drop_from", ["s"])
        import asyncio

        with pytest.raises(asyncio.TimeoutError):
            await client.request("s", {"type": "Q"}, 0.3)
        assert client.stats["recv_faulted"] == 1
        faults.apply_rule("heal")
        assert (await client.request("s", {"type": "Q"}, 5.0))["type"] == "R"
        await client.close()
        await server.stop()

    run(go())
