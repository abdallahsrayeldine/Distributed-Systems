"""EventHub: ordered de-duplicated feed, fail-over to another node, bounded subscribers."""
from __future__ import annotations

import asyncio
from typing import Any

import pytest

from bidraft.cli.cluster import Cluster
from bidraft.dashboard.hub import LAGGED, EventHub
from bidraft.transport.server import Reply
from tests.unit.cli.fakes import FakeNode

pytestmark = pytest.mark.unit


def feed_node(indexes: list[int]) -> FakeNode:
    """A node whose SUBSCRIBE replays the given log indexes after `since`, one event each."""
    async def handler(msg: dict[str, Any], reply: Reply) -> None:
        if msg["type"] != "SUBSCRIBE":
            return
        for i in indexes:
            if i > int(msg.get("since", 0)):
                await reply({"type": "EVENT", "from": "x", "req_id": "e%d" % i, "index": i,
                             "seq": 0, "event": {"type": "BID", "auction_id": "a1", "index": i}})

    return FakeNode(handler)


async def until(cond: Any, timeout: float = 10.0) -> None:
    """Wait for a condition."""
    end = asyncio.get_running_loop().time() + timeout
    while not cond():
        assert asyncio.get_running_loop().time() < end, "timed out"
        await asyncio.sleep(0.02)


def test_hub_follows_one_node_then_fails_over_without_gaps_or_repeats() -> None:
    with feed_node([1, 2, 3]) as a, feed_node([1, 2, 3, 4, 5]) as b:
        cluster = Cluster({"A": a.addr, "B": b.addr})
        want = {"node": "A"}

        async def go() -> None:
            hub = EventHub(cluster, lambda current: want["node"], supervise_s=0.05)
            q = hub.subscribe()
            await hub.start()
            try:
                await until(lambda: hub.last_key == (3, 0))
                assert hub.current == "A"
                want["node"] = "B"                     # A "died": follow B from index 3 on
                await until(lambda: hub.last_key == (5, 0))
                assert hub.current == "B" and hub.switches == 1
                seen = []
                while not q.empty():
                    seen.append(q.get_nowait()["index"])
                assert seen == [1, 2, 3, 4, 5]
                assert [m["index"] for m in hub.since((3, 0))] == [4, 5]
                assert len(hub.since(None)) == 5
                assert hub.describe()["events_seen"] == 5
            finally:
                await hub.stop()

        asyncio.run(go())


def test_hub_waits_while_no_node_is_usable_and_ignores_garbage() -> None:
    cluster = Cluster({})

    async def go() -> None:
        hub = EventHub(cluster, lambda current: None, supervise_s=0.02)
        await hub.start()
        await asyncio.sleep(0.1)
        assert hub.current is None
        assert hub.publish({"index": "x"}) is False and hub.publish({}) is False
        assert hub.publish({"index": 1, "seq": 0, "event": {}}) is True
        assert hub.publish({"index": 1, "seq": 0, "event": {}}) is False
        await hub.stop()

    asyncio.run(go())


def test_a_full_subscriber_is_dropped_and_told_to_reconnect() -> None:
    async def go() -> None:
        hub = EventHub(Cluster({}), lambda c: None, queue_size=3)
        slow, fast = hub.subscribe(), hub.subscribe()
        for i in range(1, 6):
            hub.publish({"index": i, "seq": 0, "event": {}})
            while not fast.empty():
                fast.get_nowait()
        assert hub.subscribers == 1
        assert slow.get_nowait() is LAGGED

    asyncio.run(go())
