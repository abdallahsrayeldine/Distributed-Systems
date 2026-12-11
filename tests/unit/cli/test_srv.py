"""Client-side load balancing (D35, S25): RFC 2782 order over the name server's records, and a
name server that is optional for users (fallback to `cluster.json` order, tunnel addresses kept).
"""
from __future__ import annotations

import asyncio
import random
import time
from collections import Counter

import pytest

from bidraft.cli.cluster import Cluster
from bidraft.cli.srv import discover, learn, srv_order
from bidraft.naming import NameClient, NameServer

pytestmark = pytest.mark.unit


def rec(node_id: str, priority: int = 0, weight: int = 100) -> dict:
    return {"node_id": node_id, "host": "10.0.0.1", "port": 1, "priority": priority,
            "weight": weight, "zone": ""}


def test_lower_priority_always_comes_first():
    rng = random.Random(1)
    records = [rec("far1", 1), rec("near1", 0), rec("far2", 1, 1000), rec("near2", 0, 1)]
    for _ in range(200):
        order = [r["node_id"] for r in srv_order(records, rng)]
        assert set(order[:2]) == {"near1", "near2"} and set(order[2:]) == {"far1", "far2"}


def test_weighted_choice_follows_the_weights():
    rng = random.Random(7)
    records = [rec("a", weight=100), rec("b", weight=50), rec("c", weight=10)]
    first = Counter(srv_order(records, rng)[0]["node_id"] for _ in range(16000))
    for node, w in (("a", 100), ("b", 50), ("c", 10)):
        assert abs(first[node] / 16000 - w / 160) < 0.02, first


def test_zero_weights_and_empty_input():
    rng = random.Random(3)
    assert srv_order([], rng) == []
    order = srv_order([rec("a", weight=0), rec("b", weight=0)], rng)
    assert sorted(r["node_id"] for r in order) == ["a", "b"]


def test_learn_adds_unknown_nodes_and_never_replaces_a_tunnel_address():
    c = Cluster({"n1": {"host": "128.214.11.91", "port": 47001, "local": "127.0.0.1:47101"}})
    learn(c, [{"node_id": "n1", "host": "128.214.11.91", "port": 47001},
              {"node_id": "e1", "host": "128.214.11.91", "port": 47011, "zone": "svm-11"}])
    assert c.resolve("n1") == ("127.0.0.1", 47101)
    assert c.resolve("e1") == ("128.214.11.91", 47011)


def test_discover_without_a_name_server_uses_the_file_order():
    c = Cluster({"n2": {"host": "h", "port": 1}, "n1": {"host": "h", "port": 2}})
    assert asyncio.run(discover(c, "za")) == ["n2", "n1"]


def test_discover_with_a_stopped_name_server_falls_back_quickly():
    async def scenario() -> tuple[list[str], float]:
        server = NameServer("127.0.0.1", 0)
        await server.start()
        port = server.bound_port
        await server.stop()
        c = Cluster({"n1": {"host": "h", "port": 1}, "n2": {"host": "h", "port": 2}},
                    {"host": "127.0.0.1", "port": port})
        t0 = time.monotonic()
        order = await discover(c, "za")
        return order, time.monotonic() - t0

    order, took = asyncio.run(scenario())
    assert order == ["n1", "n2"] and took < 2.0


def test_discover_puts_the_clients_zone_first():
    async def scenario() -> list[list[str]]:
        server = NameServer("127.0.0.1", 0)
        await server.start()
        ns = NameClient("op", "127.0.0.1", server.bound_port)
        try:
            for i, zone in enumerate(("za", "zb", "zc"), start=1):
                assert await ns.register("n%d" % i, "voter", "127.0.0.1", 47000 + i, zone=zone)
            c = Cluster({}, {"host": "127.0.0.1", "port": server.bound_port})
            orders = [await discover(c, "zb", rng=random.Random(s)) for s in range(5)]
            assert c.resolve("n3") == ("127.0.0.1", 47003)     # learned from the records
            return orders
        finally:
            await ns.close()
            await server.stop()

    for order in asyncio.run(scenario()):
        assert order[0] == "n2" and sorted(order) == ["n1", "n2", "n3"]
