"""Watcher placement (D35, S25): round robin, or the client-side SRV load balancer, where the
client's zone comes first and a busier node (higher reported load) gets fewer watchers."""
from __future__ import annotations

import asyncio
from collections import Counter

import pytest

from bidraft.cli.cluster import Cluster
from bidraft.loadgen.watch import place_watchers
from bidraft.naming import NameClient, NameServer

pytestmark = pytest.mark.unit


def test_round_robin_by_default_and_nodes_are_required():
    c = Cluster({"n1": {"host": "h", "port": 1}})
    assert asyncio.run(place_watchers(c, 5, ["n1", "e1"])) == ["n1", "e1", "n1", "e1", "n1"]
    with pytest.raises(ValueError):
        asyncio.run(place_watchers(c, 3, []))


def test_srv_placement_prefers_the_zone_and_the_less_loaded_node():
    async def scenario() -> tuple[Counter[str], Counter[str], list[str]]:
        server = NameServer("127.0.0.1", 0)
        await server.start()
        ns = NameClient("op", "127.0.0.1", server.bound_port)
        try:
            for node, zone, load in (("n1", "za", 0), ("e1", "za", 90), ("n2", "zb", 0)):
                assert await ns.register(node, "voter", "127.0.0.1", 47001, zone=zone)
                assert await ns.heartbeat(node, load=load)
            c = Cluster({}, {"host": "127.0.0.1", "port": server.bound_port})
            in_za = Counter(await place_watchers(c, 1100, [], srv=True, zone="za", seed=1))
            no_zone = Counter(await place_watchers(c, 1000, [], srv=True, seed=2))
            only = await place_watchers(c, 20, ["n2"], srv=True, zone="za", seed=3)
            return in_za, no_zone, only
        finally:
            await ns.close()
            await server.stop()

    in_za, no_zone, only = asyncio.run(scenario())
    assert set(in_za) <= {"n1", "e1"}                      # zone za first: n2 is never first
    assert 0.85 < in_za["n1"] / 1100 < 0.96                # weights 100 : 10
    assert no_zone["n2"] > 300 and no_zone["n1"] > 300 and no_zone["e1"] < 120
    assert only == ["n2"] * 20                             # restricted to the listed nodes


def test_srv_without_a_name_server_falls_back_to_round_robin():
    c = Cluster({"n1": {"host": "h", "port": 1}})
    assert asyncio.run(place_watchers(c, 2, ["n1", "n2"], srv=True)) == ["n1", "n2"]
