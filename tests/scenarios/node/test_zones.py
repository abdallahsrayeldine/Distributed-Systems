"""A real node registers its zone with the name server and reports its load in heartbeats, so
the SRV records clients see carry the zone priority and a load-based weight (D35, S25)."""
from __future__ import annotations

import asyncio
from pathlib import Path

import pytest

from bidraft.naming import NameClient, NameServer
from bidraft.node import Node, NodeConfig
from tests.scenarios.node.harness import free_ports

pytestmark = pytest.mark.scenario


def test_node_zone_and_load_reach_the_srv_records(tmp_path: Path) -> None:
    async def go() -> None:
        server = NameServer("127.0.0.1", 0, heartbeat_interval_s=0.1)
        await server.start()
        [port] = free_ports(1)
        cfg = NodeConfig(id="n1", host="127.0.0.1", bind_host="127.0.0.1", port=port,
                         data_dir=str(tmp_path / "n1"), expected_voters=1, heartbeat_s=0.05,
                         name_server={"host": "127.0.0.1", "port": server.bound_port},
                         zone="svm-11-2")
        node = Node(cfg)
        ns = NameClient("op", "127.0.0.1", server.bound_port)
        try:
            await asyncio.wait_for(node.start(), 10)
            [rec] = await ns.lookup("voter", zone="svm-11-2")
            assert rec["zone"] == "svm-11-2" and rec["priority"] == 0
            assert node.gateway is not None
            node.gateway.inflight_count = 30     # load = watchers + writes in flight
            await asyncio.sleep(0.3)             # a few heartbeats
            [rec] = await ns.lookup("voter", zone="svm-11")
            assert rec["priority"] == 1 and rec["weight"] == 25
        finally:
            await ns.close()
            await node.stop()
            await server.stop()

    asyncio.run(asyncio.wait_for(go(), 30))
