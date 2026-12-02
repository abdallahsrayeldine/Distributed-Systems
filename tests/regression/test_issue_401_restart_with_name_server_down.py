"""Regression for ISSUE-401: a node restarted while the name server is down must still start.

Found by the multiprocess test: after the name server was killed (demo step "name server
stopped") and the leader was killed and restarted, the restarted node waited for the name server
for ever, because start-up always needed the voter list from it. Flow: `Node.start` ->
`_bootstrap`. A node that has already joined once keeps the voter set and addresses in
`<data_dir>/bootstrap.json` and uses them when the name server does not answer within
`bootstrap_wait_s`; a node that never joined still waits (it has no way to know its peers).
"""
from __future__ import annotations

import asyncio
import json
from pathlib import Path

import pytest

from bidraft.node import Node, NodeConfig
from tests.scenarios.node.harness import free_ports

pytestmark = pytest.mark.regression


def config(tmp_path: Path, **extra: object) -> NodeConfig:
    ns_port, port = free_ports(2)       # nothing listens on ns_port: the name server is down
    return NodeConfig(id="n1", host="127.0.0.1", bind_host="127.0.0.1", port=port,
                      data_dir=str(tmp_path / "n1"),
                      name_server={"host": "127.0.0.1", "port": ns_port},
                      raft={"heartbeat_ms": 50, "election_timeout_min_ms": 200,
                            "election_timeout_max_ms": 400}, **extra)  # type: ignore[arg-type]


def test_known_node_starts_from_its_saved_voter_set(tmp_path: Path) -> None:
    cfg = config(tmp_path, bootstrap_wait_s=0.5)
    (tmp_path / "n1").mkdir()
    (tmp_path / "n1" / "bootstrap.json").write_text(json.dumps({
        "voters": ["n1", "n2", "n3"],
        "addrs": {"n2": ["127.0.0.1", 1], "n3": ["127.0.0.1", 2]},
        "roles": {"n1": "voter", "n2": "voter", "n3": "voter"}}), encoding="utf-8")

    async def go() -> None:
        node = Node(cfg)
        try:
            await asyncio.wait_for(node.start(), 10)
            assert node.raft is not None and node.raft.voters == ["n1", "n2", "n3"]
            assert node.ns_state == "down"
        finally:
            await node.stop()

    asyncio.run(go())


def test_new_node_without_saved_state_keeps_waiting(tmp_path: Path) -> None:
    cfg = config(tmp_path, bootstrap_wait_s=0.2)

    async def go() -> None:
        node = Node(cfg)
        starter = asyncio.ensure_future(node.start())
        try:
            done, _ = await asyncio.wait({starter}, timeout=1.5)
            assert not done          # no cache and no name server: it cannot know its peers
        finally:
            starter.cancel()
            await asyncio.gather(starter, return_exceptions=True)
            await node.stop()

    asyncio.run(go())
