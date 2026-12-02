"""ISSUE-414: a stopped or crashed edge node stayed a learner (and an autoscaler "edge") forever.

Found by the independent review. `Node._learn` only added or updated entries, so an edge that
disappeared from the name server kept its role in the address book: the leader went on sending to
it, its last reported load stayed in `peer_load`, and the autoscaler counted it towards
`max_edges` and towards the "all edges idle" test, so it could neither start another edge nor
stop an idle one.
"""
from __future__ import annotations

from pathlib import Path

import pytest

from bidraft.node import Node, NodeConfig
from tests.unit.raft.harness import Rig

pytestmark = pytest.mark.regression


def record(node_id: str, role: str) -> dict[str, object]:
    return {"node_id": node_id, "role": role, "host": "127.0.0.1", "port": 1}


def test_an_edge_missing_from_the_name_server_is_forgotten_but_voters_are_kept(
        tmp_path: Path) -> None:
    node = Node(NodeConfig(id="n1", host="127.0.0.1", port=1, data_dir=str(tmp_path),
                           name_server={"host": "127.0.0.1", "port": 2}))
    node.learn_lookup([record("n1", "voter"), record("n2", "voter"), record("e1", "edge"),
                       record("e2", "edge")])
    assert node._edge_ids() == ["e1", "e2"]
    node.learn_lookup([record("n1", "voter"), record("e2", "edge")])   # n2 and e1 not listed
    assert node._edge_ids() == ["e2"]
    assert "e1" not in node.addrs and node.roles["n2"] == "voter" and "n2" in node.addrs


def test_removing_a_learner_forgets_its_reported_load() -> None:
    rig = Rig("n1", learners=("e1",))
    rig.elect()
    rig.node.peer_load["e1"] = 99.0
    rig.node.remove_learner("e1")
    assert "e1" not in rig.node.peer_load
