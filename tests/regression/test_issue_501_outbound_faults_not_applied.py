"""ISSUE-501: a FAULT rule installed over the wire never affected the node's outgoing traffic.

`Node.start` built the `PeerClient` with the fault layer created in `__init__` and then replaced
`self.faults` with a second layer for the server and STATUS. FAULT messages changed the second
layer only, so `drop_to`, `delay_to` and the outbound half of `partition` did nothing to Raft
traffic while STATUS happily reported the rule (the dashboard buttons looked like they worked).
"""
from __future__ import annotations

import asyncio
from pathlib import Path

import pytest

from tests.scenarios.node.harness import LocalCluster

pytestmark = pytest.mark.scenario


def test_drop_to_rule_set_over_the_wire_drops_outgoing_messages(tmp_path: Path) -> None:
    async def scenario() -> None:
        c = LocalCluster(tmp_path)
        await c.start()
        try:
            leader = await c.wait_leader()
            # a follower always answers the leader, so a drop rule towards the leader must bite
            victim = next(n for n in c.voter_ids if n != leader.cfg.id)
            reply = await c.client("ops").read("FAULT", node=victim, action="drop_to",
                                               targets=[leader.cfg.id])
            assert reply["ok"] and reply["state"]["drop_to"] == [leader.cfg.id]
            node = c.nodes[victim]
            await c.wait_for(lambda: node.client is not None
                             and node.client.stats["dropped_fault"] > 0, 5,
                             "the follower to drop a message addressed to the leader")
            assert node.client is not None and node.client._faults is node.faults
        finally:
            await c.stop()

    asyncio.run(asyncio.wait_for(scenario(), 40))
