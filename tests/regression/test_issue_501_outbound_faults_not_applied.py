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
            await c.wait_leader()
            reply = await c.client("ops").read("FAULT", node="n1", action="drop_to",
                                               targets=["n2"])
            assert reply["ok"] and reply["state"]["drop_to"] == ["n2"]
            n1 = c.nodes["n1"]
            # n1 keeps sending heartbeats or replies to n2, so the rule must drop some of them
            await c.wait_for(lambda: n1.client is not None
                             and n1.client.stats["dropped_fault"] > 0, 5,
                             "n1 to drop a message addressed to n2")
            assert n1.client is not None and n1.client._faults is n1.faults
        finally:
            await c.stop()

    asyncio.run(asyncio.wait_for(scenario(), 40))
