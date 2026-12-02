"""ISSUE-409: a scenario test assumed the leader found a moment earlier is still the leader.

`test_follower_redirects_and_leader_hint_is_followed` compared the node that answered with the
leader seen before the write. On a loaded CI runner a re-election can happen in between, and the
test failed once (`'n1' == 'n3'`) although the system behaved correctly. The deterministic form
of that race is below: the leader seen first is stopped before the write, and the client, which
enters at a follower, must still get its write through the new leader.
"""
from __future__ import annotations

import asyncio
from pathlib import Path

import pytest

from tests.scenarios.node.harness import LocalCluster

pytestmark = pytest.mark.regression


def test_write_through_a_follower_succeeds_after_leadership_moved(tmp_path: Path) -> None:
    async def scenario() -> None:
        c = LocalCluster(tmp_path)
        await c.start()
        try:
            old = await c.wait_leader()
            follower = next(i for i in c.voter_ids if i != old.cfg.id)
            client = c.client("alice", entry=[follower])
            await c.stop_node(old.cfg.id)
            r = await client.write("DEPOSIT", user="alice", amount=5)
            assert r["ok"]
            new = await c.wait_leader()
            assert new.cfg.id != old.cfg.id
            assert client.last_node in c.voter_ids and client.last_node != old.cfg.id
        finally:
            await c.stop()

    asyncio.run(asyncio.wait_for(scenario(), 60))
