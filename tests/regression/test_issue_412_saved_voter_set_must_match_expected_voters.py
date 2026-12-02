"""ISSUE-412: a node restarted for a bigger cluster started from its old, smaller voter set.

Deploying 5 voters on the svm machines over data directories of an earlier 3 voter run, n1 and n2
came up before n4 and n5 had registered, gave up waiting after `bootstrap_wait_s` and started from
the saved 3-voter set, while n3, n4 and n5 had the 5-voter set: two different voter sets in one
cluster, which is unsafe and left n4 and n5 without a leader. The saved set (ISSUE-401) may only
replace the name server when it has the number of voters the configuration expects.
"""
from __future__ import annotations

import asyncio
import json
from pathlib import Path

import pytest

from bidraft.node import Node
from tests.regression.test_issue_401_restart_with_name_server_down import config

pytestmark = pytest.mark.regression


def test_saved_set_of_the_wrong_size_is_not_used(tmp_path: Path) -> None:
    cfg = config(tmp_path, bootstrap_wait_s=0.3, expected_voters=5)
    (tmp_path / "n1").mkdir()
    (tmp_path / "n1" / "bootstrap.json").write_text(json.dumps({
        "voters": ["n1", "n2", "n3"],
        "addrs": {"n2": ["127.0.0.1", 1], "n3": ["127.0.0.1", 2]},
        "roles": {"n1": "voter", "n2": "voter", "n3": "voter"}}), encoding="utf-8")

    async def go() -> None:
        node = Node(cfg)
        starter = asyncio.ensure_future(node.start())
        try:
            done, _ = await asyncio.wait({starter}, timeout=2.0)
            assert not done, "must wait for the name server instead of using a 3-voter set"
            assert node.raft is None
        finally:
            starter.cancel()
            await asyncio.gather(starter, return_exceptions=True)
            await node.stop()

    asyncio.run(go())
