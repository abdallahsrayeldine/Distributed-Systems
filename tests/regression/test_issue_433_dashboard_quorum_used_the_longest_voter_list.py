"""ISSUE-433: after a membership change the dashboard's quorum tile could show the old voter set.

Found while checking membership changes against the dashboard: `Backend._summarise` took the
longest `voters` list any node reported. After a voter is removed (3 -> 2), a node that has not
received the `CONFIG` entry yet still lists three, so the tile said "needs 2 of 3". The voter set
now comes from the ready leader, else from the node with the newest `config_index`.
"""
import pytest

from tests.unit.dashboard.fakecluster import FakeCluster
from tests.unit.dashboard.test_api import http, run

pytestmark = pytest.mark.regression


def test_the_quorum_follows_the_leader_after_a_voter_is_removed() -> None:
    with FakeCluster() as fake:
        for nid in ("n1", "n2"):
            fake.states[nid].voters = ["n1", "n2"]
            fake.states[nid].config_index = 7
        fake.states["n3"].role = "LEARNER"           # removed, still holding the old set

        async def body(dash) -> None:
            s = (await http(dash.port, "GET", "/api/state")).json()
            assert s["voters"] == ["n1", "n2"]
            assert s["quorum"] == {"voters": 2, "up": 2, "needed": 2}

        run(fake, body)


def test_without_a_leader_the_newest_config_wins() -> None:
    with FakeCluster() as fake:
        fake.states["n1"].role = "FOLLOWER"
        fake.states["n2"].voters = ["n1", "n2"]
        fake.states["n2"].config_index = 7

        async def body(dash) -> None:
            s = (await http(dash.port, "GET", "/api/state")).json()
            assert s["leader"] is None and s["voters"] == ["n1", "n2"]

        run(fake, body)
