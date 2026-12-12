"""ISSUE-435: a vote request delayed in a queue looked like a candidate with a slow clock.

Found by the throughput sweep on svm (64 workers): the leader stepped down under overload, and the
next elections failed for about 7 s; 18 votes and pre-votes were refused as "clock skew" although
all three machines are NTP-synchronised. A voter compared `|candidate clock - own clock|` with the
1000 ms bound, and a request that waited over a second in a queue carried an old reading. Delay can
only make a clock look slow, and the bound exists against fast clocks (a fast leader drags log time
ahead and closes auctions early): voters now refuse only a candidate that is ahead. A slow leader is
still caught by the leader-side check, which now allows for its own error (half the round trip).
"""
from __future__ import annotations

import pytest

from bidraft.raft import rpc
from bidraft.raft.node import Role
from tests.unit.raft.harness import Rig

pytestmark = pytest.mark.regression

NOW = 100_000


def _vote(rig: Rig, clock_ms: int, prevote: bool) -> bool:
    term = rig.node.term + 1
    rig.node.receive("n2", rpc.request_vote("n2", "rv", term, 0, 0, prevote, clock_ms), NOW)
    [(_, reply)] = rig.take(rpc.VOTE)
    return bool(reply["granted"])


@pytest.mark.parametrize("prevote", [True, False])
def test_a_reading_that_looks_behind_is_not_refused(prevote: bool) -> None:
    assert _vote(Rig(now=NOW), NOW - 1500, prevote) is True     # delayed in a queue


@pytest.mark.parametrize("prevote", [True, False])
def test_a_reading_ahead_by_more_than_the_bound_is_still_refused(prevote: bool) -> None:
    rig = Rig(now=NOW)
    assert _vote(rig, NOW + 1500, prevote) is False
    assert rig.node.stats["clock_denials"] == 1


def _leader_hears(offset_ms: int, rtt_ms: int) -> Rig:
    """An elected leader gets APPEND_REPLYs from both followers whose Cristian estimate is
    `offset_ms`, measured over a round trip of `rtt_ms`, then runs check-quorum."""
    rig = Rig(now=NOW)
    rig.elect(NOW)
    rig.take()
    t = NOW + rtt_ms
    for peer in ("n2", "n3"):
        clock = (NOW + t) // 2 + offset_ms
        rig.node.receive(peer, rpc.append_reply(peer, "ar", None, rig.node.term, True, 0, 0,
                                                0.0, NOW, clock), t)
    rig.node.tick(t)
    return rig


def test_the_leader_allows_for_the_error_of_its_estimate() -> None:
    rig = _leader_hears(-1100, 2400)       # outside 1000 ms, but the error is up to 1200 ms
    assert rig.node.role is Role.LEADER and rig.node.stats["clock_step_downs"] == 0


def test_a_leader_whose_clock_really_differs_still_steps_down() -> None:
    for offset in (-5000, 5000):           # the followers are 5 s ahead of / behind the leader
        rig = _leader_hears(offset, 100)
        assert rig.node.role is Role.FOLLOWER and rig.node.stats["clock_step_downs"] == 1
