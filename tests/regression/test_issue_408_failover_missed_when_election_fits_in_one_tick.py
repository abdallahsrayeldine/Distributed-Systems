"""ISSUE-408: the failover metric stayed empty when an election finished within one tick.

The node started its failover stopwatch only after a tick that saw "no leader". On a fast
machine (the CI runner) the new leader is elected between two ticks, so no tick ever saw the gap
and `METRICS.failover_ms` stayed None: `test_failover_measurement_sees_an_outage_and_a_new_leader`
failed on Python 3.10 in two CI runs and never on the laptop.
"""
from __future__ import annotations

import pytest

from bidraft.metrics import FailoverWatch

pytestmark = pytest.mark.regression


class Clock:
    def __init__(self) -> None:
        self.t = 0

    def __call__(self) -> int:
        return self.t


def test_gap_seen_by_a_tick_is_measured_from_the_first_tick_without_leader() -> None:
    clock = Clock()
    w = FailoverWatch(clock)
    assert w.observe("n1") is None
    clock.t = 100
    assert w.observe(None) is None
    clock.t = 130
    assert w.observe(None) is None
    clock.t = 150
    assert w.observe("n2") == 50 and w.last_ms == 50


def test_leader_change_inside_one_tick_is_still_a_failover() -> None:
    clock = Clock()
    w = FailoverWatch(clock)
    clock.t = 10
    assert w.observe("n1") is None
    clock.t = 20                          # next tick already shows the new leader
    assert w.observe("n2") == 10 and w.last_ms == 10


def test_same_leader_and_first_leader_are_not_failovers() -> None:
    clock = Clock()
    w = FailoverWatch(clock)
    assert w.observe("n1") is None and w.last_ms is None
    clock.t = 5
    assert w.observe("n1") is None and w.last_ms is None
    assert w.observe(None) is None       # a leader lost: running, not finished
    assert w.last_ms is None and w.elapsed() == 0     # running, nothing finished yet
