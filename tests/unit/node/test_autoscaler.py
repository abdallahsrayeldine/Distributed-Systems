"""Autoscaler policy: sustained load starts an edge node, sustained quiet stops one."""
from __future__ import annotations

import pytest

from bidraft.node.autoscaler import AutoscaleConfig, Autoscaler, edge_number

pytestmark = pytest.mark.unit

CFG = AutoscaleConfig(enabled=True, high=10, low=2, sustain_s=20, cooldown_s=30, max_edges=2,
                      launchers=[{"host": "h", "port": 1}])
S = 1000   # ms per second


def drive(scaler: Autoscaler, seconds: range, voters: dict[str, float],
          edges: dict[str, float]) -> list[tuple[int, tuple[str, str | None]]]:
    """Feed the same loads once per second; return the actions with their second."""
    out = []
    for t in seconds:
        action = scaler.decide(voters, edges, t * S)
        if action:
            out.append((t, action))
    return out


def test_sustained_high_load_starts_one_edge_after_the_sustain_time() -> None:
    a = Autoscaler(CFG)
    acts = drive(a, range(0, 25), {"n1": 12, "n2": 1, "n3": 1}, {})
    assert acts == [(20, ("start", None))]


def test_a_short_spike_does_nothing() -> None:
    a = Autoscaler(CFG)
    assert drive(a, range(0, 15), {"n1": 50}, {}) == []
    assert drive(a, range(15, 60), {"n1": 1}, {}) == []        # spike over: timer restarted
    assert drive(a, range(60, 75), {"n1": 50}, {}) == []       # a new spike starts from zero


def test_cooldown_and_max_edges() -> None:
    a = Autoscaler(CFG)
    acts = drive(a, range(0, 100), {"n1": 50}, {"e1": 9})
    assert [t for t, _ in acts] == [20, 50, 80]                # never closer than the 30 s cooldown
    acts2 = drive(a, range(100, 140), {"n1": 50}, {"e1": 9, "e2": 9})
    assert acts2 == []                                         # at max_edges: never more


def test_quiet_edges_are_stopped_newest_first() -> None:
    a = Autoscaler(CFG)
    acts = drive(a, range(0, 25), {"n1": 1}, {"e1": 0, "e2": 1})
    assert acts == [(20, ("stop", "e2"))]


def test_busy_edge_or_busy_voter_blocks_the_stop() -> None:
    a = Autoscaler(CFG)
    assert drive(a, range(0, 40), {"n1": 1}, {"e1": 0, "e2": 5}) == []
    c = Autoscaler(AutoscaleConfig(enabled=True, high=10, low=2, sustain_s=20, max_edges=1,
                                   launchers=[{"host": "h", "port": 1}]))
    assert drive(c, range(0, 40), {"n1": 11}, {"e1": 0}) == []   # voter busy, at max: no stop


def test_reset_forgets_the_pending_condition() -> None:
    a = Autoscaler(CFG)
    drive(a, range(0, 15), {"n1": 50}, {})
    a.reset()
    assert drive(a, range(15, 30), {"n1": 50}, {}) == []


def test_next_edge_id_and_numbering() -> None:
    a = Autoscaler(CFG)
    assert a.next_edge_id([]) == "e1" and a.next_edge_id(["e1", "e3"]) == "e2"
    assert edge_number("e12") == 12 and edge_number("edge") == 0


def test_config_validation() -> None:
    with pytest.raises(ValueError, match="launcher"):
        AutoscaleConfig.from_dict({"enabled": True})
    with pytest.raises(ValueError, match="below"):
        AutoscaleConfig.from_dict({"enabled": True, "high": 1, "low": 5,
                                   "launchers": [{"host": "h", "port": 1}]})
    with pytest.raises(ValueError, match="unknown"):
        AutoscaleConfig.from_dict({"hgih": 3})
    assert not AutoscaleConfig.from_dict({}).enabled
