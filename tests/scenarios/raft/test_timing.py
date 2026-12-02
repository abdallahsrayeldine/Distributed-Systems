"""Scenarios: configured election-timeout range and heartbeat interval are honoured.

An observer on the simulated network records every message with its send time; the assertions
allow one tick of slack because timers are only evaluated when ``tick`` runs.
"""
import pytest

from bidraft.raft.node import RaftConfig
from bidraft.simulation import SimCluster

pytestmark = pytest.mark.scenario

CONFIGS = [
    RaftConfig(),
    RaftConfig(heartbeat_ms=50, election_timeout_min_ms=300, election_timeout_max_ms=400),
    RaftConfig(heartbeat_ms=200, election_timeout_min_ms=1500, election_timeout_max_ms=2500),
]


def record(c: SimCluster) -> list[tuple[int, str, str, dict]]:
    """Attach an observer that appends (time, src, dst, msg) for every sent message."""
    sent: list[tuple[int, str, str, dict]] = []
    c.on_send.append(lambda t, s, d, m: sent.append((t, s, d, dict(m))))
    return sent


@pytest.mark.parametrize("cfg", CONFIGS)
@pytest.mark.parametrize("seed", range(5))
def test_first_election_starts_within_the_configured_timeout_range(cfg: RaftConfig, seed: int):
    c = SimCluster(3, seed=seed, config=cfg, autostart=False)
    sent = record(c)
    c.start()
    c.wait_for_leader(10_000)
    first = min(t for t, _, _, m in sent if m["type"] == "REQUEST_VOTE")
    assert cfg.election_timeout_min_ms <= first <= cfg.election_timeout_max_ms + c.tick_ms


@pytest.mark.parametrize("cfg", CONFIGS)
def test_idle_leader_heartbeats_every_heartbeat_interval(cfg: RaftConfig):
    c = SimCluster(3, seed=1, config=cfg)
    leader = c.wait_for_leader()
    c.wait_converged()
    sent = record(c)
    c.run_for(cfg.heartbeat_ms * 30)
    for peer in c.voter_ids:
        if peer == leader:
            continue
        times = [t for t, s, d, m in sent
                 if s == leader and d == peer and m["type"] == "APPEND_ENTRIES"]
        gaps = [b - a for a, b in zip(times, times[1:], strict=False)]
        assert len(times) >= 25
        assert min(gaps) >= cfg.heartbeat_ms
        assert max(gaps) <= cfg.heartbeat_ms + c.tick_ms
        assert all(not m["entries"] for t, s, d, m in sent if d == peer and s == leader
                   and m["type"] == "APPEND_ENTRIES")


@pytest.mark.parametrize("cfg", CONFIGS)
@pytest.mark.parametrize("seed", range(4))
def test_follower_waits_min_to_max_after_last_heartbeat_before_campaigning(
        cfg: RaftConfig, seed: int):
    c = SimCluster(3, seed=seed, config=cfg, latency=(5, 5))
    leader = c.wait_for_leader()
    c.wait_converged()
    sent = record(c)
    # when each follower last accepted a heartbeat (the instant its election timer was reset)
    last_heard = {n: c.node(n)._last_leader_contact for n in c.voter_ids if n != leader}
    c.crash(leader)
    c.run_for(cfg.election_timeout_max_ms * 3)
    probes = [(t, s) for t, s, _, m in sent if m["type"] == "REQUEST_VOTE"]
    assert probes
    first_time, node = probes[0]
    heard = last_heard[node]
    assert heard is not None
    elapsed = first_time - heard
    assert cfg.election_timeout_min_ms <= elapsed <= cfg.election_timeout_max_ms + c.tick_ms
