"""Randomised fault fuzz: loss, duplication, reordering, crashes and partitions over many seeds.

Every seed builds a cluster on the simulator, then for several virtual seconds injects random
faults while clients keep proposing. The simulator checks the safety invariants continuously
(one leader per term, log matching, committed entries never lost or changed, state-machine
safety); at the end the network is healed, everything is restarted and the cluster must converge
to identical state (liveness). A failing seed replays exactly: ``SimCluster(n, seed=<seed>)``.
"""
import random

import pytest

from bidraft.simulation import SimCluster

pytestmark = pytest.mark.scenario

SEEDS = list(range(60))


def fuzz_once(seed: int, n: int, learners: int = 0, duration_ms: int = 25_000) -> SimCluster:
    """Run one randomised schedule and return the cluster after it has converged."""
    chaos = random.Random(seed * 7919 + 13)
    c = SimCluster(n, seed=seed, learners=learners, latency=(1, 40),
                   drop=chaos.choice([0.0, 0.05, 0.15]), duplicate=chaos.choice([0.0, 0.1, 0.2]))
    ids = c.voter_ids + c.learner_ids
    end = c.now + duration_ms
    while c.now < end:
        action = chaos.random()
        if action < 0.45:
            for _ in range(chaos.randint(1, 3)):
                c.propose_via_leader()
        elif action < 0.57:
            victim = chaos.choice(ids)
            if c.nodes[victim].alive:
                c.crash(victim)
        elif action < 0.72:
            down = [i for i in ids if not c.nodes[i].alive]
            if down:
                c.restart(chaos.choice(down))
        elif action < 0.82:
            members = c.voter_ids[:]
            chaos.shuffle(members)
            cut = chaos.randint(1, max(1, len(members) // 2))
            c.partition(members[:cut], members[cut:])
        elif action < 0.90:
            c.heal()
        elif action < 0.94:
            c.isolate(chaos.choice(c.voter_ids))
        else:
            c.propose(chaos.choice(c.voter_ids))  # often rejected: not a leader
        c.run_for(chaos.randint(10, 450))
    # Recovery: heal everything, restart everyone, stop dropping, wait for convergence.
    c.heal()
    c.drop = 0.0
    c.duplicate = 0.0
    for nid in ids:
        if not c.nodes[nid].alive:
            c.restart(nid)
    c.wait_for_leader(20_000)
    c.propose_via_leader()
    c.wait_converged(30_000)
    return c


@pytest.mark.parametrize("seed", SEEDS)
def test_three_voters_survive_random_faults(seed: int):
    c = fuzz_once(seed, 3)
    digests = {c.state(nid).digest() for nid in c.live()}
    assert len(digests) == 1


@pytest.mark.parametrize("seed", range(100, 112))
def test_five_voters_and_two_learners_survive_random_faults(seed: int):
    c = fuzz_once(seed, 5, learners=2)
    assert len({c.state(nid).digest() for nid in c.live()}) == 1
    assert c.committed_index() == c.node(c.leader()).commit_index  # type: ignore[arg-type]


@pytest.mark.parametrize("seed", range(200, 208))
def test_four_voters_survive_random_faults(seed: int):
    c = fuzz_once(seed, 4)
    assert len({c.state(nid).digest() for nid in c.live()}) == 1
