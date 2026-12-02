"""Deterministic simulation of Raft clusters for tests (docs/CONTRACTS.md section 4.1).

Flow: tests (and later the gateway/feed/checker tests) build a ``SimCluster``, inject faults and
drive virtual time with ``run_for`` / ``run_until``; invariant checkers run continuously.
"""
from bidraft.simulation.cluster import SimCluster, SimNode
from bidraft.simulation.invariants import InvariantChecker, InvariantViolation
from bidraft.simulation.kv import KVState

__all__ = ["InvariantChecker", "InvariantViolation", "KVState", "SimCluster", "SimNode"]
