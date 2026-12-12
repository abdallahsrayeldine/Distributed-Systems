"""Fault-injection package.

Role: lets tests, the CLI and the dashboard make one node lose or delay traffic to and from
chosen peers, to demonstrate partitions and slow links without touching the network stack.
"""
from bidraft.faults.layer import FaultLayer

__all__ = ["FaultLayer"]
