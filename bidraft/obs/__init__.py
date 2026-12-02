"""Observability package: per-node structured JSON-lines log (plan Section 5.5).

Role: every node writes one JSON object per line (`ts, node, term, role, event, ...`) so that
failures, elections and injected faults can be reconstructed and checked afterwards.
"""
from bidraft.obs.nodelog import NodeLog, read_events

__all__ = ["NodeLog", "read_events"]
