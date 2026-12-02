"""Exact summary statistics for a list of latency samples (nearest-rank percentiles, ISSUE-308)."""
from __future__ import annotations

from typing import Any

from bidraft.metrics.recorders import LatencyRecorder


def summarize(samples_ms: list[float]) -> dict[str, Any]:
    """`{count, p50, p95, max, mean}` in milliseconds (None values when there are no samples)."""
    if not samples_ms:
        return {"count": 0, "p50": None, "p95": None, "max": None, "mean": None}
    rec = LatencyRecorder(window=len(samples_ms))
    for s in samples_ms:
        rec.record(s)
    snap = rec.snapshot()
    snap["mean"] = sum(samples_ms) / len(samples_ms)
    return snap
