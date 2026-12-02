"""Metrics package: pure latency, rate and stopwatch helpers (plan Section 5.5, STATUS/METRICS).

Role: small recorders that the node and the load generator feed and that STATUS/METRICS
snapshot. No I/O and no hidden clock: time is passed in, so tests are deterministic.
"""
from bidraft.metrics.recorders import (
    FailoverWatch,
    LatencyRecorder,
    RateCounter,
    Stopwatch,
    monotonic_ms,
)

__all__ = ["FailoverWatch", "LatencyRecorder", "RateCounter", "Stopwatch", "monotonic_ms"]
