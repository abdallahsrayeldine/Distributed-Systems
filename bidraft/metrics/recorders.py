"""Latency percentiles, event rates and a stopwatch (contract section 6).

Role: the numbers shown by the dashboard and reported by the load generator (p50/p95 bid
latency, bids per second, failover time).

Where it sits in the flow: the gateway calls `LatencyRecorder.record` when a bid is
answered, the node calls `RateCounter.mark` per committed entry, and the failover timer
(`Stopwatch`) starts when a leader is lost and stops when a new one is elected. `snapshot()`
methods return JSON-ready dicts for the STATUS/METRICS messages.

Everything is pure: time comes from an injected `now_ms` callable (integer milliseconds,
like every timestamp in the system, contract section "Conventions").
"""
from __future__ import annotations

import math
import time
from collections import deque
from collections.abc import Callable
from fractions import Fraction
from typing import Any

NowMs = Callable[[], int]


def monotonic_ms() -> int:
    """Default clock: monotonic milliseconds (immune to wall-clock jumps)."""
    return int(time.monotonic() * 1000)


class LatencyRecorder:
    """Sliding window of the most recent latency samples with p50/p95/max.

    Percentiles use the nearest-rank method: p is the smallest sample such that at least
    p percent of the window is <= it. It always returns a real observation (no
    interpolation), which keeps results exactly checkable in tests. Empty window -> None.
    """

    def __init__(self, window: int = 1000) -> None:
        """Keep at most `window` samples (the oldest are forgotten first)."""
        if window < 1:
            raise ValueError("window must be >= 1")
        self._samples: deque[float] = deque(maxlen=window)
        self.total_recorded = 0  # lifetime count, not limited by the window

    def record(self, value_ms: float) -> None:
        """Add one latency sample in milliseconds."""
        self._samples.append(float(value_ms))
        self.total_recorded += 1

    @property
    def count(self) -> int:
        """Number of samples currently in the window."""
        return len(self._samples)

    def percentile(self, p: float) -> float | None:
        """Nearest-rank percentile `p` (0 < p <= 100) of the window; None when empty."""
        if not 0 < p <= 100:
            raise ValueError("p must be in (0, 100]")
        if not self._samples:
            return None
        ordered = sorted(self._samples)
        # Exact rational arithmetic: ceil(p / 100.0 * n) in floats lands one rank too high when
        # the product is just above an integer (p=7, n=100 gave 8). str(p) keeps 99.9 as 99.9.
        rank = max(1, math.ceil(Fraction(str(p)) / 100 * len(ordered)))
        return ordered[rank - 1]

    @property
    def p50(self) -> float | None:
        """Median of the window."""
        return self.percentile(50)

    @property
    def p95(self) -> float | None:
        """95th percentile of the window."""
        return self.percentile(95)

    @property
    def max(self) -> float | None:
        """Largest sample in the window; None when empty."""
        return max(self._samples) if self._samples else None

    def reset(self) -> None:
        """Forget all samples (the lifetime counter is kept)."""
        self._samples.clear()

    def snapshot(self) -> dict[str, Any]:
        """JSON-ready summary: count, p50, p95, max (None values when empty)."""
        return {"count": self.count, "p50": self.p50, "p95": self.p95, "max": self.max}


class RateCounter:
    """Events per second over a sliding time window.

    Counts the events with timestamp in the half-open interval (now - window, now]: an
    event exactly `window_ms` old has just fallen out. The rate is the count divided by the
    full window length, so it under-reports during the first window after start-up (an
    honest "so far" figure, never an inflated one).
    """

    def __init__(self, window_ms: int = 5000, now_ms: NowMs = monotonic_ms) -> None:
        """Create a counter; `now_ms` is the injected clock (integer milliseconds)."""
        if window_ms < 1:
            raise ValueError("window_ms must be >= 1")
        self.window_ms = window_ms
        self._now = now_ms
        self._events: deque[tuple[int, int]] = deque()  # (timestamp_ms, count)
        self._in_window = 0
        self.total = 0  # lifetime count

    def mark(self, n: int = 1, now_ms: int | None = None) -> None:
        """Record `n` events at `now_ms` (default: the injected clock)."""
        t = self._now() if now_ms is None else now_ms
        self._events.append((t, n))
        self._in_window += n
        self.total += n
        self._prune(t)

    def count(self, now_ms: int | None = None) -> int:
        """Events currently inside the window."""
        self._prune(self._now() if now_ms is None else now_ms)
        return self._in_window

    def rate(self, now_ms: int | None = None) -> float:
        """Events per second over the window ending at `now_ms`."""
        return self.count(now_ms) * 1000.0 / self.window_ms

    def _prune(self, now: int) -> None:
        """Drop events at or before `now - window_ms` (oldest are at the left)."""
        cutoff = now - self.window_ms
        while self._events and self._events[0][0] <= cutoff:
            _, n = self._events.popleft()
            self._in_window -= n

    def snapshot(self, now_ms: int | None = None) -> dict[str, Any]:
        """JSON-ready summary: rate per second, count in window and lifetime total."""
        return {"rate": self.rate(now_ms), "count": self._in_window, "total": self.total}


class Stopwatch:
    """Measures one interval in milliseconds, e.g. the failover time (leader lost -> elected).

    `start()` while already running is a no-op, so the first detection of a lost leader
    defines the start even if several nodes report it. `stop()` returns the elapsed time.
    """

    def __init__(self, now_ms: NowMs = monotonic_ms) -> None:
        """Create a stopped stopwatch with the injected clock."""
        self._now = now_ms
        self._started_at: int | None = None
        self._last: int | None = None

    @property
    def running(self) -> bool:
        """True between `start()` and `stop()`."""
        return self._started_at is not None

    def start(self) -> None:
        """Start measuring (no-op when already running)."""
        if self._started_at is None:
            self._started_at = self._now()

    def stop(self) -> int | None:
        """Stop and return the elapsed milliseconds; None when it was not running."""
        if self._started_at is None:
            return None
        self._last = self._now() - self._started_at
        self._started_at = None
        return self._last

    def elapsed(self) -> int | None:
        """Elapsed ms so far (running), the last result (stopped), or None (never started)."""
        if self._started_at is not None:
            return self._now() - self._started_at
        return self._last

    def reset(self) -> None:
        """Forget everything."""
        self._started_at = None
        self._last = None


class FailoverWatch:
    """Failover time as a node sees it: from losing a leader to knowing a new one (ISSUE-408).

    `observe(leader)` is called once per tick with the leader the node currently knows (or
    None). A tick without leader starts the measurement; the next tick with a leader ends it. If
    the election was so fast that no tick saw the gap, a leader that differs from the previous one
    still counts, measured over the one tick between the two observations.
    """

    def __init__(self, now_ms: NowMs = monotonic_ms) -> None:
        """Create a watch with the injected clock."""
        self._now = now_ms
        self._watch = Stopwatch(now_ms)
        self._leader: str | None = None
        self._seen_at = 0
        self.last_ms: int | None = None

    def observe(self, leader: str | None) -> int | None:
        """Feed the leader known at this tick; returns the failover ms when one just ended."""
        now = self._now()
        if leader is None:
            if self._leader is not None:
                self._watch.start()
            return None
        done: int | None = None
        if self._watch.running:
            done = self._watch.stop()
        elif self._leader is not None and leader != self._leader:
            done = now - self._seen_at
        if done is not None:
            self.last_ms = done
        self._leader = leader
        self._seen_at = now
        return done

    def elapsed(self) -> int | None:
        """Running measurement so far, else the last finished one, else None."""
        running = self._watch.elapsed() if self._watch.running else None
        return running if running is not None else self.last_ms
