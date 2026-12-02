"""Unit tests of LatencyRecorder, RateCounter and Stopwatch with injected time.

Module role: checks the percentile math on known inputs and the window edge cases, so the
numbers on the dashboard and in the report can be trusted.
"""
from __future__ import annotations

import json

import pytest

from bidraft.metrics import LatencyRecorder, RateCounter, Stopwatch, monotonic_ms

pytestmark = pytest.mark.unit


class FakeClock:
    """Manually advanced millisecond clock."""

    def __init__(self, t: int = 0) -> None:
        """Start at `t`."""
        self.t = t

    def __call__(self) -> int:
        """Current time in ms."""
        return self.t


# ---------------------------------------------------------------- LatencyRecorder


def test_empty_window_gives_none_and_zero_count():
    rec = LatencyRecorder()
    assert rec.count == 0 and rec.p50 is None and rec.p95 is None and rec.max is None
    assert rec.snapshot() == {"count": 0, "p50": None, "p95": None, "max": None}


def test_single_value_is_every_percentile():
    rec = LatencyRecorder()
    rec.record(42)
    assert (rec.p50, rec.p95, rec.max, rec.count) == (42.0, 42.0, 42.0, 1)
    assert rec.percentile(1) == 42.0 and rec.percentile(100) == 42.0


def test_known_percentiles_nearest_rank_1_to_100():
    rec = LatencyRecorder(window=1000)
    for v in range(100, 0, -1):  # recorded in reverse order: sorting must happen
        rec.record(v)
    assert rec.p50 == 50 and rec.p95 == 95 and rec.max == 100
    assert rec.percentile(100) == 100 and rec.percentile(1) == 1


def test_known_percentiles_small_sets():
    rec = LatencyRecorder()
    for v in (10, 20, 30, 40):
        rec.record(v)
    assert rec.p50 == 20  # ceil(0.5*4) = rank 2
    assert rec.p95 == 40  # ceil(0.95*4) = rank 4
    rec2 = LatencyRecorder()
    for v in (5, 1, 3):
        rec2.record(v)
    assert rec2.p50 == 3  # ceil(1.5) = rank 2 of [1,3,5]
    assert rec2.p95 == 5


def test_duplicates_and_floats():
    rec = LatencyRecorder()
    for v in (2.5, 2.5, 2.5, 100.25):
        rec.record(v)
    assert rec.p50 == 2.5 and rec.p95 == 100.25 and rec.max == 100.25


def test_sliding_window_forgets_old_samples():
    rec = LatencyRecorder(window=3)
    for v in (1000, 1, 2, 3):  # 1000 falls out of the window
        rec.record(v)
    assert rec.count == 3 and rec.max == 3
    assert rec.total_recorded == 4  # lifetime counter is not windowed
    rec.reset()
    assert rec.count == 0 and rec.max is None and rec.total_recorded == 4


def test_percentile_argument_validation():
    rec = LatencyRecorder()
    rec.record(1)
    for bad in (0, -1, 100.5):
        with pytest.raises(ValueError):
            rec.percentile(bad)
    with pytest.raises(ValueError):
        LatencyRecorder(window=0)


def test_snapshot_is_json_ready():
    rec = LatencyRecorder()
    rec.record(3)
    expected = {"count": 1, "p50": 3.0, "p95": 3.0, "max": 3.0}
    assert json.loads(json.dumps(rec.snapshot())) == expected


# ---------------------------------------------------------------- RateCounter


def test_rate_over_a_full_window():
    clock = FakeClock(10_000)
    rc = RateCounter(window_ms=1000, now_ms=clock)
    for i in range(50):
        clock.t = 10_000 + i * 10  # 50 events in 500 ms
        rc.mark()
    clock.t = 10_500
    assert rc.count() == 50
    assert rc.rate() == pytest.approx(50.0)


def test_window_edge_is_half_open():
    clock = FakeClock(0)
    rc = RateCounter(window_ms=1000, now_ms=clock)
    rc.mark(now_ms=1000)
    assert rc.count(now_ms=1999) == 1  # 999 ms old: inside
    assert rc.count(now_ms=2000) == 0  # exactly window_ms old: outside
    assert rc.total == 1


def test_events_expire_and_rate_drops_to_zero():
    clock = FakeClock(0)
    rc = RateCounter(window_ms=2000, now_ms=clock)
    rc.mark(4)  # four events at t=0
    clock.t = 1999
    assert rc.rate() == pytest.approx(2.0)
    clock.t = 2000
    assert rc.rate() == 0.0 and rc.count() == 0


def test_rate_with_no_events_and_snapshot():
    rc = RateCounter(window_ms=1000, now_ms=FakeClock(5))
    assert rc.rate() == 0.0
    rc.mark(3)
    snap = rc.snapshot()
    assert snap == {"rate": 3.0, "count": 3, "total": 3}
    json.dumps(snap)


def test_rate_counter_window_validation_and_default_clock():
    with pytest.raises(ValueError):
        RateCounter(window_ms=0)
    rc = RateCounter(window_ms=60_000)  # default clock is the monotonic clock
    rc.mark()
    assert rc.count() == 1
    assert isinstance(monotonic_ms(), int)


# ---------------------------------------------------------------- Stopwatch


def test_stopwatch_measures_interval():
    clock = FakeClock(100)
    sw = Stopwatch(clock)
    assert sw.elapsed() is None and not sw.running and sw.stop() is None
    sw.start()
    clock.t = 350
    assert sw.running and sw.elapsed() == 250
    assert sw.stop() == 250
    clock.t = 9999
    assert not sw.running and sw.elapsed() == 250  # frozen after stop


def test_stopwatch_start_while_running_keeps_first_start():
    clock = FakeClock(0)
    sw = Stopwatch(clock)
    sw.start()
    clock.t = 100
    sw.start()  # a second node also noticed the lost leader: must not reset
    clock.t = 400
    assert sw.stop() == 400


def test_stopwatch_can_be_reused_and_reset():
    clock = FakeClock(0)
    sw = Stopwatch(clock)
    sw.start()
    clock.t = 10
    sw.stop()
    sw.start()
    clock.t = 40
    assert sw.stop() == 30
    sw.reset()
    assert sw.elapsed() is None
