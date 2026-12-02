"""Regression for ISSUE-308: nearest-rank percentile must not suffer from float rounding.

`ceil(p / 100.0 * n)` lands one rank too high when the float product is just above an integer
(p=7, n=100 gave 8). The rank is now computed with exact rational arithmetic. Flow: gateway ->
LatencyRecorder.percentile -> dashboard numbers.
"""
from __future__ import annotations

import math
from fractions import Fraction

import pytest

from bidraft.metrics.recorders import LatencyRecorder


@pytest.mark.regression
def test_known_float_rounding_cases():
    rec = LatencyRecorder(window=1000)
    for v in range(1, 101):
        rec.record(v)
    assert rec.percentile(7) == 7
    rec2 = LatencyRecorder(window=1000)
    for v in range(1, 26):
        rec2.record(v)
    assert rec2.percentile(28) == 7


@pytest.mark.regression
def test_matches_exact_reference_over_many_sizes():
    ps = [1, 5, 7, 10, 14, 28, 33, 50, 57, 70, 95, 99, 100]
    for n in range(1, 301):
        rec = LatencyRecorder(window=1000)
        for v in range(1, n + 1):
            rec.record(v)
        for p in ps:
            expected = max(1, math.ceil(Fraction(p, 100) * n))
            assert rec.percentile(p) == expected, (n, p)
