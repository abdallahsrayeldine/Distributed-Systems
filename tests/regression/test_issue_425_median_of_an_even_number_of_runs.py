"""ISSUE-425: `measure.py failover` printed the upper middle value as the median of an even count.

Found by the independent review: for the 5-voter runs (1120, 1129, 1153, 1711 ms) the tool and
The results said 1153 ms; the median is 1141 ms.
"""
from __future__ import annotations

import pytest

from tools.measure import median_ms

pytestmark = pytest.mark.regression


def test_median_of_even_and_odd_counts() -> None:
    assert median_ms([1120, 1129, 1153, 1711]) == 1141
    assert median_ms([1146, 1130, 1277]) == 1146
    assert median_ms([5]) == 5
