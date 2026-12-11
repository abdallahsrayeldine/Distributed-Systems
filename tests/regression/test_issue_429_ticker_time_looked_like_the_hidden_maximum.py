"""ISSUE-429: the dashboard UI test failed when a ticker time contained "40".

Found by the CI `dashboard-ui` job: the test checks that a hidden proxy maximum of 40 never appears
in the live ticker, and searched the whole ticker text, so a line shown at 20:16:40 failed it with
no maximum on screen. The UI test now removes clock times first (`tests/ui/text.without_times`).
"""
import pytest

from tests.ui.text import without_times

pytestmark = pytest.mark.regression


def test_times_are_removed_but_amounts_are_kept():
    ticker = "bob set an automatic bid on a1 (price 10 cr)\n20:16:40\nsam listed a lamp 10:40"
    assert "40" not in without_times(ticker)
    assert "40 cr" in without_times("carol bid 40 cr at 12:00:01")
