"""ISSUE-418: the dashboard's name patterns accepted a trailing newline.

Found by the independent review. The patterns were `^...$` used with `re.match`, and `$` also
matches before a final newline, so `alice\n` was a valid user name and reached the cluster.
"""
from __future__ import annotations

import pytest

from bidraft.dashboard import validate

pytestmark = pytest.mark.regression


@pytest.mark.parametrize("pattern", [validate.USER_RE, validate.AUCTION_RE, validate.REQ_ID_RE,
                                     validate.NODE_RE])
def test_a_trailing_newline_is_not_part_of_a_name(pattern: object) -> None:
    assert validate.text({"k": "ab"}, "k", pattern) == "ab"        # type: ignore[arg-type]
    with pytest.raises(ValueError):
        validate.text({"k": "ab\n"}, "k", pattern)                  # type: ignore[arg-type]


def test_user_name_rejects_a_trailing_newline() -> None:
    assert validate.user_name({"user": "alice"}) == "alice"
    with pytest.raises(ValueError):
        validate.user_name({"user": "alice\n"})
