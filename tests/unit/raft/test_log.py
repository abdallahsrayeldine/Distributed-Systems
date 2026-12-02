"""Unit tests of ``RaftLog`` (in-memory log, 1-based indexing, up-to-date rule)."""
import pytest

from bidraft.entries import LogEntry
from bidraft.raft.log import RaftLog

pytestmark = pytest.mark.unit


def e(index: int, term: int, ts: int = 0) -> LogEntry:
    """Small entry factory."""
    return LogEntry(index, term, "SET", ts, f"r{index}", {})


def test_empty_log_has_virtual_entry_zero():
    log = RaftLog()
    assert (log.last_index, log.last_term, log.last_ts) == (0, 0, 0)
    assert log.term_at(0) == 0
    assert log.term_at(1) is None
    assert log.entry(0) is None


def test_append_must_be_contiguous():
    log = RaftLog([e(1, 1), e(2, 1)])
    assert log.last_index == 2
    with pytest.raises(ValueError):
        log.append(e(4, 1))
    with pytest.raises(ValueError):
        RaftLog([e(2, 1)])


def test_truncate_from_removes_suffix_only():
    log = RaftLog([e(1, 1), e(2, 1), e(3, 2)])
    assert log.truncate_from(2) == 2
    assert log.last_index == 1
    assert log.truncate_from(5) == 0
    with pytest.raises(ValueError):
        log.truncate_from(0)


def test_entries_from_is_bounded():
    log = RaftLog([e(i, 1) for i in range(1, 6)])
    assert [x.index for x in log.entries_from(2, 2)] == [2, 3]
    assert log.entries_from(9, 3) == []
    assert [x.index for x in log.entries_from(0, 2)] == [1, 2]


def test_first_index_of_term_skips_whole_run():
    log = RaftLog([e(1, 1), e(2, 2), e(3, 2), e(4, 2), e(5, 3)])
    assert log.first_index_of_term(2, 4) == 2
    assert log.first_index_of_term(1, 1) == 1
    assert log.first_index_of_term(3, 5) == 5


@pytest.mark.parametrize(
    "idx,term,expected",
    [
        (1, 3, True),    # higher last term wins even with a shorter log (5.4.1)
        (5, 2, True),    # same term, same length
        (6, 2, True),    # same term, longer
        (4, 2, False),   # same term, shorter
        (9, 1, False),   # lower last term loses even with a longer log
    ],
)
def test_up_to_date_rule(idx: int, term: int, expected: bool):
    log = RaftLog([e(1, 1), e(2, 1), e(3, 2), e(4, 2), e(5, 2)])
    assert log.is_up_to_date(idx, term) is expected
