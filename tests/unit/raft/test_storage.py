"""Unit tests of ``MemoryStorage`` and ``FileStorage`` (atomic meta, fsynced log, torn tail)."""
import json

import pytest

from bidraft.entries import LogEntry
from bidraft.raft.storage import FileStorage, MemoryStorage

pytestmark = pytest.mark.unit


def e(index: int, term: int = 1) -> LogEntry:
    """Entry factory with a nested payload to exercise JSON round trips."""
    return LogEntry(index, term, "SET", 1000 + index, f"r{index}", {"key": "k", "n": [index]})


def test_memory_storage_round_trip_and_truncate():
    s = MemoryStorage()
    assert s.load() == (0, None, [])
    s.save_meta(3, "n2")
    s.append([e(1), e(2), e(3)])
    s.truncate_from(3)
    assert s.load() == (3, "n2", [e(1), e(2)])
    with pytest.raises(ValueError):
        s.append([e(5)])


def test_file_storage_round_trip(tmp_path):
    s = FileStorage(tmp_path / "n1")
    assert s.load() == (0, None, [])
    s.save_meta(4, "n3")
    s.append([e(1), e(2)])
    s.append([e(3, 2)])
    again = FileStorage(tmp_path / "n1")
    assert again.load() == (4, "n3", [e(1), e(2), e(3, 2)])


def test_file_storage_meta_is_replaced_atomically(tmp_path):
    s = FileStorage(tmp_path)
    s.save_meta(1, None)
    s.save_meta(2, "n1")
    assert json.loads((tmp_path / "meta.json").read_text()) == {"term": 2, "voted_for": "n1"}
    assert not (tmp_path / "meta.json.tmp").exists()


def test_file_storage_truncate_rewrites_through_temp_file(tmp_path):
    s = FileStorage(tmp_path)
    s.load()
    s.append([e(i) for i in range(1, 6)])
    s.truncate_from(3)
    assert FileStorage(tmp_path).load()[2] == [e(1), e(2)]
    assert not (tmp_path / "log.jsonl.tmp").exists()
    s.append([e(3, 2)])  # the next index continues after the truncation
    assert FileStorage(tmp_path).load()[2] == [e(1), e(2), e(3, 2)]


def test_torn_last_line_is_dropped_and_file_repaired(tmp_path):
    s = FileStorage(tmp_path)
    s.load()
    s.append([e(1), e(2)])
    with open(tmp_path / "log.jsonl", "ab") as f:
        f.write(b'{"index":3,"term":1,"type":"SET","ts":')  # crash mid-write
    fresh = FileStorage(tmp_path)
    assert fresh.load()[2] == [e(1), e(2)]
    fresh.append([e(3, 2)])  # must start on a clean line, not glue onto the torn bytes
    assert FileStorage(tmp_path).load()[2] == [e(1), e(2), e(3, 2)]
    assert (tmp_path / "log.jsonl").read_bytes().endswith(b"\n")


def test_valid_last_line_without_newline_is_kept(tmp_path):
    s = FileStorage(tmp_path)
    s.load()
    s.append([e(1)])
    raw = (tmp_path / "log.jsonl").read_bytes()
    (tmp_path / "log.jsonl").write_bytes(raw.rstrip(b"\n"))
    fresh = FileStorage(tmp_path)
    assert fresh.load()[2] == [e(1)]
    assert (tmp_path / "log.jsonl").read_bytes().endswith(b"\n")


def test_corruption_in_the_middle_is_an_error(tmp_path):
    s = FileStorage(tmp_path)
    s.load()
    s.append([e(1), e(2)])
    lines = (tmp_path / "log.jsonl").read_bytes().split(b"\n")
    (tmp_path / "log.jsonl").write_bytes(b"garbage\n" + lines[1] + b"\n")
    with pytest.raises(ValueError):
        FileStorage(tmp_path).load()


def test_log_file_uses_plain_newlines_not_crlf(tmp_path):
    s = FileStorage(tmp_path)
    s.load()
    s.append([e(1), e(2)])
    assert b"\r" not in (tmp_path / "log.jsonl").read_bytes()
