"""Tests for ``bidraft.entries.LogEntry`` (the shape Raft and the state machine share)."""
import json

import pytest

from bidraft.entries import LogEntry

pytestmark = pytest.mark.unit


def test_json_form_matches_the_contract_example():
    e = LogEntry(index=1, term=1, type="NOOP", ts=1700000000000, req_id="n1-noop-1", data={})
    assert e.to_dict() == {
        "index": 1, "term": 1, "type": "NOOP", "ts": 1700000000000,
        "req_id": "n1-noop-1", "data": {},
    }
    assert set(e.to_dict()) == {"index", "term", "type", "ts", "req_id", "data"}


def test_roundtrip_through_json_text():
    e = LogEntry(7, 3, "BID", 42, "c1-9", {"auction_id": "a1", "user": "bob", "amount": 12})
    again = LogEntry.from_dict(json.loads(json.dumps(e.to_dict())))
    assert again == e


def test_entry_is_frozen():
    e = LogEntry(1, 1, "NOOP", 0, "x", {})
    with pytest.raises(AttributeError):
        e.index = 2  # type: ignore[misc]


def test_to_dict_does_not_alias_the_payload():
    e = LogEntry(1, 1, "DEPOSIT", 0, "x", {"user": "a", "amount": 1})
    e.to_dict()["data"]["amount"] = 999
    assert e.data["amount"] == 1


def test_from_dict_missing_field_raises():
    with pytest.raises(KeyError):
        LogEntry.from_dict({"index": 1, "term": 1, "type": "NOOP", "ts": 0, "req_id": "x"})
