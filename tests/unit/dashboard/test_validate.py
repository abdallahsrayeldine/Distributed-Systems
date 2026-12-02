"""Input validation of the dashboard API: whitelisting, types, bounds."""
from __future__ import annotations

from typing import Any

import pytest

from bidraft.dashboard import validate

pytestmark = pytest.mark.unit

NODES = ["n1", "n2", "n3"]


def test_valid_writes_are_whitelisted() -> None:
    user, kind, fields, rid = validate.write_request(
        {"type": "CREATE_AUCTION", "user": "sam", "item": " old lamp ", "start_price": 10,
         "duration_ms": 90000, "req_id": "abc-1", "deadline_s": 0, "evil": 1})
    assert (user, kind, rid) == ("sam", "CREATE_AUCTION", "abc-1")
    assert fields == {"seller": "sam", "item": "old lamp", "start_price": 10,
                      "duration_ms": 90000}
    assert validate.write_request({"type": "DEPOSIT", "user": "al.ice-1", "amount": 5})[2] == {
        "user": "al.ice-1", "amount": 5}
    _, _, fields, _ = validate.write_request(
        {"type": "PLACE_BID", "user": "bob", "auction_id": "a1", "max": 40, "type_": "x"})
    assert fields == {"auction_id": "a1", "user": "bob", "max": 40}


@pytest.mark.parametrize("body", [
    {}, {"type": "DEPOSIT"}, {"type": "NOPE", "user": "a"},
    {"type": "DEPOSIT", "user": "", "amount": 1}, {"type": "DEPOSIT", "user": "a b", "amount": 1},
    {"type": "DEPOSIT", "user": "a" * 33, "amount": 1}, {"type": "DEPOSIT", "user": 5, "amount": 1},
    {"type": "DEPOSIT", "user": "a", "amount": 0}, {"type": "DEPOSIT", "user": "a", "amount": -5},
    {"type": "DEPOSIT", "user": "a", "amount": True},
    {"type": "DEPOSIT", "user": "a", "amount": 1.5},
    {"type": "DEPOSIT", "user": "a", "amount": "5"},
    {"type": "DEPOSIT", "user": "a", "amount": 10**12},
    {"type": "CREATE_AUCTION", "user": "s", "item": "", "start_price": 1, "duration_ms": 5000},
    {"type": "CREATE_AUCTION", "user": "s", "item": "x" * 81, "start_price": 1,
     "duration_ms": 5000},
    {"type": "CREATE_AUCTION", "user": "s", "item": "a\nb", "start_price": 1,
     "duration_ms": 5000},
    {"type": "CREATE_AUCTION", "user": "s", "item": "x", "start_price": 1, "duration_ms": 10},
    {"type": "CREATE_AUCTION", "user": "s", "item": "x", "start_price": 1,
     "duration_ms": 10**12},
    {"type": "PLACE_BID", "user": "a", "auction_id": "a1"},
    {"type": "PLACE_BID", "user": "a", "auction_id": "a1", "amount": 1, "max": 2},
    {"type": "PLACE_BID", "user": "a", "auction_id": "../x", "amount": 1},
    {"type": "PLACE_BID", "user": "a", "auction_id": 7, "amount": 1},
    {"type": "DEPOSIT", "user": "a", "amount": 1, "req_id": "has space"},
])
def test_bad_writes_are_rejected_with_value_error(body: dict[str, Any]) -> None:
    with pytest.raises(ValueError):
        validate.write_request(body)


def test_fault_requests() -> None:
    req = validate.fault_request({"action": "isolate", "node": "n2"}, NODES)
    assert req["targets"] == ["n1", "n3"] and req["node"] == "n2"
    req = validate.fault_request({"action": "delay_to", "node": "n1", "target": "n2", "ms": 200,
                                  "jitter_ms": 20}, NODES)
    assert req["targets"] == ["n2"] and req["ms"] == 200 and req["jitter_ms"] == 20
    assert validate.fault_request({"action": "heal", "node": "n1"}, NODES)["targets"] == []
    assert validate.fault_request({"action": "heal_all"}, NODES)["node"] is None


@pytest.mark.parametrize("body", [
    {}, {"action": "explode", "node": "n1"}, {"action": "heal"}, {"action": "heal", "node": "zz"},
    {"action": "partition", "node": "n1"}, {"action": "partition", "node": "n1", "targets": []},
    {"action": "partition", "node": "n1", "targets": ["n1"]},
    {"action": "partition", "node": "n1", "targets": ["zz"]},
    {"action": "partition", "node": "n1", "targets": "n2"},
    {"action": "partition", "node": "n1", "targets": [5]},
    {"action": "partition", "node": "n1", "targets": ["n2", "n2"]},
    {"action": "delay_to", "node": "n1", "targets": ["n2"], "ms": -1},
    {"action": "delay_to", "node": "n1", "targets": ["n2"], "ms": 10**9},
    {"action": "delay_to", "node": "n1", "targets": ["n2"], "ms": True},
])
def test_bad_fault_requests(body: dict[str, Any]) -> None:
    with pytest.raises(ValueError):
        validate.fault_request(body, NODES)


def test_proc_requests() -> None:
    assert validate.proc_request({"action": "kill", "node": "n1"}, NODES) == ("kill", "n1")
    assert validate.proc_request({"action": "list"}, NODES) == ("list", None)
    for bad in ({}, {"action": "kill"}, {"action": "kill", "node": "zz"},
                {"action": "rm -rf", "node": "n1"}, {"action": "spawn", "node": 3}):
        with pytest.raises(ValueError):
            validate.proc_request(bad, NODES)
