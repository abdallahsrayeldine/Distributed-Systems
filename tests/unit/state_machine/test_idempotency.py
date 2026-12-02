"""Replicated idempotency table (CONTRACTS.md 3.1, V09): a resent entry of every type changes
nothing and returns the stored answer with ``duplicate=True``."""
from __future__ import annotations

from typing import Any, Callable

import pytest

from bidraft.entries import LogEntry
from bidraft.state_machine import results
from tests.unit.state_machine.helpers import DURATION, T0, Harness

pytestmark = pytest.mark.unit

D = T0 + DURATION


def _prepared() -> Harness:
    h = Harness().started(start_price=10)
    h.deposit("alice", 500)
    h.maxbid("alice", 100)
    return h


# One action per entry type that can be applied twice with the same req_id.
ACTIONS: dict[str, Callable[[Harness], Any]] = {
    "DEPOSIT": lambda h: h.deposit("bob", 7, req_id="dup"),
    "CREATE_AUCTION": lambda h: h.create(req_id="dup"),
    "BID": lambda h: h.bid("bob", 30, req_id="dup"),
    "MAX_BID": lambda h: h.maxbid("bob", 30, req_id="dup"),
    "CLOSE": lambda h: h.close(ts=D),
    "SETTLE": lambda h: _settle_after_close(h),
}


def _settle_after_close(h: Harness) -> Any:
    h.close(ts=D)
    return h.settle()


@pytest.mark.parametrize("etype", list(ACTIONS))
def test_resend_of_every_entry_type_is_a_noop_with_the_stored_result(etype: str):
    h = _prepared()
    first = ACTIONS[etype](h)
    assert first.ok and not first.duplicate and first.events
    digest = h.state.digest()
    dump = h.state.to_dict()
    # Resend: same req_id, same payload, a later log index and time.
    last = h.entries[-1]
    resent = h.state.apply(LogEntry(h.index + 1, 1, last.type, last.ts + 10, last.req_id,
                                    dict(last.data)))
    assert resent.duplicate is True
    assert (resent.ok, resent.code, resent.data) == (first.ok, first.code, first.data)
    assert resent.events == []  # the feed must not announce the same thing twice
    assert h.state.digest() == digest and h.state.to_dict() == dump


@pytest.mark.parametrize("etype", list(ACTIONS))
def test_resend_with_different_payload_still_returns_the_original_answer(etype: str):
    h = _prepared()
    first = ACTIONS[etype](h)
    digest = h.state.digest()
    last = h.entries[-1]
    changed = {k: (v + 1 if isinstance(v, int) and not isinstance(v, bool) else v)
               for k, v in last.data.items()}
    again = h.state.apply(LogEntry(h.index + 1, 1, last.type, last.ts + 1, last.req_id, changed))
    assert again.duplicate and again.data == first.data
    assert h.state.digest() == digest


def test_resend_of_a_rejected_entry_returns_the_rejection():
    h = _prepared()
    first = h.bid("bob", 1, req_id="dup")
    assert first.code == results.BID_TOO_LOW
    again = h.bid("bob", 1, req_id="dup")
    assert again.duplicate and again.code == results.BID_TOO_LOW and not again.ok
    assert again.data == first.data


def test_duplicate_result_does_not_alias_stored_state():
    h = _prepared()
    h.bid("bob", 30, req_id="dup")
    again = h.bid("bob", 30, req_id="dup")
    again.data["price"] = -1
    again.events.append({"x": 1})
    third = h.bid("bob", 30, req_id="dup")
    assert third.data["price"] != -1 and third.events == []


def test_returned_result_does_not_alias_stored_state():
    h = _prepared()
    r = h.bid("bob", 30, req_id="dup")
    r.data["price"] = -1
    assert h.bid("bob", 30, req_id="dup").data["price"] != -1


def test_noop_is_exempt_and_changes_nothing():
    h = _prepared()
    digest = h.state.digest()
    for _ in range(3):
        r = h.apply("NOOP", {}, req_id="same-noop")
        assert r.ok and not r.duplicate and r.events == []
    assert h.state.digest() == digest
    assert "same-noop" not in h.state.requests


def test_same_req_id_for_different_entry_types_collides_by_design():
    h = _prepared()
    h.deposit("bob", 5, req_id="x")
    r = h.bid("bob", 30, req_id="x")  # req_ids are global: the stored DEPOSIT answer wins
    assert r.duplicate and r.data == {"user": "bob", "balance": 5}
    assert h.auction()["leader"] == "alice"


def test_internal_ids_make_leader_retries_harmless_across_failover():
    """A new leader re-appends close:a1 / settle:a1:0 (it cannot know the old one committed)."""
    h = _prepared()
    h.close(ts=D)
    h.settle()
    digest = h.state.digest()
    assert h.close(ts=D + 100).duplicate
    assert h.settle().duplicate
    assert h.state.digest() == digest
    assert h.state.balance("alice") == 490 and h.state.balance("seller") == 10
