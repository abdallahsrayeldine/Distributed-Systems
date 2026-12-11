"""The checker accepts a correct history and detects each class of violation.

Detection of bugs *inside* the state machine is proven by feeding the checker deliberately
broken state machines: the checker must not simply trust AuctionState.
"""
import dataclasses
from typing import Any

import pytest

from bidraft.checker import check
from bidraft.entries import LogEntry
from bidraft.state_machine.state import AuctionState

pytestmark = pytest.mark.unit


def entry(index: int, type_: str, data: dict[str, Any], ts: int, req_id: str | None = None,
          term: int = 1) -> LogEntry:
    return LogEntry(index, term, type_, ts, req_id or "r%d" % index, data)


def history() -> list[LogEntry]:
    """deposit x2, create (deadline 121000), two bids, close, settle: a full legal lifecycle."""
    return [
        entry(1, "NOOP", {}, 500),
        entry(2, "DEPOSIT", {"user": "alice", "amount": 100}, 600),
        entry(3, "DEPOSIT", {"user": "bob", "amount": 100}, 700),
        entry(4, "CREATE_AUCTION",
              {"seller": "sam", "item": "lamp", "start_price": 10, "duration_ms": 120000}, 1000),
        entry(5, "BID", {"auction_id": "a1", "user": "alice", "amount": 10}, 2000),
        entry(6, "MAX_BID", {"auction_id": "a1", "user": "bob", "max": 30}, 3000),
        entry(7, "CLOSE", {"auction_id": "a1"}, 121000, "close:a1"),
        entry(8, "SETTLE", {"auction_id": "a1", "attempt": 0, "payment_id": "pay-a1-0"}, 121100,
              "settle:a1:0"),
    ]


def run(logs, commit, **kw):
    return check(logs, commit, **kw)


def test_a_correct_history_passes_on_all_nodes():
    log = history()
    report = run({"n1": log, "n2": log, "n3": log}, {"n1": 8, "n2": 8, "n3": 8})
    assert report.ok, [v.message for v in report.violations]
    assert report.stats["settled"] == 1 and report.stats["canonical_length"] == 8
    assert report.stats["deposits"] == 200


def test_lagging_nodes_and_uncommitted_tails_are_fine():
    log = history()
    extra = log + [entry(9, "DEPOSIT", {"user": "x", "amount": 5}, 122000, term=2)]
    report = run({"n1": extra, "n2": log[:5], "n3": log}, {"n1": 8, "n2": 5, "n3": 8})
    assert report.ok, [v.message for v in report.violations]


def test_divergent_committed_entry_violates_invariant_1():
    log = history()
    tampered = list(log)
    tampered[4] = entry(5, "BID", {"auction_id": "a1", "user": "alice", "amount": 12}, 2000)
    report = run({"n1": log, "n2": tampered}, {"n1": 8, "n2": 8})
    assert any(v.invariant == 1 for v in report.violations)


def test_timestamp_going_backwards_violates_invariant_1():
    log = history()
    log[5] = entry(6, "MAX_BID", {"auction_id": "a1", "user": "bob", "max": 30}, 1500)
    report = run({"n1": log}, {"n1": 8})
    assert any(v.invariant == 1 and "ts decreases" in v.message for v in report.violations)


def test_commit_index_beyond_the_log_violates_invariant_1():
    report = run({"n1": history()[:3]}, {"n1": 6})
    assert any(v.invariant == 1 for v in report.violations)


def test_noncontiguous_indexes_violate_invariant_1():
    log = history()
    log[3] = entry(9, "NOOP", {}, 1000)
    report = run({"n1": log}, {"n1": 8})
    assert any(v.invariant == 1 for v in report.violations)


def test_confirmed_bids_missing_or_moved_violate_invariant_5():
    log = history()
    ok = run({"n1": log}, {"n1": 8}, confirmed=[{"req_id": "r5", "index": 5}, {"req_id": "r6"}])
    assert ok.ok
    missing = run({"n1": log}, {"n1": 8}, confirmed=[{"req_id": "lost-bid", "index": 9}])
    assert any(v.invariant == 5 for v in missing.violations)
    moved = run({"n1": log}, {"n1": 8}, confirmed=[{"req_id": "r5", "index": 4}])
    assert any(v.invariant == 5 for v in moved.violations)


# ---- the checker must catch a broken state machine, not trust it

class AcceptsEveryBid(AuctionState):
    """Bug: accepts bids without checking the deadline."""

    def apply(self, entry):
        result = super().apply(entry)
        if entry.type == "BID" and not result.ok:
            return dataclasses.replace(result, ok=True, code="OK")
        return result


def test_bid_accepted_after_the_deadline_violates_invariant_2():
    log = history()[:6] + [entry(7, "BID", {"auction_id": "a1", "user": "bob", "amount": 99},
                                 130000)]
    assert run({"n1": log}, {"n1": 7}).ok                      # the real state machine rejects it
    report = run({"n1": log}, {"n1": 7}, state_factory=AcceptsEveryBid)
    assert any(v.invariant == 2 for v in report.violations)


class SettlesTwice(AuctionState):
    """Bug: announces every settlement twice (would double-charge)."""

    def apply(self, entry):
        result = super().apply(entry)
        if entry.type == "SETTLE" and result.ok:
            return dataclasses.replace(result, events=list(result.events) * 2)
        return result


def test_double_settlement_violates_invariant_4():
    report = run({"n1": history()}, {"n1": 8}, state_factory=SettlesTwice)
    assert any(v.invariant == 4 and "twice" in v.message or "2 times" in v.message
               for v in report.violations)


class MintsMoney(AuctionState):
    """Bug: a deposit credits double."""

    def apply(self, entry):
        result = super().apply(entry)
        if entry.type == "DEPOSIT" and result.ok and not result.duplicate:
            self.balances[entry.data["user"]] = self.balances.get(entry.data["user"], 0) + \
                int(entry.data["amount"])
        return result


def test_money_creation_violates_invariant_4():
    report = run({"n1": history()}, {"n1": 8}, state_factory=MintsMoney)
    assert any(v.invariant == 4 for v in report.violations)


def test_duplicate_deposit_is_not_counted_twice():
    log = history()
    log.insert(3, entry(4, "DEPOSIT", {"user": "alice", "amount": 100}, 700, req_id="r2"))
    for i, e in enumerate(log[4:], start=5):      # renumber the following entries
        log[i - 1] = dataclasses.replace(e, index=i)
    report = run({"n1": log}, {"n1": 9})
    assert report.ok, [v.message for v in report.violations]
    assert report.stats["deposits"] == 200


class NoFailoverExtension(AuctionState):
    """Bug: the new leader's NOOP does not extend auctions ending inside the window."""

    def _apply_noop(self, entry):
        from bidraft.state_machine.results import OK, Result
        return Result(ok=True, code=OK)


class DeadlineGoesBack(AuctionState):
    """Bug: a bid shortens the auction."""

    def apply(self, entry):
        result = super().apply(entry)
        if entry.type == "BID" and result.ok:
            self.auctions[entry.data["auction_id"]].deadline -= 5000
        return result


def _failover_history() -> list[LogEntry]:
    """The auction ends at 121000; a new leader's NOOP comes at 100000, 21 s before the end."""
    return history()[:6] + [entry(7, "NOOP", {}, 100000, "n2-noop-2", term=2)]


def test_failover_extension_holds_with_the_real_state_machine():
    report = run({"n1": _failover_history()}, {"n1": 7})
    assert report.ok, report.violations


def test_missing_failover_extension_violates_invariant_7():
    report = run({"n1": _failover_history()}, {"n1": 7}, state_factory=NoFailoverExtension)
    assert [v.invariant for v in report.violations] == [7]


def test_a_deadline_moving_back_violates_invariant_7():
    report = run({"n1": history()[:6]}, {"n1": 6}, state_factory=DeadlineGoesBack)
    assert any(v.invariant == 7 for v in report.violations)
