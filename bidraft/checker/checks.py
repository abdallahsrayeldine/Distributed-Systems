"""Invariant checks over the committed logs of all nodes (plan Section 8: the checker script).

Role: after a run (or a scenario in the simulator) compare what every node committed and
verify the six safety invariants of the brief / SPECS.md. Pure functions; no I/O (loading from
files is in `loader.py`).

Inputs per node: its log entries and its commit index. The "canonical" log is the committed
prefix of the node with the highest commit index; every other node must hold a prefix of it.
The canonical log is replayed through a fresh state machine and every step is re-verified
independently of the state machine's own bookkeeping, so a bug in the state machine is caught
rather than trusted.

  1  all nodes apply the same committed entries in the same order        (agreement, prefix, ts)
  2  no bid is accepted after its auction's deadline/CLOSE               (replay)
  3  one outcome per closed auction, identical on every node             (replay + digests)
  4  the winner is charged exactly once                                  (replay + money)
  5  a bid confirmed to a user is never lost                             (confirmed list)
  6  a minority partition never commits anything                         (follows from 1 and 5:
     a minority commit would diverge from the majority log or drop a confirmed bid; the
     simulator scenarios additionally assert the commit index of isolated nodes)
  7  deadlines never move backwards, and after a new leader's NOOP no open auction ends within
     the anti-sniping window (failover extension, D35/S22)                (replay)
"""
from collections import Counter
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field
from typing import Any

from bidraft.entries import LogEntry
from bidraft.state_machine import state as state_module
from bidraft.state_machine.state import AuctionState

BID_TYPES = ("BID", "MAX_BID")


@dataclass
class Violation:
    """One broken invariant."""

    invariant: int
    message: str


@dataclass
class Report:
    """Result of a check run."""

    violations: list[Violation] = field(default_factory=list)
    stats: dict[str, Any] = field(default_factory=dict)

    @property
    def ok(self) -> bool:
        """True when no invariant was violated."""
        return not self.violations

    def add(self, invariant: int, message: str) -> None:
        """Record a violation."""
        self.violations.append(Violation(invariant, message))


def _same(a: LogEntry, b: LogEntry) -> bool:
    return a.to_dict() == b.to_dict()


def check(logs: Mapping[str, Sequence[LogEntry]], commit: Mapping[str, int],
          confirmed: Sequence[Mapping[str, Any]] | None = None,
          state_factory: Callable[[], AuctionState] = AuctionState) -> Report:
    """Verify invariants 1-7. `confirmed` is a list of `{"req_id": ..., "index": optional}`."""
    report = Report()
    committed: dict[str, list[LogEntry]] = {}

    # --- invariant 1: committed prefixes are contiguous, equal across nodes, ts monotone
    for node, entries in logs.items():
        upto = min(commit.get(node, 0), len(entries))
        if commit.get(node, 0) > len(entries):
            report.add(1, "%s: commit index %d beyond its log length %d"
                       % (node, commit[node], len(entries)))
        prefix = list(entries[:upto])
        for position, entry in enumerate(prefix, start=1):
            if entry.index != position:
                report.add(1, "%s: log position %d holds index %d" % (node, position, entry.index))
                break
        for before, after in zip(prefix, prefix[1:], strict=False):
            if after.ts < before.ts:
                report.add(1, "%s: ts decreases at index %d (%d -> %d)"
                           % (node, after.index, before.ts, after.ts))
            if after.term < before.term:
                report.add(1, "%s: term decreases at index %d" % (node, after.index))
        committed[node] = prefix

    if not committed:
        return report
    leader_node = max(committed, key=lambda n: len(committed[n]))
    canonical = committed[leader_node]
    for node, prefix in committed.items():
        for entry, ref in zip(prefix, canonical, strict=False):
            if not _same(entry, ref):
                report.add(1, "%s and %s committed different entries at index %d"
                           % (node, leader_node, ref.index))
                break
    report.stats.update(nodes=len(logs), canonical_length=len(canonical),
                        commit={n: len(p) for n, p in committed.items()})

    # --- invariants 2, 3, 4: replay the canonical log and verify each step independently
    _replay(canonical, report, state_factory)

    # --- invariant 3: every node's committed prefix reproduces the canonical state at its length
    digests = _prefix_digests(canonical, {len(p) for p in committed.values()}, state_factory)
    for node, prefix in committed.items():
        mine = _digest_of(prefix, state_factory)
        if mine != digests.get(len(prefix)):
            report.add(3, "%s state differs from the canonical state at commit %d"
                       % (node, len(prefix)))

    # --- invariant 5: confirmed bids are in the canonical committed log
    if confirmed:
        by_req = {e.req_id: e for e in canonical}
        for item in confirmed:
            rid = str(item.get("req_id"))
            found = by_req.get(rid)
            if found is None:
                report.add(5, "confirmed request %s is not in the committed log" % rid)
            elif item.get("index") is not None and int(item["index"]) != found.index:
                report.add(5, "confirmed request %s was at index %s but is at %d"
                           % (rid, item["index"], found.index))
        report.stats["confirmed_checked"] = len(confirmed)
    return report


def _check_deadlines(state: AuctionState, entry: LogEntry, created: Any,
                     deadlines: dict[str, int], report: Report) -> None:
    """Invariant 7: a deadline never moves back; a new leader's NOOP leaves every open auction at
    least the anti-sniping window. Deadlines are set at creation (``created`` = the new auction's
    id from the result) and change only on bids and NOOPs, so only those auctions are looked at."""
    if entry.type == "NOOP":
        views = state.list_auctions()
    else:
        one = state.get_auction(str(entry.data.get("auction_id") or created))
        views = [one] if one is not None else []
    for v in views:
        before = deadlines.get(v["id"])
        if before is not None and v["deadline"] < before:
            report.add(7, "deadline of %s moved back from %d to %d at index %d"
                       % (v["id"], before, v["deadline"], entry.index))
        deadlines[v["id"]] = v["deadline"]
        window = state_module.ANTI_SNIPE_WINDOW_MS   # read late: tests shorten the window
        if entry.type == "NOOP" and v["status"] == "open" and v["deadline"] < entry.ts + window:
            report.add(7, "after the new leader's NOOP at index %d auction %s still ends at %d, "
                       "inside the anti-sniping window" % (entry.index, v["id"], v["deadline"]))


def _replay(entries: Sequence[LogEntry], report: Report,
            state_factory: Callable[[], AuctionState]) -> None:
    """Replay entries and verify bids, outcomes and money independently of the state machine."""
    state = state_factory()
    deposits = 0
    settled: Counter[str] = Counter()
    expected: Counter[str] = Counter()
    seen_req: set[str] = set()
    deadlines: dict[str, int] = {}
    for entry in entries:
        view = (state.get_auction(str(entry.data.get("auction_id")))
                if entry.type in BID_TYPES or entry.type in ("CLOSE", "SETTLE") else None)
        result = state.apply(entry)
        _check_deadlines(state, entry, result.data.get("auction_id"), deadlines, report)
        first_time = entry.req_id not in seen_req
        seen_req.add(entry.req_id)
        if entry.type in BID_TYPES and result.ok and not result.duplicate:
            # invariant 2: accepted only while open and strictly before the deadline
            if view is None or view["status"] != "open" or entry.ts >= view["deadline"]:
                report.add(2, "bid %s (index %d, ts %d) accepted on auction %s that was %s"
                           % (entry.req_id, entry.index, entry.ts, entry.data.get("auction_id"),
                              "unknown" if view is None else
                              "%s with deadline %d" % (view["status"], view["deadline"])))
        if entry.type == "DEPOSIT" and result.ok and not result.duplicate:
            deposits += int(entry.data["amount"])
            expected[entry.data["user"]] += int(entry.data["amount"])
        for event in result.events:
            if event.get("type") == "SETTLED" and first_time:
                aid = str(event["auction_id"])
                settled[aid] += 1
                expected[event["winner"]] -= int(event["price"])
                expected[event["seller"]] += int(event["price"])
    for aid, count in settled.items():
        if count > 1:
            report.add(4, "auction %s was settled %d times" % (aid, count))
    for auction in state.list_auctions():
        if auction["status"] == "settled" and settled[auction["id"]] != 1:
            report.add(4, "auction %s is settled but charged %d times"
                       % (auction["id"], settled[auction["id"]]))
        if auction["status"] == "settled" and not auction.get("outcome"):
            report.add(3, "auction %s settled without an outcome" % auction["id"])
        if auction["status"] == "unsold" and auction.get("outcome"):
            report.add(3, "auction %s is unsold but has an outcome" % auction["id"])
    users = set(expected) | set(state.to_dict().get("balances", {}))
    for user in sorted(users):
        if state.balance(user) != expected[user]:
            report.add(4, "balance of %s is %d, expected %d from deposits and settlements"
                       % (user, state.balance(user), expected[user]))
    total = sum(state.balance(u) for u in users)
    if total != deposits:
        report.add(4, "money not conserved: balances sum to %d but deposits are %d"
                   % (total, deposits))
    report.stats.update(auctions=len(state.list_auctions()), deposits=deposits,
                        settled=sum(settled.values()), final_digest=state.digest())


def _prefix_digests(entries: Sequence[LogEntry], lengths: set[int],
                    state_factory: Callable[[], AuctionState]) -> dict[int, str]:
    """State digest of the canonical log at each requested prefix length."""
    wanted = sorted(lengths)
    out: dict[int, str] = {}
    state = state_factory()
    if 0 in wanted:
        out[0] = state.digest()
    for entry in entries:
        state.apply(entry)
        if entry.index in lengths:
            out[entry.index] = state.digest()
    return out


def _digest_of(entries: Sequence[LogEntry], state_factory: Callable[[], AuctionState]) -> str:
    state = state_factory()
    for entry in entries:
        state.apply(entry)
    return state.digest()
