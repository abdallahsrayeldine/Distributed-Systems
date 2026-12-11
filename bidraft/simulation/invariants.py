"""Safety-invariant checkers for simulated Raft clusters (Raft paper Figure 3 and section 5.4).

Flow: ``SimCluster`` feeds this checker from three hooks (a node became leader, a node applied an
entry, a storage is about to truncate) plus periodic whole-cluster sweeps. The first violation
raises ``InvariantViolation`` at the exact simulated moment it happens, so the failing seed and
time replay deterministically. Checked properties:

* **Election safety**: at most one leader per term.
* **Log matching**: if two logs hold an entry with the same index and term, the logs are identical
  up to that index.
* **Committed entries are never lost or changed**: every entry that any node has committed stays
  byte-identical on every node that holds that index, is never truncated, is present in the log
  of every later leader (Leader Completeness) and is stored on a majority of voters (of the
  voter set in force at that index or of a later one, since a membership change, S28, can move
  the counting to the new set before the entry is spread further).
* **State-machine safety**: the same index is applied everywhere with the same entry, in order
  per node, and the state of a node equals the replay of the committed prefix.
"""
from __future__ import annotations

from collections.abc import Callable

from bidraft.entries import LogEntry
from bidraft.raft.node import CONFIG
from bidraft.simulation.kv import KVState


class InvariantViolation(AssertionError):
    """A Raft safety property was broken; the message names the invariant, seed and time."""


class InvariantChecker:
    """Accumulates what the cluster has committed/applied and asserts the safety properties."""

    def __init__(self, voters: list[str], context: Callable[[], str]) -> None:
        """``context()`` returns a string (seed, time) appended to every violation message."""
        self.voters = list(voters)
        self._context = context
        self.leader_of_term: dict[int, str] = {}
        self.committed: dict[int, LogEntry] = {}
        self.applied: dict[int, LogEntry] = {}
        self._checked: dict[str, int] = {}
        self._next_apply: dict[str, int] = {}
        self._last_commit: dict[str, int] = {}

    def fail(self, invariant: str, detail: str) -> None:
        """Raise ``InvariantViolation`` for ``invariant``."""
        raise InvariantViolation(f"[{invariant}] {detail} ({self._context()})")

    @property
    def quorum(self) -> int:
        """Majority of the voter set."""
        return len(self.voters) // 2 + 1

    # -- event hooks -------------------------------------------------------------------------
    def node_started(self, node_id: str) -> None:
        """A node (re)started: its applied sequence restarts from index 1 (full replay)."""
        self._checked[node_id] = 0
        self._next_apply[node_id] = 1
        self._last_commit[node_id] = 0

    def became_leader(self, node_id: str, term: int, log: Callable[[int], LogEntry | None]) -> None:
        """Election safety plus Leader Completeness for a new leader (5.4.3)."""
        other = self.leader_of_term.get(term)
        if other is not None:
            self.fail("election-safety", f"two leaders in term {term}: {other} and {node_id}")
        self.leader_of_term[term] = node_id
        for idx, entry in self.committed.items():
            if log(idx) != entry:
                self.fail("leader-completeness",
                          f"leader {node_id} (term {term}) lacks committed entry {idx}: "
                          f"{log(idx)!r} != {entry!r}")

    def observe_commit(
        self, node_id: str, commit_index: int, log: Callable[[int], LogEntry | None]
    ) -> None:
        """Record newly committed entries of a node and compare with what others committed."""
        if commit_index < self._last_commit.get(node_id, 0):
            self.fail("commit-monotone", f"{node_id} commit index went back to {commit_index}")
        self._last_commit[node_id] = commit_index
        start = self._checked.get(node_id, 0)
        for idx in range(start + 1, commit_index + 1):
            entry = log(idx)
            if entry is None:
                self.fail("committed-present",
                          f"{node_id} commit {commit_index} but no entry {idx}")
            known = self.committed.get(idx)
            if known is None:
                assert entry is not None
                self.committed[idx] = entry
            elif known != entry:
                self.fail("committed-identical",
                          f"{node_id} committed {entry!r} at {idx} but {known!r} was committed")
        self._checked[node_id] = max(start, commit_index)

    def applied_entry(self, node_id: str, entry: LogEntry) -> None:
        """State-machine safety: in-order per node, identical for an index across nodes."""
        expected = self._next_apply.get(node_id, 1)
        if entry.index != expected:
            self.fail("apply-order", f"{node_id} applied index {entry.index}, expected {expected}")
        self._next_apply[node_id] = expected + 1
        known = self.applied.get(entry.index)
        if known is None:
            self.applied[entry.index] = entry
        elif known != entry:
            self.fail("state-machine-safety",
                      f"index {entry.index} applied as {entry!r} on {node_id} "
                      f"but {known!r} elsewhere")
        committed = self.committed.get(entry.index)
        if committed is not None and committed != entry:
            self.fail("state-machine-safety", f"{node_id} applied uncommitted {entry!r}")

    def persisted(
        self, node_id: str, memory: tuple[int, str | None, int], stored: tuple[int, str | None, int]
    ) -> None:
        """Figure 2: term, vote and log length held in memory equal what is already durable.

        Called after every event a node handled, i.e. just after it may have sent a message, so a
        node that replies before persisting is caught at once.
        """
        if memory != stored:
            self.fail("persist-before-send",
                      f"{node_id} memory (term, vote, log length)={memory} "
                      f"but storage has {stored}")

    def truncating(self, node_id: str, removed: list[LogEntry]) -> None:
        """A storage is about to drop entries: none of them may be a committed entry."""
        for e in removed:
            if self.committed.get(e.index) == e:
                self.fail("committed-never-lost", f"{node_id} truncates committed entry {e!r}")

    # -- sweeps ------------------------------------------------------------------------------
    def check_logs(self, logs: dict[str, list[LogEntry]]) -> None:
        """Log matching and committed-entry preservation over node logs (live or stored)."""
        ids = sorted(logs)
        for i, a in enumerate(ids):
            for b in ids[i + 1:]:
                self._log_matching(a, logs[a], b, logs[b])
        committed_configs = [(0, list(self.voters))] + [
            (i, list(e.data["voters"])) for i, e in sorted(self.committed.items())
            if e.type == CONFIG]
        log_configs = {n: [(e.index, list(e.data["voters"])) for e in lg if e.type == CONFIG]
                       for n, lg in logs.items()}
        for idx, entry in self.committed.items():
            conflicting = [n for n, lg in logs.items() if len(lg) >= idx and lg[idx - 1] != entry
                           and idx <= self._checked.get(n, 0)]
            if conflicting:
                self.fail("committed-identical", f"{conflicting} hold another entry at {idx}")
            options = self._voter_sets(idx, entry, logs, committed_configs, log_configs)
            if not options:
                continue
            best: list[str] = []
            for voters in options:
                holders = [v for v in voters if len(logs[v]) >= idx and logs[v][idx - 1] == entry]
                if len(holders) >= len(voters) // 2 + 1:
                    break
                best = holders
            else:
                self.fail("committed-never-lost",
                          f"committed entry {idx} stored on only {best} (voter sets {options})")

    @staticmethod
    def _voter_sets(idx: int, entry: LogEntry, logs: dict[str, list[LogEntry]],
                    committed_configs: list[tuple[int, list[str]]],
                    log_configs: dict[str, list[tuple[int, list[str]]]]) -> list[list[str]]:
        """Voter sets a leader may have counted ``entry`` (index ``idx``) with: the committed set
        in force at ``idx``, and any later CONFIG in a log that holds ``entry`` (a leader counts
        with its newest CONFIG, committed or not, S28). Only sets whose members all have logs."""
        in_force = [v for at, v in committed_configs if at <= idx][-1]
        later = [v for n, cfgs in log_configs.items()
                 if len(logs[n]) >= idx and logs[n][idx - 1] == entry
                 for at, v in cfgs if at > idx]
        return [v for v in [in_force, *later] if all(m in logs for m in v)]

    def _log_matching(self, a: str, la: list[LogEntry], b: str, lb: list[LogEntry]) -> None:
        """If both logs have the same term at an index, everything before it must be equal."""
        for i in range(min(len(la), len(lb)) - 1, -1, -1):
            if la[i].term == lb[i].term:
                if la[: i + 1] != lb[: i + 1]:
                    self.fail("log-matching",
                              f"{a} and {b} agree on term at index {i + 1} but logs differ")
                return

    def check_state(self, states: dict[str, KVState]) -> None:
        """Every node's state machine equals the replay of the committed prefix it applied."""
        cache: dict[int, str] = {}
        for node_id, kv in states.items():
            n = kv.applied
            if n == 0:
                continue
            if n not in cache:
                ref = KVState()
                for idx in range(1, n + 1):
                    entry = self.committed.get(idx)
                    if entry is None:
                        self.fail("state-machine-safety",
                                  f"{node_id} applied {n} entries but {idx} is not committed")
                    assert entry is not None
                    ref.apply(entry)
                cache[n] = ref.digest()
            if kv.digest() != cache[n]:
                self.fail("state-machine-safety", f"{node_id} state differs from replay at {n}")
