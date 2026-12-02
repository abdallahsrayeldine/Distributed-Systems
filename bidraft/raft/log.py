"""In-memory Raft log with 1-based indexing (docs/CONTRACTS.md section 4).

Flow: ``RaftNode`` keeps its log in a ``RaftLog``. Every mutation is mirrored to the injected
``Storage`` by the node *before* any message that depends on it is sent (Raft paper Figure 2,
"persistent state"). This class itself does no I/O, so it is trivially unit-testable.
"""
from __future__ import annotations

from collections.abc import Iterable

from bidraft.entries import LogEntry


class RaftLog:
    """A list of ``LogEntry`` where entry ``i`` lives at position ``i - 1``.

    Index 0 is the virtual entry before the log (term 0) used as ``prev_log_index`` of the very
    first entry, as in the Raft paper.
    """

    def __init__(self, entries: Iterable[LogEntry] = ()) -> None:
        """Build a log from stored entries; indices must be exactly 1, 2, 3, ..."""
        self._entries: list[LogEntry] = []
        for e in entries:
            self.append(e)

    def __len__(self) -> int:
        """Number of entries (equals ``last_index``)."""
        return len(self._entries)

    @property
    def last_index(self) -> int:
        """Index of the last entry, 0 for an empty log."""
        return len(self._entries)

    @property
    def last_term(self) -> int:
        """Term of the last entry, 0 for an empty log."""
        return self._entries[-1].term if self._entries else 0

    @property
    def last_ts(self) -> int:
        """Timestamp of the last entry, 0 for an empty log (keeps ``ts`` monotone, D25)."""
        return self._entries[-1].ts if self._entries else 0

    def entry(self, index: int) -> LogEntry | None:
        """Entry at ``index`` or ``None`` when out of range."""
        if 1 <= index <= len(self._entries):
            return self._entries[index - 1]
        return None

    def term_at(self, index: int) -> int | None:
        """Term of the entry at ``index``; 0 for index 0; ``None`` when beyond the log."""
        if index == 0:
            return 0
        e = self.entry(index)
        return e.term if e is not None else None

    def append(self, entry: LogEntry) -> None:
        """Append one entry; its index must be ``last_index + 1`` (contiguity invariant)."""
        if entry.index != len(self._entries) + 1:
            raise ValueError(f"non-contiguous append: got index {entry.index}, "
                             f"expected {len(self._entries) + 1}")
        self._entries.append(entry)

    def truncate_from(self, index: int) -> int:
        """Delete entries with index >= ``index``; returns how many were removed."""
        if index < 1:
            raise ValueError("cannot truncate from index < 1")
        removed = max(0, len(self._entries) - (index - 1))
        del self._entries[index - 1:]
        return removed

    def entries_from(self, index: int, n: int) -> list[LogEntry]:
        """Up to ``n`` entries starting at ``index`` (empty when ``index`` is past the end)."""
        if index < 1:
            index = 1
        return self._entries[index - 1:index - 1 + n]

    def first_index_of_term(self, term: int, upto: int) -> int:
        """Smallest index <= ``upto`` of the contiguous run of ``term`` ending at ``upto``.

        Used by a follower to build ``conflict_index`` for fast backtracking: the leader can skip
        the whole conflicting term in one round trip instead of one entry at a time.
        """
        i = upto
        while i > 1 and self._entries[i - 2].term == term:
            i -= 1
        return i

    def is_up_to_date(self, last_log_index: int, last_log_term: int) -> bool:
        """Raft 5.4.1: is a candidate's log at least as up to date as ours?

        Later last term wins; equal last terms: the longer (or equal) log wins.
        """
        if last_log_term != self.last_term:
            return last_log_term > self.last_term
        return last_log_index >= self.last_index
