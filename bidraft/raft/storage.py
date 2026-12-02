"""Durable Raft state: the ``Storage`` protocol, ``MemoryStorage`` and ``FileStorage``.

Flow: ``RaftNode`` calls ``save_meta`` / ``append`` / ``truncate_from`` *before* it replies to or
sends a message that depends on the change (Raft paper Figure 2: currentTerm, votedFor and log[]
are persistent state; a vote must survive a crash or a node could vote twice in one term).

* ``MemoryStorage`` survives a *simulated* crash (the simulator keeps the object and builds a new
  ``RaftNode`` on it).
* ``FileStorage`` is the on-disk format of docs/IMPLEMENTATION_PLAN.md section 3:
  ``meta.json`` (temp file + fsync + atomic rename) and ``log.jsonl`` (append + fsync; truncation
  rewrites through a temp file; a torn last line left by a crash is tolerated on load).
"""
from __future__ import annotations

import json
import os
from pathlib import Path
from typing import Protocol

from bidraft.entries import LogEntry


class Storage(Protocol):
    """Persistent state of one Raft node (contract section 4); every call is durable on return."""

    def load(self) -> tuple[int, str | None, list[LogEntry]]:
        """Return ``(term, voted_for, log)``; ``(0, None, [])`` for a fresh node."""
        ...

    def save_meta(self, term: int, voted_for: str | None) -> None:
        """Durably store the current term and the vote cast in it."""
        ...

    def append(self, entries: list[LogEntry]) -> None:
        """Durably append entries (indices contiguous with what is stored)."""
        ...

    def truncate_from(self, index: int) -> None:
        """Durably delete every entry with index >= ``index``."""
        ...


class MemoryStorage:
    """In-memory ``Storage``; the object outlives a simulated node crash."""

    def __init__(self) -> None:
        """Create empty storage."""
        self._term = 0
        self._voted_for: str | None = None
        self._log: list[LogEntry] = []

    def load(self) -> tuple[int, str | None, list[LogEntry]]:
        """Return a copy of the stored state."""
        return self._term, self._voted_for, list(self._log)

    def save_meta(self, term: int, voted_for: str | None) -> None:
        """Remember term and vote."""
        self._term = term
        self._voted_for = voted_for

    def append(self, entries: list[LogEntry]) -> None:
        """Append entries, checking contiguity like the file implementation does."""
        for e in entries:
            if e.index != len(self._log) + 1:
                raise ValueError(f"non-contiguous append: {e.index} after {len(self._log)}")
            self._log.append(e)

    def truncate_from(self, index: int) -> None:
        """Drop entries with index >= ``index``."""
        del self._log[max(index - 1, 0):]


def _fsync_dir(path: Path) -> None:
    """fsync a directory so a rename inside it is durable (POSIX); a no-op where unsupported."""
    try:
        fd = os.open(str(path), os.O_RDONLY)
    except OSError:  # Windows cannot open directories this way
        return
    try:
        os.fsync(fd)
    except OSError:
        pass
    finally:
        os.close(fd)


class FileStorage:
    """``Storage`` on disk under one directory (``data/<node-id>/``)."""

    META = "meta.json"
    LOG = "log.jsonl"

    def __init__(self, directory: str | os.PathLike[str]) -> None:
        """Use (and create) ``directory``; nothing is read until ``load``."""
        self.dir = Path(directory)
        self.dir.mkdir(parents=True, exist_ok=True)
        self._meta_path = self.dir / self.META
        self._log_path = self.dir / self.LOG
        self._next_index: int | None = None  # index the next appended entry must have

    # -- helpers -----------------------------------------------------------------------------
    def _atomic_write(self, path: Path, data: bytes) -> None:
        """Write ``data`` to ``path`` via temp file + fsync + atomic rename (never half a file)."""
        tmp = path.with_name(path.name + ".tmp")
        with open(tmp, "wb") as f:
            f.write(data)
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp, path)
        _fsync_dir(self.dir)

    @staticmethod
    def _encode(entries: list[LogEntry]) -> bytes:
        """Serialise entries as JSON lines; binary mode keeps newlines as plain ``\\n``."""
        return b"".join(
            json.dumps(e.to_dict(), separators=(",", ":"), sort_keys=True).encode("utf-8") + b"\n"
            for e in entries
        )

    def _read_log(self) -> tuple[list[LogEntry], bool]:
        """Parse log.jsonl; returns ``(entries, clean)``.

        ``clean`` is False when the tail was torn (partial last line, or valid last line without
        its newline). Corruption anywhere but the last line is a real error and raises.
        """
        if not self._log_path.exists():
            return [], True
        raw = self._log_path.read_bytes()
        if not raw:
            return [], True
        lines = raw.split(b"\n")
        clean = lines[-1] == b""  # file ends with newline
        if clean:
            lines.pop()
        entries: list[LogEntry] = []
        for pos, line in enumerate(lines):
            is_last = pos == len(lines) - 1
            try:
                entry = LogEntry.from_dict(json.loads(line.decode("utf-8")))
            except (ValueError, KeyError, TypeError):
                if is_last:
                    clean = False  # torn write from a crash during append: drop it
                    break
                raise ValueError(f"corrupt log line {pos + 1} in {self._log_path}") from None
            if entry.index != len(entries) + 1:
                raise ValueError(f"log index gap at line {pos + 1} in {self._log_path}")
            entries.append(entry)
        return entries, clean

    # -- Storage protocol --------------------------------------------------------------------
    def load(self) -> tuple[int, str | None, list[LogEntry]]:
        """Read meta and log; repairs a torn tail so later appends start on a clean line."""
        term, voted_for = 0, None
        if self._meta_path.exists():
            meta = json.loads(self._meta_path.read_text(encoding="utf-8"))
            term, voted_for = int(meta["term"]), meta["voted_for"]
        entries, clean = self._read_log()
        if not clean:
            self._atomic_write(self._log_path, self._encode(entries))
        self._next_index = len(entries) + 1
        return term, voted_for, entries

    def save_meta(self, term: int, voted_for: str | None) -> None:
        """Atomically replace meta.json (Raft Figure 2: persist before replying)."""
        body = json.dumps({"term": term, "voted_for": voted_for}, sort_keys=True)
        self._atomic_write(self._meta_path, body.encode("utf-8"))

    def append(self, entries: list[LogEntry]) -> None:
        """Append lines and fsync before returning (an ack must imply durability)."""
        if not entries:
            return
        if self._next_index is None:  # append before load(): derive from what is on disk
            self._next_index = len(self._read_log()[0]) + 1
        for e in entries:
            if e.index != self._next_index:
                raise ValueError(f"non-contiguous append: {e.index}, expected {self._next_index}")
            self._next_index += 1
        with open(self._log_path, "ab") as f:
            f.write(self._encode(entries))
            f.flush()
            os.fsync(f.fileno())
        _fsync_dir(self.dir)

    def truncate_from(self, index: int) -> None:
        """Remove entries >= ``index`` by rewriting the file through a temp file."""
        entries, _ = self._read_log()
        kept = entries[:max(index - 1, 0)]
        self._atomic_write(self._log_path, self._encode(kept))
        self._next_index = len(kept) + 1
