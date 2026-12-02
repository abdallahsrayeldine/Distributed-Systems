"""NodeLog: append-only JSON-lines event log of one node, plus a reader (contract section 6).

Role: the single place where a node records what happened (role changes, elections, commits,
injected faults, connection changes). The checker, the dashboard (LOG_TAIL) and the report
read these files.

Where it sits in the flow: `node.py` creates one NodeLog per node and passes `log.log` as the
`logger` callable to the transport and fault layer (signature `logger(event, **fields)`).
The `context` callable supplies the node's current `term` and `role` so that callers do not
have to repeat them on every line.

Each line is flushed as it is written: after a crash (the demo kills nodes) the log still
holds everything up to the last event, and a partly written last line is skipped by
`read_events`.
"""
from __future__ import annotations

import json
import os
import time
from collections.abc import Callable, Iterator
from typing import Any, TextIO

Context = Callable[[], dict[str, Any]]

# Keys written by NodeLog itself. `term` and `role` may be overridden per call (a vote
# handler knows the term it is voting in before the node's own term has been updated);
# `ts`, `node` and `event` may not, so a caller field with that name is renamed.
_RESERVED = ("ts", "node", "event")
_BASE_KEYS = ("ts", "node", "term", "role", "event")


def _wall_clock_ms() -> int:
    """Default clock: wall-clock milliseconds since the epoch (comparable across nodes)."""
    return int(time.time() * 1000)


class NodeLog:
    """Thread-light JSON-lines logger bound to one file and one node id."""

    def __init__(
        self,
        path: str | os.PathLike[str],
        node_id: str,
        context: Context | None = None,
        clock: Callable[[], int] = _wall_clock_ms,
    ) -> None:
        """Open `path` for appending (parent folders are created).

        `context()` should return a dict with `term` and `role`; missing values are logged as
        null. `clock()` returns integer milliseconds and is injectable for tests.
        """
        self.path = os.fspath(path)
        self.node_id = node_id
        self._context = context
        self._clock = clock
        parent = os.path.dirname(self.path)
        if parent:
            os.makedirs(parent, exist_ok=True)
        # Line buffered text file; we also flush explicitly so intent is visible.
        self._fh: TextIO | None = open(self.path, "a", encoding="utf-8", buffering=1)
        if self._ends_mid_line(self.path):
            # The previous process died mid-write (kill -9): terminate the fragment so that
            # our first line is not glued onto it and lost together with it.
            self._fh.write("\n")

    @staticmethod
    def _ends_mid_line(path: str) -> bool:
        """True when the existing file is non-empty and its last byte is not a newline."""
        try:
            with open(path, "rb") as fh:
                fh.seek(0, os.SEEK_END)
                if fh.tell() == 0:
                    return False
                fh.seek(-1, os.SEEK_END)
                return fh.read(1) != b"\n"
        except OSError:
            return False

    def log(self, event: str, /, **fields: Any) -> None:
        """Append one line: ts, node, term, role, event, then the extra fields.

        Never raises for bad input: unserialisable values are stored via `str()`, and logging
        after `close()` is a no-op, because a logging failure must not take a node down.
        """
        if self._fh is None:
            return
        ctx: dict[str, Any] = {}
        if self._context is not None:
            try:
                ctx = dict(self._context())
            except Exception:  # context belongs to the caller; never let it break logging
                ctx = {}
        record: dict[str, Any] = {
            "ts": self._clock(),
            "node": self.node_id,
            "term": ctx.get("term"),
            "role": ctx.get("role"),
            "event": event,
        }
        for key, value in fields.items():
            if key in _RESERVED:
                key = "x_" + key
            record[key] = value
        try:
            line = json.dumps(record, default=str, separators=(",", ":"))
        except (TypeError, ValueError, RecursionError):
            # Non-string dict keys or circular references: keep the event, stringify the fields.
            record = {k: (v if k in _BASE_KEYS else repr(v)) for k, v in record.items()}
            line = json.dumps(record, default=str, separators=(",", ":"))
        try:
            self._fh.write(line + "\n")
            self._fh.flush()
        except (OSError, ValueError):  # disk full / closed handle: drop the line, keep the node
            pass

    def close(self) -> None:
        """Flush and close the file; later `log` calls are ignored."""
        if self._fh is not None:
            fh, self._fh = self._fh, None
            try:
                fh.flush()
                fh.close()
            except (OSError, ValueError):  # same rule as log(): never take the node down
                pass

    def __enter__(self) -> NodeLog:
        """Context manager support: returns self."""
        return self

    def __exit__(self, *exc: object) -> None:
        """Close on leaving the `with` block."""
        self.close()


def read_events(path: str | os.PathLike[str], event: str | None = None) -> Iterator[dict[str, Any]]:
    """Yield the events of a NodeLog file in order, optionally only those named `event`.

    Blank lines and lines that are not a JSON object (for example the partial last line of a
    node that was killed mid-write) are skipped. A missing file raises FileNotFoundError.
    """
    with open(path, encoding="utf-8") as fh:
        for raw in fh:
            raw = raw.strip()
            if not raw:
                continue
            try:
                obj = json.loads(raw)
            except ValueError:
                continue
            if not isinstance(obj, dict):
                continue
            if event is None or obj.get("event") == event:
                yield obj
