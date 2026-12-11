"""Client sessions: exactly-once writes with bounded memory (Raft thesis 6.3; D35, ISSUE-427).

A client request id of the form ``<client>#<seq>`` belongs to a *session*. ``client`` is chosen once
per client process (the user name plus a random part, see `bidraft.cli.client`), and ``seq`` counts
that client's writes from 1. Per session the replicated state keeps the answers the client may still
ask for again:

* A write may carry ``acked``: the lowest sequence number the client is still waiting for. Answers
  below it are dropped, and a later entry with such a number is refused ``STALE_REQUEST`` (the
  client already has that answer, so this can only be an old copy of a retry).
* A session that has been idle for ``SESSION_TTL_MS`` of log time (``entry.ts``) is forgotten.
  A resend that arrives after its session was forgotten would be applied again. Clients stop
  resending after their deadline (15 s by default), far below the TTL (24 h).

Every rule reads only the entry and the state, so all replicas agree. Ids without ``#`` (the
leader's ``close:``/``settle:`` ids, older clients, logs written before sessions) keep the plain
request table of V09.
"""
from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

from bidraft.state_machine.results import Result

SESSION_TTL_MS = 24 * 3600 * 1000
SEPARATOR = "#"


def parse(req_id: str) -> tuple[str, int] | None:
    """``(client, seq)`` for a session id ``<client>#<seq>`` with seq >= 1, else None."""
    client, sep, seq = req_id.rpartition(SEPARATOR)
    if not sep or not client or not seq.isascii() or not seq.isdigit() or len(seq) > 18:
        return None
    number = int(seq)
    return (client, number) if number >= 1 else None


def make_id(client: str, seq: int) -> str:
    """The request id for write number ``seq`` of ``client``."""
    return "%s%s%d" % (client, SEPARATOR, seq)


@dataclass
class Session:
    """What the state remembers about one client."""

    low: int = 1                  # answers below this were acknowledged and dropped
    last_ts: int = 0              # log time of the session's last entry
    answers: dict[int, Result] = field(default_factory=dict)

    def acknowledge(self, acked: Any, seq: int) -> None:
        """Drop answers below ``acked`` (never the answer to ``seq`` itself)."""
        if isinstance(acked, bool) or not isinstance(acked, int):
            return
        acked = min(acked, seq)
        if acked <= self.low:
            return
        for number in [n for n in self.answers if n < acked]:
            del self.answers[number]
        self.low = acked

    def to_dict(self) -> dict[str, Any]:
        """Plain JSON data for the canonical state dump."""
        return {"low": self.low, "last_ts": self.last_ts,
                "answers": {str(n): r.to_dict() for n, r in self.answers.items()}}
