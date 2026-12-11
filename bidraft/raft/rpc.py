"""Builders for the four Raft wire messages (docs/CONTRACTS.md section 4, plan Section 7).

Flow: ``RaftNode`` builds every outgoing message here so the dict shape lives in one place:
REQUEST_VOTE / VOTE (elections and pre-votes) and APPEND_ENTRIES / APPEND_REPLY (replication and
heartbeats). All messages carry ``type``, ``from`` and ``req_id``; replies also carry ``reply_to``
(the request's ``req_id``), as required by the wire-format convention. The transport layer adds
nothing to them, so the same dicts travel unchanged over the simulator and over TCP.
"""
from __future__ import annotations

from typing import Any

REQUEST_VOTE = "REQUEST_VOTE"
VOTE = "VOTE"
APPEND_ENTRIES = "APPEND_ENTRIES"
APPEND_REPLY = "APPEND_REPLY"

RAFT_TYPES = frozenset({REQUEST_VOTE, VOTE, APPEND_ENTRIES, APPEND_REPLY})


def request_vote(
    sender: str, req_id: str, term: int, last_log_index: int, last_log_term: int, prevote: bool,
    clock_ms: int | None = None,
) -> dict[str, Any]:
    """REQUEST_VOTE; with ``prevote`` true it is the D26 pre-vote probe (term = current + 1).
    ``clock_ms`` is the candidate's clock, checked against the voter's (D35, clock bound)."""
    msg: dict[str, Any] = {
        "type": REQUEST_VOTE, "from": sender, "req_id": req_id, "term": term,
        "candidate_id": sender, "last_log_index": last_log_index,
        "last_log_term": last_log_term, "prevote": prevote,
    }
    if clock_ms is not None:
        msg["clock_ms"] = clock_ms
    return msg


def vote(
    sender: str, req_id: str, reply_to: str | None, term: int, granted: bool, prevote: bool
) -> dict[str, Any]:
    """VOTE reply. For a granted pre-vote ``term`` echoes the probed term, not ours."""
    return {
        "type": VOTE, "from": sender, "req_id": req_id, "reply_to": reply_to,
        "term": term, "granted": granted, "prevote": prevote,
    }


def append_entries(
    sender: str, req_id: str, term: int, prev_log_index: int, prev_log_term: int,
    entries: list[dict[str, Any]], leader_commit: int, sent_ms: int,
) -> dict[str, Any]:
    """APPEND_ENTRIES; an empty ``entries`` list is the heartbeat."""
    return {
        "type": APPEND_ENTRIES, "from": sender, "req_id": req_id, "term": term,
        "leader_id": sender, "prev_log_index": prev_log_index, "prev_log_term": prev_log_term,
        "entries": entries, "leader_commit": leader_commit, "sent_ms": sent_ms,
    }


def append_reply(
    sender: str, req_id: str, reply_to: str | None, term: int, success: bool,
    match_index: int, conflict_index: int, load: float, echo_ms: int,
    clock_ms: int | None = None,
) -> dict[str, Any]:
    """APPEND_REPLY; ``conflict_index`` lets the leader skip a whole conflicting term at once.
    ``clock_ms`` is the follower's clock; with ``echo_ms`` the leader estimates the offset
    between the two clocks (Cristian's method; D35, clock bound)."""
    msg: dict[str, Any] = {
        "type": APPEND_REPLY, "from": sender, "req_id": req_id, "reply_to": reply_to,
        "term": term, "success": success, "match_index": match_index,
        "conflict_index": conflict_index, "load": load, "echo_ms": echo_ms,
    }
    if clock_ms is not None:
        msg["clock_ms"] = clock_ms
    return msg
