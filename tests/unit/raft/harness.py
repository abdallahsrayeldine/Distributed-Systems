"""Helpers to drive a single ``RaftNode`` by hand in unit tests (no network, no other nodes).

The node under test sends into an outbox list; tests inject messages with ``receive`` and craft
the replies other nodes would send, so each rule can be checked in isolation.
"""
from __future__ import annotations

import random
from typing import Any

from bidraft.entries import LogEntry
from bidraft.raft import rpc
from bidraft.raft.node import RaftConfig, RaftNode
from bidraft.raft.storage import MemoryStorage

VOTERS3 = ["n1", "n2", "n3"]


class Rig:
    """A node plus its outbox, applied list and storage."""

    def __init__(self, node_id: str = "n1", voters: list[str] | None = None,
                 storage: MemoryStorage | None = None, seed: int = 1,
                 config: RaftConfig | None = None, learner: bool = False,
                 learners: tuple[str, ...] = (), now: int = 0) -> None:
        """Build and start a node at time ``now``."""
        self.voters = voters if voters is not None else list(VOTERS3)
        self.storage = storage if storage is not None else MemoryStorage()
        self.outbox: list[tuple[str, dict[str, Any]]] = []
        self.applied: list[LogEntry] = []
        self.node = RaftNode(
            node_id, self.voters, self.storage,
            send=lambda dst, msg: self.outbox.append((dst, msg)),
            apply=lambda e: self.applied.append(e),
            rng=random.Random(seed), config=config, learner=learner, learners=learners,
        )
        self.node.start(now)

    def take(self, kind: str | None = None) -> list[tuple[str, dict[str, Any]]]:
        """Drain the outbox (optionally only messages of one type)."""
        out = [(d, m) for d, m in self.outbox if kind is None or m["type"] == kind]
        self.outbox = [(d, m) for d, m in self.outbox if not (kind is None or m["type"] == kind)]
        return out

    def elect(self, now: int = 0) -> int:
        """Make the node leader by granting pre-votes and votes from every other voter."""
        n = self.node
        n.campaign(now)
        for dst, m in self.take(rpc.REQUEST_VOTE):
            n.receive(dst, rpc.vote(dst, "x", m["req_id"], m["term"], True, True), now)
        for dst, m in self.take(rpc.REQUEST_VOTE):
            n.receive(dst, rpc.vote(dst, "x", m["req_id"], m["term"], True, False), now)
        assert n.role.value == "LEADER"
        return n.term


def entry(index: int, term: int, ts: int = 0, type: str = "SET") -> LogEntry:
    """Entry factory."""
    return LogEntry(index, term, type, ts, f"r{index}-{term}", {"key": "k", "value": index})


def append_msg(term: int, prev: int, prev_term: int, entries: list[LogEntry], commit: int = 0,
               leader: str = "n2", sent: int = 7) -> dict[str, Any]:
    """An APPEND_ENTRIES message as the leader would build it."""
    return rpc.append_entries(leader, "ae", term, prev, prev_term,
                              [e.to_dict() for e in entries], commit, sent)


def vote_req(cand: str, term: int, last_index: int = 0, last_term: int = 0,
             prevote: bool = False) -> dict[str, Any]:
    """A REQUEST_VOTE message."""
    return rpc.request_vote(cand, "rv", term, last_index, last_term, prevote)
