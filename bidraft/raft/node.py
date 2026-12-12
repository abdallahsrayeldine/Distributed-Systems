"""The Raft consensus node (docs/CONTRACTS.md section 4, plan Section 5.1).

Flow: a driver (the simulator in tests, the asyncio node in production) calls ``tick(now_ms)``
regularly and ``receive(src, msg, now_ms)`` for every incoming Raft message; the node answers
through the injected ``send`` callback and hands every committed entry, in order and exactly once,
to the injected ``apply`` callback. The node is *clock-free*: ``now_ms`` is always an argument, so
identical code runs on virtual time and on real time. It never touches sockets, threads or files;
durability goes through the injected ``Storage``.

Implemented on top of the Raft paper (Ongaro & Ousterhout, "In Search of an Understandable
Consensus Algorithm"):

* leader election with randomised timeouts drawn from the injected ``rng`` (5.2);
* **pre-vote** (decision D26, Ongaro's thesis 9.6) so a partitioned node cannot inflate terms and
  depose a healthy leader when it reconnects, together with the "leader stickiness" rule of the
  thesis (4.2.3): a server that heard from a leader within the minimum election timeout refuses
  to vote;
* **check-quorum** (D16): a leader that has not heard from a majority of voters within
  ``election_timeout_max_ms`` steps down, so a minority-side leader stops accepting bids;
* log replication with ``conflict_index`` fast backtracking (5.3);
* commit only of current-term entries by counting replicas (5.4.2), with a NOOP appended on
  election so older entries become committed quickly;
* a monotone ``ts`` on every entry (D25);
* **learners**: non-voting edge nodes that only receive APPEND_ENTRIES; they never campaign and
  never count towards a quorum;
* **single-server membership change** (D35, S28; thesis 4.1): a ``CONFIG`` entry holds the whole
  voter set and takes effect when it is appended, committed or not; the voter set is the latest
  ``CONFIG`` in the log (else the start-up set) and falls back when such an entry is truncated. A
  leader accepts one change at a time, only after the NOOP of its term is committed (the published
  fix to single-server changes, Ongaro 2015), never while an earlier change is uncommitted, and
  never one that removes itself. A node outside the voter set behaves as a learner; a learner
  still answers vote requests, so a just-added voter that has not yet stored its ``CONFIG`` can
  help elect a leader (RPCs are handled without consulting one's own configuration).

Persistence rule (Figure 2): term, vote and log are written to ``Storage`` *before* the message
that depends on them is sent.
"""
from __future__ import annotations

import random
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from enum import Enum
from typing import Any

from bidraft.entries import LogEntry
from bidraft.raft import rpc
from bidraft.raft.log import RaftLog
from bidraft.raft.storage import Storage

__all__ = ["CONFIG", "RaftConfig", "RaftNode", "Role", "Storage"]

#: Entry type of a membership change (D35, S28): ``data = {"voters": [sorted ids]}``.
CONFIG = "CONFIG"
#: Answers of ``propose_config``.
CONFIG_OK = "OK"


class Role(str, Enum):
    """Role of a node; LEARNER is the edge node that replicates but never votes."""

    FOLLOWER = "FOLLOWER"
    CANDIDATE = "CANDIDATE"
    LEADER = "LEADER"
    LEARNER = "LEARNER"


@dataclass
class RaftConfig:
    """Tunable timing and batching values (docs/SPECS.md, Raft section)."""

    heartbeat_ms: int = 100
    election_timeout_min_ms: int = 500
    election_timeout_max_ms: int = 1000
    max_entries_per_append: int = 64
    #: Clock bound (D35, S21): a voter refuses a candidate whose clock differs from its own by
    #: more than this, and a leader steps down when it cannot count a majority of voters within
    #: it. 0 switches the bound off.
    max_clock_skew_ms: int = 1000
    #: Edges pull (D35, S26): False = the leader no longer sends APPEND_ENTRIES to learners;
    #: they fetch committed entries from a voter (`committed_entries`, `install_committed`).
    #: The Raft core keeps push as its default; the node process turns it off.
    push_to_learners: bool = True


_STAT_KEYS = (
    "ticks", "messages_sent", "messages_received", "prevotes_started", "prevotes_granted",
    "prevotes_denied", "elections_started", "votes_granted", "votes_denied", "leaders_elected",
    "step_downs", "check_quorum_step_downs", "clock_denials", "clock_step_downs", "proposals",
    "group_commits",
    "appends_sent", "appends_received",
    "appends_rejected", "entries_appended", "entries_truncated", "entries_applied",
    "commit_advances", "entries_installed", "config_changes",
)


class RaftNode:
    """One Raft participant: voter (follower/candidate/leader) or learner."""

    def __init__(
        self,
        node_id: str,
        voters: list[str],
        storage: Storage,
        send: Callable[[str, dict[str, Any]], None],
        apply: Callable[[LogEntry], Any],
        rng: random.Random,
        config: RaftConfig | None = None,
        learner: bool = False,
        learners: Sequence[str] = (),
    ) -> None:
        """Create a node; nothing is read or sent until ``start``.

        ``voters`` is the full voting set (it contains ``node_id`` unless this node is a
        learner). ``learners`` are the edge nodes the leader also replicates to.
        """
        cfg = config if config is not None else RaftConfig()
        if not 0 < cfg.heartbeat_ms < cfg.election_timeout_min_ms <= cfg.election_timeout_max_ms:
            raise ValueError("need 0 < heartbeat < election_timeout_min <= election_timeout_max")
        if cfg.max_clock_skew_ms < 0:
            raise ValueError("max_clock_skew_ms must be >= 0 (0 = off)")
        if learner and node_id in voters:
            raise ValueError("a learner must not be in the voter set")
        if not learner and node_id not in voters:
            raise ValueError("a voter must be in the voter set")
        self.node_id = node_id
        self.voters: list[str] = list(voters)
        self._base_voters: list[str] = list(voters)  # start-up set, before any CONFIG entry
        self._config_index = 0                       # index of the CONFIG in force (0: start-up)
        self._leaving: set[str] = set()   # leader: removed voters still sent the change entry
        #: Test switch only: False drops the "NOOP of this term committed" guard so the
        #: published counterexample can be reproduced. Never set it in production.
        self.require_term_commit_for_config = True
        self.is_learner = learner
        self._learners: set[str] = set(learners) - {node_id}
        self._storage = storage
        self._send_fn = send
        self._apply_fn = apply
        self._rng = rng
        self.config = cfg

        # Persistent state (Figure 2), restored by ``start``.
        self.term = 0
        self.voted_for: str | None = None
        self._log = RaftLog()

        # Volatile state.
        self.role = Role.LEARNER if learner else Role.FOLLOWER
        self.leader_id: str | None = None
        self.commit_index = 0
        self.last_applied = 0
        self._now = 0
        self._started = False
        self._applying = False
        self._seq = 0
        self._election_deadline = 0
        self._last_leader_contact: int | None = None
        self._prevoting = False
        self._prevote_term = 0
        self._prevotes: set[str] = set()
        self._votes: set[str] = set()
        # Leader-only state, rebuilt on every election.
        self._next_index: dict[str, int] = {}
        self._match_index: dict[str, int] = {}
        self._last_heard: dict[str, int] = {}
        self.peer_load: dict[str, float] = {}   # load each peer reported in its last reply
        self._last_sent: dict[str, int] = {}
        # peer clock minus ours and the estimate's error (half the round trip), from APPEND_REPLY
        self._clock_offset: dict[str, tuple[int, int]] = {}
        self._acked_seq: dict[str, int] = {}     # newest seq of our messages a peer answered

        self._listeners: list[Callable[[LogEntry, Any], None]] = []
        self.on_role_change: Callable[[Role, int], None] | None = None
        self.load_fn: Callable[[], float] = lambda: 0  # reported in APPEND_REPLY (autoscaler)
        self.stats: dict[str, int] = dict.fromkeys(_STAT_KEYS, 0)

    # ------------------------------------------------------------------ read-only state
    @property
    def quorum(self) -> int:
        """Votes needed for a majority of the voter set: ``floor(n/2) + 1`` (learners excluded)."""
        return len(self.voters) // 2 + 1

    @property
    def last_index(self) -> int:
        """Index of the last log entry (0 if empty)."""
        return self._log.last_index

    @property
    def last_term(self) -> int:
        """Term of the last log entry (0 if empty)."""
        return self._log.last_term

    @property
    def learners(self) -> list[str]:
        """Sorted ids of the learners this node replicates to when it is leader."""
        return sorted(self._learners)

    def entry(self, index: int) -> LogEntry | None:
        """The entry at ``index`` or ``None``."""
        return self._log.entry(index)

    def entries_from(self, index: int, n: int) -> list[LogEntry]:
        """Up to ``n`` entries starting at ``index``."""
        return self._log.entries_from(index, n)

    def status(self) -> dict[str, Any]:
        """Snapshot for STATUS / the dashboard.

        ``match_index`` and ``last_heard_ms`` are per-peer dicts (leader only, empty otherwise);
        ``last_heard_ms`` is the node-clock time of the last reply (None if never) and
        ``heard_ago_ms`` the age of that at the node's last seen time. ``peers`` merges both.
        """
        peers: dict[str, dict[str, Any]] = {}
        if self.role is Role.LEADER:
            for p in self._push_peers():   # learners that pull are not replicated to (S26)
                heard = self._last_heard.get(p)
                peers[p] = {
                    "match_index": self._match_index.get(p, 0),
                    "next_index": self._next_index.get(p, 0),
                    "last_heard_ms": heard,
                    "heard_ago_ms": None if heard is None else self._now - heard,
                    "learner": p in self._learners,
                    "load": self.peer_load.get(p),
                    "clock_offset_ms": (self._clock_offset[p][0]
                                        if p in self._clock_offset else None),
                }
        return {
            "id": self.node_id, "role": self.role.value, "term": self.term,
            "leader": self.leader_id, "commit": self.commit_index, "applied": self.last_applied,
            "last_index": self.last_index, "last_term": self.last_term,
            "voted_for": self.voted_for, "voters": list(self.voters),
            "learners": self.learners, "config_index": self._config_index,
            "match_index": {p: v["match_index"] for p, v in peers.items()},
            "last_heard_ms": {p: v["last_heard_ms"] for p, v in peers.items()},
            "peers": peers, "stats": dict(self.stats),
        }

    def add_listener(self, fn: Callable[[LogEntry, Any], None]) -> None:
        """Register ``fn(entry, result)`` called after every apply (feed, gateway waiters)."""
        self._listeners.append(fn)

    # ------------------------------------------------------------------ lifecycle
    def start(self, now_ms: int) -> None:
        """Load durable state and become follower (or learner). Nothing is re-applied yet.

        Entries are replayed through ``apply`` as ``commit_index`` advances again (no
        snapshots): a restarted follower learns the commit index from the leader, a restarted
        leader candidate from the NOOP of its next term.
        """
        term, voted_for, entries = self._storage.load()
        self.term, self.voted_for = term, voted_for
        self._log = RaftLog(entries)
        self._now = now_ms
        self._started = True
        self._load_config(self.last_index)
        self._learners |= self._former_voters()
        self.role = Role.LEARNER if self.is_learner else Role.FOLLOWER
        self.leader_id = None
        self._reset_election_timer(now_ms)
        self._fire_role_change()

    def tick(self, now_ms: int) -> None:
        """Advance timers: election timeout, heartbeats and check-quorum."""
        if not self._started:
            return
        self._now = now_ms
        self.stats["ticks"] += 1
        if self.role is Role.LEARNER:
            return
        if self.role is Role.LEADER:
            self._check_quorum(now_ms)
            if self.role is Role.LEADER:
                for p in self._push_peers():
                    if now_ms - self._last_sent.get(p, -(10**18)) >= self.config.heartbeat_ms:
                        self._send_append(p, now_ms)
            return
        if now_ms >= self._election_deadline:
            self._start_prevote(now_ms)

    def campaign(self, now_ms: int) -> None:
        """Start an election round immediately (as if the election timer had just fired).

        Not part of the base contract; used by tests to make a chosen node campaign first.
        Pre-vote and the lease rule still apply, so it cannot disrupt a healthy leader.
        """
        if self._started and self.role in (Role.FOLLOWER, Role.CANDIDATE):
            self._now = now_ms
            self._start_prevote(now_ms)

    def receive(self, src: str, msg: dict[str, Any], now_ms: int) -> None:
        """Handle one incoming Raft message from node ``src``."""
        if not self._started:
            return
        self._now = now_ms
        self.stats["messages_received"] += 1
        kind = msg.get("type")
        if kind == rpc.REQUEST_VOTE:
            self._on_request_vote(src, msg, now_ms)
        elif kind == rpc.VOTE:
            self._on_vote(src, msg, now_ms)
        elif kind == rpc.APPEND_ENTRIES:
            self._on_append_entries(src, msg, now_ms)
        elif kind == rpc.APPEND_REPLY:
            self._on_append_reply(src, msg, now_ms)

    def propose(self, type: str, data: dict[str, Any], req_id: str, now_ms: int) -> int | None:
        """Leader only: append a new entry and start replicating it; ``None`` if not leader.

        ``ts = max(now_ms, last_log_ts)`` keeps log time monotone even if this leader's clock is
        behind the previous leader's (decision D25).
        """
        indexes = self.propose_many([(type, data, req_id)], now_ms)
        return None if indexes is None else indexes[0]

    def propose_many(self, items: Sequence[tuple[str, dict[str, Any], str]],
                     now_ms: int) -> list[int] | None:
        """Group commit (D35, S24): append several ``(type, data, req_id)`` entries with **one**
        durable write and one round of APPEND_ENTRIES. All get the same monotone ``ts``.
        Returns their indexes, or ``None`` if this node is not the leader."""
        if self.role is not Role.LEADER or not self._started:
            return None
        if not items:
            return []
        self._now = now_ms
        ts = max(now_ms, self._log.last_ts)
        first = self.last_index + 1
        entries = [LogEntry(index=first + k, term=self.term, type=t, ts=ts, req_id=r,
                            data=dict(d)) for k, (t, d, r) in enumerate(items)]
        self._storage.append(entries)              # one fsync for the whole batch
        for e in entries:
            self._log.append(e)
        self.stats["proposals"] += len(entries)
        self.stats["entries_appended"] += len(entries)
        self.stats["group_commits"] += 1
        self._config_from(entries, now_ms)
        self._advance_commit(now_ms)  # single-voter cluster commits immediately
        for p in self._push_peers():
            self._send_append(p, now_ms)
        return [e.index for e in entries]

    # ------------------------------------------------------------------ ReadIndex (D35, S23)
    def heartbeat_now(self, now_ms: int) -> int | None:
        """Leader: send a heartbeat (or pending entries) to every peer at once (ReadIndex round)
        and return the round's id, to pass to ``leadership_confirmed``; None if not leader.

        The id is the sequence number of the round's first message. Our message ids
        (``<node>-<seq>``) only grow, so every earlier message has a smaller number and only
        answers to this round (or later ones) confirm it. Rounds are not told apart by the
        millisecond clock, where an earlier heartbeat can share the read's millisecond
        (ISSUE-428)."""
        if self.role is not Role.LEADER:
            return None
        self._now = now_ms
        round_id = self._seq + 1
        for p in self._push_peers():
            self._send_append(p, now_ms)
        return round_id

    def leadership_confirmed(self, round_id: int) -> bool:
        """True if a majority of voters (us included) answered a message of ours numbered
        ``round_id`` or later in our current term: we were still the leader after that round
        began, so a read at the commit index noted before it is linearizable (Raft thesis
        6.4)."""
        if self.role is not Role.LEADER:
            return False
        acks = 1 + sum(1 for p in self._voter_peers() if self._acked_seq.get(p, -1) >= round_id)
        return acks >= self.quorum

    # ------------------------------------------------------------------ edges pull (D35, S26)
    def committed_entries(self, from_index: int, max_n: int) -> list[LogEntry]:
        """Up to ``max_n`` committed entries from ``from_index`` (any voter may serve them:
        committed entries never change, 5.4.3)."""
        if from_index < 1 or from_index > self.commit_index:
            return []
        return self._log.entries_from(from_index, min(max_n, self.commit_index - from_index + 1))

    def term_at(self, index: int) -> int | None:
        """Term of the entry at ``index`` (0 for index 0), None if we do not have it."""
        return self._log.term_at(index)

    def install_committed(self, entries: Sequence[LogEntry], commit: int, term: int,
                          leader: str | None, now_ms: int) -> int:
        """Learner: store entries a voter said are committed, then apply up to ``commit``.

        ``entries`` must continue our log (the caller fetched from ``last_index + 1`` after a
        matching ``prev`` check); anything else is ignored. ``commit`` is the voter's commit
        index: entries we already hold up to it are committed too (after a restart our commit
        index starts at 0). ``term``/``leader`` are the voter's view, used to forward writes.
        Returns the number of new entries."""
        if not self.is_learner:
            return 0   # e.g. a FETCH answer that arrives just after we became a voter (S28)
        self._now = now_ms
        if term > self.term:
            self._become_follower(term, now_ms)
        if term >= self.term and leader is not None:
            self.leader_id = leader
        new = [e for e in entries if e.index > self.last_index]
        if new and (new[0].index != self.last_index + 1 or any(
                b.index != a.index + 1 for a, b in zip(new, new[1:], strict=False))):
            return 0
        if new:
            self._storage.append(list(new))
            for e in new:
                self._log.append(e)
            self.stats["entries_installed"] += len(new)
            self._config_from(new, now_ms)
        target = min(commit, self.last_index)
        if target > self.commit_index:
            self.commit_index = target
            self.stats["commit_advances"] += 1
            self._apply_committed()
        return len(new)

    def drop_conflicting_last(self) -> bool:
        """Learner: remove our last entry after a voter reported that it holds that index
        committed with another term (``FETCH_CONFLICT``): ours never committed (left over from
        push replication). One entry per conflict, like Raft's step back of ``next_index``;
        committed entries never conflict, so nothing committed is lost. False if there is
        nothing it could drop."""
        if not self.is_learner or self.last_index <= self.commit_index:
            return False
        dropped = self.last_index
        self._storage.truncate_from(dropped)
        self.stats["entries_truncated"] += self._log.truncate_from(dropped)
        self._after_truncate(dropped, self._now)
        return True

    def pushed_recently(self, now_ms: int) -> bool:
        """True if a leader sent us APPEND_ENTRIES within the minimum election timeout (an edge
        being promoted then stops pulling, so only one source writes its log; S28)."""
        last = self._last_leader_contact
        return last is not None and now_ms - last < self.config.election_timeout_min_ms

    # ------------------------------------------------------------------ membership (D35, S28)
    def propose_config(self, voters: Sequence[str], now_ms: int) -> tuple[str, int | None]:
        """Leader: append a ``CONFIG`` entry with the new voter set. Returns ``("OK", index)`` or
        an error code and None: ``NOT_LEADER``; ``TERM_NOT_READY`` (the NOOP of this term is not
        committed yet: changes start "at the beginning of a new term", Ongaro 2015);
        ``CHANGE_IN_PROGRESS`` (an earlier change is not committed); ``INVALID`` (not exactly one
        voter added or removed); ``CANNOT_REMOVE_LEADER`` (simplification: the leader is never
        removed; remove another node, or stop this one so another leader is elected first)."""
        if self.role is not Role.LEADER or not self._started:
            return "NOT_LEADER", None
        noop_committed = self._log.term_at(self.commit_index) == self.term
        if self.require_term_commit_for_config and not noop_committed:
            return "TERM_NOT_READY", None
        if self._config_index > self.commit_index:
            return "CHANGE_IN_PROGRESS", None
        new, old = set(voters), set(self.voters)
        if not new or len(new ^ old) != 1 or not all(isinstance(v, str) and v for v in new):
            return "INVALID", None
        if self.node_id not in new:
            return "CANNOT_REMOVE_LEADER", None
        req_id = f"config:{self.term}:{self.last_index + 1}"
        indexes = self.propose_many([(CONFIG, {"voters": sorted(new)}, req_id)], now_ms)
        assert indexes is not None
        return CONFIG_OK, indexes[0]

    def _load_config(self, upto: int) -> None:
        """Set the voter set from the latest CONFIG entry at or below ``upto`` (start-up set if
        there is none). Used at start and after truncation."""
        for i in range(upto, 0, -1):
            e = self._log.entry(i)
            if e is not None and e.type == CONFIG:
                self._set_voters(list(e.data["voters"]), i)
                return
        self._set_voters(list(self._base_voters), 0)

    def _former_voters(self) -> set[str]:
        """Nodes that were voters in the start-up set or an earlier CONFIG of our log but are
        not now: removed voters stay learners (S28), also after a restart."""
        ever = set(self._base_voters)
        for i in range(1, self._config_index):
            e = self._log.entry(i)
            if e is not None and e.type == CONFIG:
                ever |= set(e.data["voters"])
        return ever - set(self.voters) - {self.node_id}

    def _set_voters(self, voters: list[str], index: int) -> None:
        """Adopt a voter set (no role change: callers handle that)."""
        self.voters = voters
        self._config_index = index
        self.is_learner = self.node_id not in voters
        self._learners -= set(voters)

    def _config_from(self, new: Sequence[LogEntry], now_ms: int) -> None:
        """Adopt the latest CONFIG among entries just appended to our log."""
        latest = next((e for e in reversed(new) if e.type == CONFIG), None)
        if latest is not None:
            self._change_config(list(latest.data["voters"]), latest.index, now_ms)

    def _after_truncate(self, from_index: int, now_ms: int) -> None:
        """A truncation removed the CONFIG in force: go back to the previous one."""
        if from_index <= self._config_index:
            old, was = list(self.voters), self.is_learner
            self._load_config(from_index - 1)
            self._config_role(was, now_ms, old)

    def _change_config(self, voters: list[str], index: int, now_ms: int) -> None:
        """Switch to a new voter set and update our own role and the leader's peer tables."""
        old, was = list(self.voters), self.is_learner
        self._set_voters(voters, index)
        self.stats["config_changes"] += 1
        self._config_role(was, now_ms, old)

    def _config_role(self, was_learner: bool, now_ms: int, old: list[str]) -> None:
        """After the voter set changed: become a learner or a follower, and (leader) start
        tracking new voters and keep sending to removed ones until the change commits."""
        removed = set(old) - set(self.voters) - {self.node_id}
        self._learners |= removed          # a removed voter stays as a learner (S28)
        if self.role is Role.LEADER:
            for v in self.voters:
                if v != self.node_id and v not in self._next_index:
                    self._init_peer(v, now_ms)     # also a check-quorum grace period
            self._leaving |= removed       # sent the change even when learners pull
            self._leaving -= set(self.voters)
        if self.is_learner and not was_learner:
            self._prevoting = False
            self._votes = set()
            self.role = Role.LEARNER
            self._fire_role_change()
        elif was_learner and not self.is_learner:
            self.role = Role.FOLLOWER
            self._reset_election_timer(now_ms)
            self._fire_role_change()

    def add_learner(self, node_id: str) -> None:
        """Start replicating to an edge node (not logged; runtime configuration)."""
        if node_id in self.voters or node_id == self.node_id:
            raise ValueError(f"{node_id} is not a learner")
        self._learners.add(node_id)
        if self.role is Role.LEADER:
            self._init_peer(node_id, self._now)

    def remove_learner(self, node_id: str) -> None:
        """Stop replicating to an edge node."""
        self._learners.discard(node_id)
        for table in (self._next_index, self._match_index, self._last_heard, self._last_sent,
                      self._clock_offset, self._acked_seq):
            table.pop(node_id, None)
        self.peer_load.pop(node_id, None)

    # ------------------------------------------------------------------ helpers
    def _voter_peers(self) -> list[str]:
        """Other voters (the only nodes counted for elections, commit and check-quorum)."""
        return [v for v in self.voters if v != self.node_id]

    def _push_peers(self) -> list[str]:
        """Who the leader sends APPEND_ENTRIES to: other voters, plus learners unless they pull
        (``RaftConfig.push_to_learners``, D35)."""
        if self.config.push_to_learners:
            return self._peers()
        return self._voter_peers() + sorted(self._leaving)

    def _peers(self) -> list[str]:
        """Everyone the leader sends APPEND_ENTRIES to: other voters, removed voters until their
        removal commits (S28), then learners."""
        return self._voter_peers() + sorted(self._leaving - self._learners) + sorted(self._learners)

    def _new_req_id(self) -> str:
        """Unique request id for a message this node originates."""
        self._seq += 1
        return f"{self.node_id}-{self._seq}"

    def _own_seq(self, req_id: Any) -> int | None:
        """The sequence number in one of our own request ids, or None."""
        if not isinstance(req_id, str) or not req_id.startswith(self.node_id + "-"):
            return None
        tail = req_id[len(self.node_id) + 1:]
        return int(tail) if tail.isascii() and tail.isdigit() else None

    def _send(self, dst: str, msg: dict[str, Any]) -> None:
        """Hand a message to the injected transport."""
        self.stats["messages_sent"] += 1
        self._send_fn(dst, msg)

    def _reset_election_timer(self, now_ms: int) -> None:
        """Pick a fresh randomised deadline (5.2: random timeouts avoid split votes)."""
        if self.is_learner:
            return
        cfg = self.config
        self._election_deadline = now_ms + self._rng.randint(
            cfg.election_timeout_min_ms, cfg.election_timeout_max_ms
        )

    def _fire_role_change(self) -> None:
        """Notify the observer of the current role and term."""
        if self.on_role_change is not None:
            self.on_role_change(self.role, self.term)

    def _in_lease(self, now_ms: int) -> bool:
        """Do we believe a live leader exists? (leader stickiness, thesis 4.2.3 / D26).

        True for a leader, and for a node that accepted an APPEND_ENTRIES within the minimum
        election timeout. Such a node refuses pre-votes and higher-term vote requests.
        """
        if self.role is Role.LEADER:
            return True
        last = self._last_leader_contact
        return last is not None and now_ms - last < self.config.election_timeout_min_ms

    def _set_term(self, term: int, voted_for: str | None) -> None:
        """Change term/vote and make it durable before anything else happens (Figure 2)."""
        self.term = term
        self.voted_for = voted_for
        self._storage.save_meta(term, voted_for)

    def _become_follower(self, term: int, now_ms: int) -> None:
        """Adopt ``term`` (if newer) and drop to follower/learner (5.1: higher term wins)."""
        old = self.role
        if term > self.term:
            self._set_term(term, None)
            self.leader_id = None
        self._prevoting = False
        if old is Role.LEADER:
            self.stats["step_downs"] += 1
            self.leader_id = None
            self._clear_leader_state()
            self._reset_election_timer(now_ms)  # the leader never used its timer
        self.role = Role.LEARNER if self.is_learner else Role.FOLLOWER
        if old is not self.role:
            self._fire_role_change()

    def _clock_within_bound(self, clock_ms: Any, now_ms: int) -> bool:
        """True unless a candidate's clock reading is ahead of ours by more than the bound (or the
        check is off, or no reading was sent). Only "ahead" counts: a message that waited in a
        queue carries an old reading, so delay makes a clock look behind, never ahead (ISSUE-435).
        A fast clock is the danger (it drags log time ahead); a slow leader is caught by the
        leader-side check (`_peer_clock_ok`)."""
        bound = self.config.max_clock_skew_ms
        if bound == 0 or isinstance(clock_ms, bool) or not isinstance(clock_ms, int):
            return True
        return clock_ms - now_ms <= bound

    def _record_clock_offset(self, src: str, msg: dict[str, Any], now_ms: int) -> None:
        """Estimate ``src``'s clock offset from an APPEND_REPLY (Cristian): the follower read its
        clock about half way between our send (``echo_ms``) and now."""
        clock, echo = msg.get("clock_ms"), msg.get("echo_ms")
        if src not in self.voters or not isinstance(clock, int) or not isinstance(echo, int) \
                or isinstance(clock, bool) or not 0 < echo <= now_ms:
            return
        # (offset, error): Cristian's estimate is off by at most half the round trip
        self._clock_offset[src] = (clock - (echo + now_ms) // 2, (now_ms - echo) // 2)

    def _peer_clock_ok(self, peer: str) -> bool:
        """True unless ``peer``'s last estimated offset exceeds the bound by more than the
        estimate's error (half its round trip, ISSUE-435); both directions count here."""
        bound = self.config.max_clock_skew_ms
        est = self._clock_offset.get(peer)
        return bound == 0 or est is None or abs(est[0]) - est[1] <= bound

    def _clear_leader_state(self) -> None:
        """Forget per-peer replication state (only meaningful while leading)."""
        self._next_index.clear()
        self._match_index.clear()
        self._last_heard.clear()
        self.peer_load.clear()
        self._last_sent.clear()
        self._clock_offset.clear()
        self._acked_seq.clear()
        self._leaving.clear()

    def _init_peer(self, peer: str, now_ms: int) -> None:
        """Start tracking ``peer``: optimistic next_index (5.3), nothing known to match."""
        self._next_index[peer] = self.last_index + 1
        self._match_index[peer] = 0
        self._last_heard[peer] = now_ms
        self._last_sent.pop(peer, None)

    def _append_local(self, type: str, data: dict[str, Any], req_id: str, now_ms: int) -> int:
        """Leader appends one entry: ts monotone (D25), durable before it is replicated."""
        entry = LogEntry(
            index=self.last_index + 1, term=self.term, type=type,
            ts=max(now_ms, self._log.last_ts), req_id=req_id, data=dict(data),
        )
        self._storage.append([entry])
        self._log.append(entry)
        self.stats["entries_appended"] += 1
        return entry.index

    # ------------------------------------------------------------------ elections
    def _start_prevote(self, now_ms: int) -> None:
        """Election timeout: ask for pre-votes at term+1 without changing any state (D26)."""
        if self.is_learner:
            return
        self._reset_election_timer(now_ms)
        self.stats["prevotes_started"] += 1
        self._prevoting = True
        self._prevote_term = self.term + 1
        self._prevotes = {self.node_id}
        if len(self._prevotes) >= self.quorum:
            self._start_election(now_ms)
            return
        for p in self._voter_peers():
            self._send(p, rpc.request_vote(
                self.node_id, self._new_req_id(), self._prevote_term,
                self.last_index, self.last_term, True, now_ms))

    def _start_election(self, now_ms: int) -> None:
        """A majority would vote for us: really increment the term and request votes (5.2)."""
        self._prevoting = False
        self.stats["elections_started"] += 1
        self._set_term(self.term + 1, self.node_id)  # durable self-vote before asking others
        self.role = Role.CANDIDATE
        self.leader_id = None
        self._votes = {self.node_id}
        self._reset_election_timer(now_ms)
        self._fire_role_change()
        if len(self._votes) >= self.quorum:
            self._become_leader(now_ms)
            return
        for p in self._voter_peers():
            self._send(p, rpc.request_vote(
                self.node_id, self._new_req_id(), self.term,
                self.last_index, self.last_term, False, now_ms))

    def _become_leader(self, now_ms: int) -> None:
        """Won the election: reset replication state, append a NOOP (5.4.2) and announce."""
        self.role = Role.LEADER
        self.leader_id = self.node_id
        self._prevoting = False
        self.stats["leaders_elected"] += 1
        self._clear_leader_state()
        for p in self._peers():
            self._init_peer(p, now_ms)  # also resets last_heard: check-quorum grace period
        self._fire_role_change()
        # The NOOP lets entries of earlier terms commit as soon as it is replicated: a leader
        # may only count replicas for entries of its own term (5.4.2, Figure 8).
        self._append_local("NOOP", {}, f"{self.node_id}-noop-{self.term}", now_ms)
        self._advance_commit(now_ms)
        for p in self._push_peers():
            self._send_append(p, now_ms)

    def _on_request_vote(self, src: str, msg: dict[str, Any], now_ms: int) -> None:
        """Handle REQUEST_VOTE and pre-vote probes (5.2, 5.4.1, D26).

        Learners answer too (S28): only candidates that count us as a voter ask, and that
        happens when we were just added and have not stored the CONFIG entry yet."""
        cand = str(msg["candidate_id"])
        term = int(msg["term"])
        prevote = bool(msg.get("prevote", False))
        known = cand in self.voters
        up_to_date = self._log.is_up_to_date(int(msg["last_log_index"]), int(msg["last_log_term"]))
        lease = self._in_lease(now_ms)
        reply_to = msg.get("req_id")
        clock_ok = self._clock_within_bound(msg.get("clock_ms"), now_ms)
        if not clock_ok:
            self.stats["clock_denials"] += 1

        if prevote:
            # No state change on this side: neither term, vote nor election timer.
            grant = known and term > self.term and not lease and up_to_date and clock_ok
            self.stats["prevotes_granted" if grant else "prevotes_denied"] += 1
            self._send(src, rpc.vote(self.node_id, self._new_req_id(), reply_to,
                                     term if grant else self.term, grant, True))
            return

        if term > self.term and lease:
            # Thesis 4.2.3: we have a live leader, so ignore the disruptive request (and do not
            # adopt its term).
            self.stats["votes_denied"] += 1
            self._send(src, rpc.vote(self.node_id, self._new_req_id(), reply_to,
                                     self.term, False, False))
            return
        if term > self.term:
            self._become_follower(term, now_ms)
        grant = (
            known and term == self.term and self.voted_for in (None, cand) and up_to_date
            and clock_ok
        )
        if grant:
            # One vote per term, and it must survive a crash (otherwise a restarted node could
            # vote for two candidates in the same term and elect two leaders).
            if self.voted_for != cand:
                self._set_term(self.term, cand)
            self._reset_election_timer(now_ms)
            self.stats["votes_granted"] += 1
        else:
            self.stats["votes_denied"] += 1
        self._send(src, rpc.vote(self.node_id, self._new_req_id(), reply_to,
                                 self.term, grant, False))

    def _on_vote(self, src: str, msg: dict[str, Any], now_ms: int) -> None:
        """Count pre-votes and votes; a majority starts the election / makes us leader."""
        if self.is_learner:
            return
        term = int(msg["term"])
        granted = bool(msg["granted"])
        if msg.get("prevote", False):
            if granted:
                if (self._prevoting and term == self._prevote_term == self.term + 1
                        and src in self.voters and self.role is not Role.LEADER):
                    self._prevotes.add(src)
                    if len(self._prevotes) >= self.quorum:
                        self._start_election(now_ms)
            elif term > self.term:
                self._become_follower(term, now_ms)
            return
        if term > self.term:
            self._become_follower(term, now_ms)
            return
        if term < self.term or self.role is not Role.CANDIDATE:
            return
        if granted and src in self.voters:
            self._votes.add(src)
            if len(self._votes) >= self.quorum:
                self._become_leader(now_ms)

    # ------------------------------------------------------------------ replication: leader
    def _send_append(self, peer: str, now_ms: int) -> None:
        """Send APPEND_ENTRIES (or a heartbeat) from ``next_index[peer]`` (5.3)."""
        nxt = self._next_index.get(peer, self.last_index + 1)
        prev = nxt - 1
        prev_term = self._log.term_at(prev)
        if prev_term is None:  # next_index drifted past the log (e.g. after truncation)
            nxt = self.last_index + 1
            self._next_index[peer] = nxt
            prev = nxt - 1
            prev_term = self._log.term_at(prev) or 0
        entries = [e.to_dict() for e in
                   self._log.entries_from(nxt, self.config.max_entries_per_append)]
        self._last_sent[peer] = now_ms
        self.stats["appends_sent"] += 1
        if entries:
            # Pipelining: assume delivery and move on, so the next proposal sends only what is new
            # instead of every unacknowledged entry again (ISSUE-402). A lost message makes the
            # follower reject, and the rejection path below rewinds to its `conflict_index`.
            self._next_index[peer] = nxt + len(entries)
        self._send(peer, rpc.append_entries(
            self.node_id, self._new_req_id(), self.term, prev, prev_term, entries,
            self.commit_index, now_ms))

    def _on_append_reply(self, src: str, msg: dict[str, Any], now_ms: int) -> None:
        """Leader: update match/next index from a reply and advance the commit index."""
        if self.is_learner:
            return
        term = int(msg["term"])
        if term > self.term:
            self._become_follower(term, now_ms)
            return
        if self.role is not Role.LEADER or term < self.term or src not in self._match_index:
            return
        self._last_heard[src] = now_ms
        self.peer_load[src] = float(msg.get("load", 0) or 0)
        self._record_clock_offset(src, msg, now_ms)
        seq = self._own_seq(msg.get("reply_to"))
        if seq is not None and seq > self._acked_seq.get(src, -1):
            # Any answer at our term (success or a log mismatch) means the peer still took us
            # for its leader when it handled our message number `seq`.
            self._acked_seq[src] = seq
        if msg["success"]:
            match = min(int(msg["match_index"]), self.last_index)
            if match >= self._match_index[src]:
                self._match_index[src] = match
                self._next_index[src] = max(self._next_index[src], match + 1)
            self._advance_commit(now_ms)
            if self._next_index[src] <= self.last_index:
                self._send_append(src, now_ms)  # entries not sent yet: keep streaming
            return
        # Rejected: jump back using conflict_index (never below what is known to match).
        old = self._next_index[src]
        hint = max(1, int(msg["conflict_index"]))
        if src in self._learners and hint <= self._match_index[src]:
            # The learner's log is shorter than what it once acknowledged: it lost its disk (an
            # edge node redeployed empty). Forget the stale progress so it is re-synced. Safe
            # because learners never count towards a quorum, so commit cannot move back; a merely
            # stale (reordered) rejection costs one redundant re-send and the next success
            # restores match_index. Voters keep the floor: a voter losing its log is outside the
            # Raft model.
            self._match_index[src] = hint - 1
        new = max(self._match_index[src] + 1, min(old, hint))
        self._next_index[src] = new
        if new != old:
            self._send_append(src, now_ms)

    def _advance_commit(self, now_ms: int) -> None:
        """Commit the highest index replicated on a majority **of the current term** (5.4.2).

        Entries of earlier terms are never counted directly; they become committed indirectly
        when a later entry of this term does (Figure 8). Learners are not in the count.
        """
        new_commit = self.commit_index
        for n in range(self.last_index, self.commit_index, -1):
            if self._log.term_at(n) != self.term:
                break  # entries are term-ordered: everything below is from older terms
            replicas = 1 + sum(1 for p in self._voter_peers() if self._match_index.get(p, 0) >= n)
            if replicas >= self.quorum:
                new_commit = n
                break
        if new_commit > self.commit_index:
            self.commit_index = new_commit
            self.stats["commit_advances"] += 1
            self._apply_committed()
            # Tell followers right away instead of waiting for the next heartbeat.
            for p in self._push_peers():
                self._send_append(p, now_ms)
            if self._leaving and self.commit_index >= self._config_index:
                for gone in self._leaving - self._learners:   # removal committed (and sent)
                    for table in (self._next_index, self._match_index, self._last_heard,
                                  self._last_sent, self._clock_offset, self._acked_seq):
                        table.pop(gone, None)
                self._leaving.clear()

    def _check_quorum(self, now_ms: int) -> None:
        """D16: step down if a majority of voters was not heard within the maximum timeout.

        Clock bound (D35, S21): a voter whose last reported clock differs from ours by more than
        ``max_clock_skew_ms`` does not count, so a leader whose clock runs away from the majority
        stops stamping log entries within about one heartbeat."""
        window = self.config.election_timeout_max_ms
        heard = [p for p in self._voter_peers() if now_ms - self._last_heard.get(p, 0) <= window]
        in_bound = 1 + sum(1 for p in heard if self._peer_clock_ok(p))
        if in_bound >= self.quorum:
            return
        if 1 + len(heard) >= self.quorum:
            self.stats["clock_step_downs"] += 1
        self.stats["check_quorum_step_downs"] += 1
        self._last_leader_contact = None  # we no longer believe in a leader (lease rule)
        self._become_follower(self.term, now_ms)

    # ------------------------------------------------------------------ replication: follower
    def _on_append_entries(self, src: str, msg: dict[str, Any], now_ms: int) -> None:
        """Follower/learner: consistency check, conflict repair, append, commit (5.3)."""
        term = int(msg["term"])
        echo = int(msg.get("sent_ms", 0))
        reply_to = msg.get("req_id")
        self.stats["appends_received"] += 1
        if term < self.term:
            self.stats["appends_rejected"] += 1
            self._send(src, rpc.append_reply(self.node_id, self._new_req_id(), reply_to, self.term,
                                             False, 0, 0, self.load_fn(), echo, now_ms))
            return
        if self.role is Role.LEADER and term == self.term:
            return  # impossible by election safety (one leader per term); ignore defensively
        if term > self.term or self.role in (Role.CANDIDATE, Role.LEADER):
            self._become_follower(term, now_ms)
        self.leader_id = str(msg["leader_id"])
        self._last_leader_contact = now_ms
        # A live leader at our term makes any pre-vote round we started pointless; without this a
        # late grant from a peer that is out of lease would still start an election and depose it.
        self._prevoting = False
        self._reset_election_timer(now_ms)

        prev =int(msg["prev_log_index"])
        prev_term = int(msg["prev_log_term"])
        mine = self._log.term_at(prev)
        if mine is None or mine != prev_term:
            self.stats["appends_rejected"] += 1
            if mine is None:
                conflict = self.last_index + 1
            else:
                conflict = self._log.first_index_of_term(mine, prev)
            self._send(src, rpc.append_reply(self.node_id, self._new_req_id(), reply_to, self.term,
                                             False, 0, conflict, self.load_fn(), echo, now_ms))
            return

        entries = [LogEntry.from_dict(d) for d in msg["entries"]]
        new: list[LogEntry] = []
        for offset, e in enumerate(entries):
            idx = prev + 1 + offset
            if e.index != idx:
                return  # malformed batch: ignore it, the leader will retry
            if new:
                new.append(e)
                continue
            existing = self._log.term_at(idx)
            if existing is None:
                new.append(e)
            elif existing != e.term:
                # A real conflict: our entry came from a deposed leader and was never committed.
                # Committed entries can never conflict (Leader Completeness, 5.4.3).
                if idx <= self.commit_index:
                    raise AssertionError(f"conflict at committed index {idx} on {self.node_id}")
                self._storage.truncate_from(idx)
                self.stats["entries_truncated"] += self._log.truncate_from(idx)
                self._after_truncate(idx, now_ms)
                new.append(e)
            # else: same term at same index means the entry is identical (log matching, 5.3)
        if new:
            self._storage.append(new)  # durable before we acknowledge
            for e in new:
                self._log.append(e)
            self.stats["entries_appended"] += len(new)
            self._config_from(new, now_ms)
        match = prev + len(entries)
        # min(): never commit beyond what the leader has verified we hold. max(): reordered or
        # duplicated heartbeats may carry an older leader_commit; commit never goes back.
        target = min(int(msg["leader_commit"]), match)
        if target > self.commit_index:
            self.commit_index = target
            self.stats["commit_advances"] += 1
            self._apply_committed()
        self._send(src, rpc.append_reply(self.node_id, self._new_req_id(), reply_to, self.term,
                                         True, match, 0, self.load_fn(), echo, now_ms))

    def _apply_committed(self) -> None:
        """Apply committed entries in order, each exactly once, then notify listeners."""
        if self._applying:
            return  # re-entrant call from a listener: the outer loop will continue
        self._applying = True
        try:
            while self.last_applied < self.commit_index:
                entry = self._log.entry(self.last_applied + 1)
                assert entry is not None
                self.last_applied += 1  # before apply: a raising callback is not retried
                result = self._apply_fn(entry)
                self.stats["entries_applied"] += 1
                for fn in self._listeners:
                    fn(entry, result)
        finally:
            self._applying = False
