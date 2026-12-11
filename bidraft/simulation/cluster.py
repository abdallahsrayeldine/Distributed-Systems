"""Deterministic in-process Raft cluster with virtual time (docs/CONTRACTS.md section 4.1).

Flow: ``SimCluster`` owns one ``RaftNode`` per simulated machine, a priority queue of in-flight
messages and a virtual clock. ``run_for`` / ``run_until`` advance time: messages are delivered at
their scheduled instant and every ``tick_ms`` all live nodes get ``tick``. All randomness (latency,
drops, duplicates, election timeouts) comes from generators seeded from one integer, so a failing
run replays exactly. Every message is serialised to JSON and back, exactly like on a TCP wire, so
nodes can never share mutable state through the "network".

Fault controls: per-link latency range, drop and duplicate probability, partitions (groups),
``isolate`` / ``heal``, one-way link blocking, an arbitrary message filter, ``crash`` /
``restart`` (storage survives, memory is lost, the new process replays committed entries through a
fresh apply function) and per-node clock offsets. Safety is checked continuously by
``InvariantChecker`` (see ``invariants.py``).
"""
from __future__ import annotations

import heapq
import json
import random
from collections.abc import Callable
from dataclasses import dataclass, field
from typing import Any

from bidraft.entries import LogEntry
from bidraft.raft.node import RaftConfig, RaftNode, Role
from bidraft.raft.storage import MemoryStorage, Storage
from bidraft.simulation.invariants import InvariantChecker
from bidraft.simulation.kv import KVState

MessageFilter = Callable[[str, str, dict[str, Any]], bool]


class _SimStorage(MemoryStorage):
    """``MemoryStorage`` that tells the invariant checker before it drops log entries."""

    def __init__(self, on_truncate: Callable[[list[LogEntry]], None] | None = None) -> None:
        """Create empty storage; ``on_truncate`` receives the entries about to be removed."""
        super().__init__()
        self.on_truncate = on_truncate

    def truncate_from(self, index: int) -> None:
        """Report the doomed entries, then drop them."""
        if self.on_truncate is not None:
            self.on_truncate(self._log[max(index - 1, 0):])
        super().truncate_from(index)


@dataclass
class SimNode:
    """Everything the simulator keeps for one machine (survives crashes: ``storage``)."""

    node_id: str
    storage: Storage
    config: RaftConfig
    learner: bool = False
    node: RaftNode | None = None
    kv: KVState = field(default_factory=KVState)
    applied: list[LogEntry] = field(default_factory=list)
    clock_offset: int = 0
    incarnation: int = 0

    @property
    def alive(self) -> bool:
        """True while the process is running."""
        return self.node is not None


class SimCluster:
    """A seeded Raft cluster of ``n`` voters (``n1``..``nN``) plus optional learners (``l1``..)."""

    def __init__(
        self,
        n: int = 3,
        seed: int = 0,
        *,
        learners: int = 0,
        config: RaftConfig | None = None,
        configs: dict[str, RaftConfig] | None = None,
        latency: tuple[int, int] = (2, 10),
        drop: float = 0.0,
        duplicate: float = 0.0,
        tick_ms: int = 10,
        start_ms: int = 0,
        autostart: bool = True,
        storage_factory: Callable[[str], Storage] | None = None,
        check_invariants: bool = True,
    ) -> None:
        """Build the cluster; ``autostart=False`` lets tests pre-fill storage before ``start``."""
        self.seed = seed
        self.now = start_ms
        self.tick_ms = tick_ms
        self.latency = latency
        self.drop = drop
        self.duplicate = duplicate
        self._rng = random.Random(seed)
        self._net_rng = random.Random(self._rng.getrandbits(64))
        self._queue: list[tuple[int, int, str, str, str]] = []
        self._seq = 0
        self._next_tick = start_ms + tick_ms
        self._req = 0
        self._group: dict[str, int] = {}
        self._blocked: set[tuple[str, str]] = set()
        self._link_drop: dict[tuple[str, str], float] = {}
        self.message_filter: MessageFilter | None = None
        self.on_send: list[Callable[[int, str, str, dict[str, Any]], None]] = []
        self.net_stats = {"sent": 0, "delivered": 0, "dropped": 0, "duplicated": 0}
        self.role_history: list[tuple[int, str, str, int]] = []
        self.voter_ids = [f"n{i}" for i in range(1, n + 1)]
        self.learner_ids = [f"l{i}" for i in range(1, learners + 1)]
        self._base_config = config if config is not None else RaftConfig()
        self.nodes: dict[str, SimNode] = {}
        self._check = check_invariants
        self.checker = InvariantChecker(self.voter_ids, self._context)
        self._storage_factory = storage_factory
        self._ticks_since_sweep = 0
        for nid in self.voter_ids + self.learner_ids:
            cfg = (configs or {}).get(nid, self._base_config)
            self._add_sim_node(nid, cfg, nid in self.learner_ids)
        if autostart:
            self.start()

    # ------------------------------------------------------------------ construction
    def _context(self) -> str:
        """Seed and time, appended to violation messages so a failure can be replayed."""
        return f"seed={self.seed} t={self.now}ms"

    def _add_sim_node(self, nid: str, cfg: RaftConfig, learner: bool) -> SimNode:
        """Create the persistent part of a node (storage) without starting a process."""
        if self._storage_factory is not None:
            storage: Storage = self._storage_factory(nid)
        else:
            def report(removed: list[LogEntry], nid: str = nid) -> None:
                self.checker.truncating(nid, removed)

            storage = _SimStorage(report)
        sn = SimNode(nid, storage, cfg, learner)
        self.nodes[nid] = sn
        self._group.setdefault(nid, 0)
        return sn

    def storage(self, node_id: str) -> Storage:
        """The (crash-surviving) storage of a node, e.g. to pre-fill logs before ``start``."""
        return self.nodes[node_id].storage

    def start(self) -> None:
        """Start every node (called by the constructor unless ``autostart=False``)."""
        for nid in self.voter_ids + self.learner_ids:
            if not self.nodes[nid].alive:
                self._boot(nid)

    def _boot(self, nid: str) -> None:
        """Create a fresh ``RaftNode`` (empty memory) on the node's storage and start it."""
        sn = self.nodes[nid]
        sn.incarnation += 1
        sn.kv = KVState()
        sn.applied = []
        rng = random.Random(self._rng.getrandbits(64))
        def send(dst: str, msg: dict[str, Any]) -> None:
            self._send(nid, dst, msg)

        def apply(entry: LogEntry) -> Any:
            return self._apply(nid, entry)

        def role_changed(role: Role, term: int) -> None:
            self._role_changed(nid, role, term)

        node = RaftNode(
            nid, self.voter_ids, sn.storage, send=send, apply=apply,
            rng=rng, config=sn.config, learner=sn.learner,
            learners=self.learner_ids,   # minus itself and voters (a promoted one, S28)
        )
        node.on_role_change = role_changed
        sn.node = node
        self.checker.node_started(nid)
        node.start(self.now + sn.clock_offset)

    # ------------------------------------------------------------------ callbacks into the checker
    def _apply(self, nid: str, entry: LogEntry) -> Any:
        """Apply callback of a node: update its KV state and report to the checker."""
        sn = self.nodes[nid]
        if self._check and sn.node is not None:
            self.checker.observe_commit(nid, sn.node.commit_index, sn.node.entry)
            self.checker.applied_entry(nid, entry)
        sn.applied.append(entry)
        return sn.kv.apply(entry)

    def _role_changed(self, nid: str, role: Role, term: int) -> None:
        """Role-change callback: record history and check election safety / completeness."""
        self.role_history.append((self.now, nid, role.value, term))
        node = self.nodes[nid].node
        if self._check and role is Role.LEADER and node is not None:
            self.checker.became_leader(nid, term, node.entry)

    def _observe(self, nid: str) -> None:
        """After a node handled something: record what it has committed so far."""
        node = self.nodes[nid].node
        if self._check and node is not None:
            self.checker.observe_commit(nid, node.commit_index, node.entry)
            storage = self.nodes[nid].storage
            if isinstance(storage, MemoryStorage):  # cheap direct peek; no copy of the log
                self.checker.persisted(
                    nid, (node.term, node.voted_for, node.last_index),
                    (storage._term, storage._voted_for, len(storage._log)))

    # ------------------------------------------------------------------ network
    def reachable(self, src: str, dst: str) -> bool:
        """Can a message currently travel from ``src`` to ``dst``?"""
        same_group = self._group.get(src, 0) == self._group.get(dst, 0)
        return same_group and (src, dst) not in self._blocked

    def _send(self, src: str, dst: str, msg: dict[str, Any]) -> None:
        """Network entry point used by ``RaftNode.send``: apply faults, schedule delivery."""
        self.net_stats["sent"] += 1
        msg = json.loads(json.dumps(msg))  # a private copy; also proves the message is JSON-clean
        for fn in self.on_send:
            fn(self.now, src, dst, msg)
        if dst not in self.nodes or not self.reachable(src, dst):
            self.net_stats["dropped"] += 1
            return
        # The filter may drop the message (return True) or rewrite it in place (e.g. strip
        # entries) to build deterministic adversarial scenarios such as Raft Figure 8.
        if self.message_filter is not None and self.message_filter(src, dst, msg):
            self.net_stats["dropped"] += 1
            return
        wire = json.dumps(msg, separators=(",", ":"))
        p = self._link_drop.get((src, dst), self.drop)
        if p > 0 and self._net_rng.random() < p:
            self.net_stats["dropped"] += 1
            return
        copies = 1
        if self.duplicate > 0 and self._net_rng.random() < self.duplicate:
            copies = 2
            self.net_stats["duplicated"] += 1
        lo, hi = self.latency
        for _ in range(copies):
            at = self.now + self._net_rng.randint(lo, hi)
            self._seq += 1
            heapq.heappush(self._queue, (at, self._seq, dst, src, wire))

    def _deliver(self, dst: str, src: str, wire: str) -> None:
        """Hand a message to a live, reachable destination."""
        sn = self.nodes[dst]
        if sn.node is None or not self.reachable(src, dst):
            self.net_stats["dropped"] += 1
            return
        self.net_stats["delivered"] += 1
        sn.node.receive(src, json.loads(wire), self.now + sn.clock_offset)
        self._observe(dst)

    def partition(self, *groups: list[str]) -> None:
        """Split the network: only nodes in the same group can talk (unlisted nodes: group 0)."""
        for nid in self._group:
            self._group[nid] = 0
        for i, members in enumerate(groups, start=1):
            for nid in members:
                self._group[nid] = i

    def isolate(self, *node_ids: str) -> None:
        """Cut the given nodes off from everybody else (each stays reachable to none)."""
        base = max(self._group.values(), default=0) + 1
        for i, nid in enumerate(node_ids):
            self._group[nid] = base + i

    def heal(self) -> None:
        """Remove all partitions and blocked links (drop/latency settings are kept)."""
        for nid in self._group:
            self._group[nid] = 0
        self._blocked.clear()

    def block(self, src: str, dst: str) -> None:
        """Drop everything sent from ``src`` to ``dst`` (one direction only)."""
        self._blocked.add((src, dst))

    def set_link_drop(self, src: str, dst: str, probability: float) -> None:
        """Override the drop probability of one directed link."""
        self._link_drop[(src, dst)] = probability

    def set_clock_offset(self, node_id: str, offset_ms: int) -> None:
        """Skew a node's clock (what it sees as ``now_ms``) relative to virtual time."""
        self.nodes[node_id].clock_offset = offset_ms

    # ------------------------------------------------------------------ crashes
    def crash(self, node_id: str) -> None:
        """Kill the process: memory (RaftNode, state machine) is lost, storage survives."""
        self.nodes[node_id].node = None

    def restart(self, node_id: str) -> None:
        """Start a fresh process on the surviving storage; it replays the log as commit advances."""
        if self.nodes[node_id].alive:
            self.crash(node_id)
        self._boot(node_id)

    # ------------------------------------------------------------------ learners at runtime
    def add_learner(self, node_id: str) -> None:
        """Create and start a new learner node and tell every live voter about it."""
        self._add_sim_node(node_id, self._base_config, True)
        self.learner_ids.append(node_id)
        for vid in self.voter_ids:
            node = self.nodes[vid].node
            if node is not None:
                node.add_learner(node_id)
        self._boot(node_id)

    def remove_learner(self, node_id: str) -> None:
        """Stop replicating to a learner (the learner process keeps running, unaware)."""
        if node_id in self.learner_ids:
            self.learner_ids.remove(node_id)
        for vid in self.voter_ids:
            node = self.nodes[vid].node
            if node is not None:
                node.remove_learner(node_id)

    # ------------------------------------------------------------------ time
    def _step(self, limit: int) -> bool:
        """Process the next event/tick if it is at or before ``limit``; False if none is."""
        next_event = self._queue[0][0] if self._queue else None
        if next_event is not None and next_event <= self._next_tick and next_event <= limit:
            at, _, dst, src, wire = heapq.heappop(self._queue)
            self.now = at
            self._deliver(dst, src, wire)
            return True
        if self._next_tick <= limit:
            self.now = self._next_tick
            self._next_tick += self.tick_ms
            for nid in self.voter_ids + self.learner_ids:
                sn = self.nodes[nid]
                if sn.node is not None:
                    sn.node.tick(self.now + sn.clock_offset)
                    self._observe(nid)
            self._ticks_since_sweep += 1
            if self._ticks_since_sweep >= 50:
                self.check_all()
            return True
        return False

    def run_for(self, ms: int) -> None:
        """Advance virtual time by ``ms``."""
        end = self.now + ms
        while self._step(end):
            pass
        self.now = end

    def run_until(self, pred: Callable[[], bool], max_ms: int = 10_000) -> bool:
        """Advance until ``pred()`` is true (checked after every event); False on timeout."""
        end = self.now + max_ms
        if pred():
            return True
        while self._step(end):
            if pred():
                return True
        self.now = end
        return pred()

    def wait_for_leader(self, max_ms: int = 10_000) -> str:
        """Run until a live leader exists and return its id; fails the test on timeout."""
        if not self.run_until(lambda: self.leader() is not None, max_ms):
            raise AssertionError(f"no leader after {max_ms} ms ({self._context()})")
        leader = self.leader()
        assert leader is not None
        return leader

    def wait_converged(self, max_ms: int = 20_000) -> None:
        """Run until a leader exists and every live node has applied everything it has logged."""
        if not self.run_until(self.converged, max_ms):
            raise AssertionError(f"cluster did not converge in {max_ms} ms ({self._context()}): "
                                 f"{self.summary()}")
        self.check_all()

    def converged(self) -> bool:
        """One leader, and all live nodes share its last index, commit index and applied index."""
        lead = self.leader()
        if lead is None:
            return False
        node = self.nodes[lead].node
        assert node is not None
        for nid in self.live():
            n = self.node(nid)
            if not (n.last_index == node.last_index and n.commit_index == node.last_index
                    and n.last_applied == node.last_index):
                return False
        return True

    # ------------------------------------------------------------------ inspection
    def node(self, node_id: str) -> RaftNode:
        """The live ``RaftNode`` (raises if crashed)."""
        n = self.nodes[node_id].node
        if n is None:
            raise AssertionError(f"{node_id} is crashed")
        return n

    def live(self) -> list[str]:
        """Ids of running nodes (voters first)."""
        return [nid for nid in self.voter_ids + self.learner_ids if self.nodes[nid].alive]

    def leaders(self) -> list[str]:
        """Ids of all running nodes currently in the LEADER role (stale ones included; a learner
        promoted by a membership change can lead, S28)."""
        return [nid for nid in self.voter_ids + self.learner_ids
                if (n := self.nodes[nid].node) is not None and n.role is Role.LEADER]

    def leader(self) -> str | None:
        """The leader with the highest term, or None."""
        best: tuple[int, str] | None = None
        for nid in self.leaders():
            term = self.node(nid).term
            if best is None or term > best[0]:
                best = (term, nid)
        return best[1] if best else None

    def state(self, node_id: str) -> KVState:
        """Replicated key-value state machine of a node."""
        return self.nodes[node_id].kv

    def quorum(self) -> int:
        """Majority size of the voter set."""
        return len(self.voter_ids) // 2 + 1

    def summary(self) -> str:
        """One line per node for failure messages."""
        rows = []
        for nid in self.voter_ids + self.learner_ids:
            n = self.nodes[nid].node
            rows.append(f"{nid}:down" if n is None else
                        f"{nid}:{n.role.value[0]}t{n.term} li{n.last_index} c{n.commit_index} "
                        f"a{n.last_applied}")
        return " ".join(rows)

    # ------------------------------------------------------------------ client helpers
    def propose(self, node_id: str, type: str = "SET", data: dict[str, Any] | None = None,
                req_id: str | None = None) -> int | None:
        """Propose through a specific node (None unless it is a running leader)."""
        node = self.nodes[node_id].node
        if node is None:
            return None
        self._req += 1
        if data is None:
            data = {"key": f"k{self._req % 7}", "value": self._req}
        idx = node.propose(type, data, req_id or f"sim-{self._req}", self.now
                           + self.nodes[node_id].clock_offset)
        self._observe(node_id)
        return idx

    def propose_via_leader(self, type: str = "SET", data: dict[str, Any] | None = None,
                           req_id: str | None = None) -> int | None:
        """Propose through the current leader; returns the log index, or None if no leader."""
        lead = self.leader()
        return None if lead is None else self.propose(lead, type, data, req_id)

    def propose_config(self, voters: list[str]) -> tuple[str, int | None]:
        """Membership change through the current leader (D35, S28)."""
        lead = self.leader()
        if lead is None:
            return "NOT_LEADER", None
        sn = self.nodes[lead]
        out = self.node(lead).propose_config(voters, self.now + sn.clock_offset)
        self._observe(lead)
        return out

    def committed_index(self) -> int:
        """Highest index committed by any node so far."""
        return max(self.checker.committed, default=0)

    # ------------------------------------------------------------------ invariants
    def check_all(self) -> None:
        """Run the whole-cluster safety sweeps (also called periodically while running)."""
        self._ticks_since_sweep = 0
        if not self._check:
            return
        logs: dict[str, list[LogEntry]] = {}
        for nid in self.voter_ids + self.learner_ids:
            logs[nid] = self.nodes[nid].storage.load()[2]
        self.checker.check_logs(logs)
        self.checker.check_state({nid: sn.kv for nid, sn in self.nodes.items() if sn.alive})
