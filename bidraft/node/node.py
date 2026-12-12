"""The node process: wires transport, Raft, state machine, gateway, feed, faults and naming.

Role (CONTRACTS 8, plan Sections 4 and 5): one `Node` is one voter or edge process. It owns the
only clock and the only event loop; Raft itself is clock-free and is driven from `_tick_loop` with
wall-clock milliseconds (log timestamps are leader wall-clock time, so deadlines mean the same on
every machine; the state machine never reads a clock, D25).

Flow of a request: `MessageServer` -> `_handle` -> Raft message (sync, ordered) or client request
(async task) -> `Gateway` / read handlers / `Feed`. Flow of a commit: Raft applies an entry to
`AuctionState`, then calls `_on_applied`, which logs `commit`, wakes the waiting writer, publishes
the events to watchers and clears leader-duty bookkeeping.

Start-up: the server starts first, then the node registers with the name server (or reads its
static peer list) and waits for `expected_voters` voters before starting Raft, so every node
starts with the same voter set. Once running, the node keeps working if the name server dies.
"""
from __future__ import annotations

import asyncio
import contextlib
import hashlib
import json
import os
import random
import signal
import time
from pathlib import Path
from typing import Any

from bidraft.entries import LogEntry
from bidraft.faults import FaultLayer
from bidraft.messages import validate
from bidraft.metrics.recorders import FailoverWatch, LatencyRecorder, RateCounter
from bidraft.naming.client import NameClient
from bidraft.node.autoscaler import AutoscaleConfig, Autoscaler, edge_number, is_edge_id
from bidraft.node.config import EDGE, VOTER, NodeConfig
from bidraft.node.duties import LeaderDuties
from bidraft.node.feed import Feed
from bidraft.node.gateway import WRITE_TYPES, Gateway
from bidraft.obs import NodeLog
from bidraft.raft import CONFIG, FileStorage, RaftConfig, RaftNode, Role
from bidraft.raft.rpc import RAFT_TYPES
from bidraft.state_machine import AuctionState, Result
from bidraft.transport.auth import Authenticator
from bidraft.transport.client import PeerClient
from bidraft.transport.server import MessageServer, Reply

DUTY_PERIOD_MS = 50
AUTOSCALE_PERIOD_MS = 1000
REFRESH_PERIOD_S = 1.0
FETCH_WAIT_MS = 500            # edges pull (D35, S26): how long a voter holds an empty FETCH
MAX_FETCH_WAIT_MS = 2000
EDGE_LOAD_MAX_AGE_S = 10.0     # a load an edge sent with FETCH counts for this long
MAX_LOG_TAIL = 500
#: ADD_VOTER (D35, S28): the candidate's commit index may trail the leader's by at most this
#: many entries; the rest arrives with the first APPEND_ENTRIES after the change.
CATCH_UP_SLACK = 50


class Node:
    """One BidRaft process (voter or edge)."""

    def __init__(self, cfg: NodeConfig) -> None:
        """Create the node; nothing is opened until `start()`."""
        self.cfg = cfg
        self.port = cfg.port
        self.addrs: dict[str, tuple[str, int]] = {}
        self.roles: dict[str, str] = {}
        self.raft: RaftNode | None = None
        self._read_seq = 0                       # READ_INDEX request ids (fresh reads, D35)
        self.zones: dict[str, str] = {cfg.id: cfg.zone}   # node id -> zone (D35, S25)
        self.ns_loads: dict[str, float] = {}     # load per node from the name-server records
        self._fetch_loads: dict[str, tuple[float, float]] = {}   # edge -> (load, monotonic)
        self._applied_wake = asyncio.Event()     # set (and replaced) after every apply
        self._fetch_seq = 0
        self.fetch_source: str | None = None     # edge: the voter it currently fetches from
        self.state = AuctionState()
        self.gateway: Gateway | None = None
        self.duties: LeaderDuties | None = None
        self.feed = Feed(cfg.id)
        self.faults = FaultLayer(cfg.id)
        self.server: MessageServer | None = None
        self.client: PeerClient | None = None
        self.ns: NameClient | None = None
        self.ns_state = "none" if cfg.name_server is None else "down"
        self.registered = cfg.name_server is None
        self.log: NodeLog | None = None
        self.stop_event = asyncio.Event()
        self.started_at = 0.0
        self._last_now = 0
        self._tasks: list[asyncio.Task[None]] = []
        self._replay_until = 0
        self.bid_latency = LatencyRecorder(window=2000)
        self.bid_rate = RateCounter(window_ms=5000)
        self.commit_rate = RateCounter(window_ms=5000)
        self.failover = FailoverWatch()
        self.bids_total = 0
        self._applied_hash = hashlib.sha256(b"bidraft").hexdigest()   # see _apply
        self.autoscale_cfg = AutoscaleConfig.from_dict(cfg.autoscale)
        self.autoscaler = Autoscaler(self.autoscale_cfg)
        self.launcher_client: PeerClient | None = None
        self.auth: Authenticator | None = None   # cluster key (D35, S27), set in start()
        self.ns_role = cfg.role   # role registered with the name server; follows membership (S28)
        self.scale_log: list[dict[str, Any]] = []   # recent autoscaler actions (STATUS)
        self._edge_launcher: dict[str, int] = {}
        self._starting: set[str] = set()

    # ------------------------------------------------------------------ helpers

    def now(self) -> int:
        """Wall-clock milliseconds, never going backwards within this process."""
        self._last_now = max(self._last_now, int(time.time() * 1000))
        return self._last_now

    def _emit(self, event: str, /, **fields: Any) -> None:
        """Write to the node log if it is open."""
        if self.log is not None:
            self.log.log(event, **fields)

    def _context(self) -> dict[str, Any]:
        """Current term and role for the log lines."""
        r = self.raft
        return {"term": r.term if r else None, "role": r.role.value if r else None}

    def resolve(self, node_id: str) -> tuple[str, int] | None:
        """Address of a peer for the transport."""
        return self.addrs.get(node_id)

    def address_of(self, node_id: str | None) -> dict[str, Any] | None:
        """`{id, host, port}` of a node (for NOT_LEADER), or None if unknown."""
        if node_id is None:
            return None
        addr = self.addrs.get(node_id)
        return None if addr is None else {"id": node_id, "host": addr[0], "port": addr[1]}

    def load(self) -> float:
        """Load figure for the autoscaler: watchers plus writes in flight."""
        gw = self.gateway.inflight_count if self.gateway else 0
        return float(self.feed.count + gw)

    def _learn(self, records: list[dict[str, Any]]) -> None:
        """Update the address book from name-server records."""
        for r in records:
            self.addrs[r["node_id"]] = (str(r["host"]), int(r["port"]))
            self.roles[r["node_id"]] = str(r["role"])
            self.zones[r["node_id"]] = str(r.get("zone") or "")
            load = r.get("load")
            if isinstance(load, (int, float)) and not isinstance(load, bool):
                self.ns_loads[r["node_id"]] = float(load)

    def learn_lookup(self, records: list[dict[str, Any]]) -> None:
        """Apply a full name-server lookup: learn the records and forget edge nodes that left.

        Voters are never forgotten (the saved voter set must survive a name-server gap); an
        edge that is no longer listed stops being a learner (ISSUE-414).
        """
        self._learn(records)
        alive = {str(r["node_id"]) for r in records}
        for gone in self._edge_ids():
            if gone not in alive:
                self.roles.pop(gone, None)
                self.addrs.pop(gone, None)
                self.ns_loads.pop(gone, None)

    # ------------------------------------------------------------------ lifecycle

    async def start(self) -> None:
        """Open storage and the log, start listening, bootstrap, and start Raft."""
        cfg = self.cfg
        self.started_at = time.monotonic()
        data = Path(cfg.data_dir)
        data.mkdir(parents=True, exist_ok=True)
        self.log = NodeLog(data / "events.jsonl", cfg.id, self._context)
        # The same layer must feed the client (outgoing) and the server (incoming): ISSUE-501.
        self.faults = FaultLayer(cfg.id, self.log.log)
        self.auth = Authenticator.from_file(cfg.cluster_key_file or None)
        self.client = PeerClient(self.resolve, cfg.id, self.faults, logger=self.log.log,
                                 auth=self.auth)
        self.server = MessageServer(cfg.bind_host, cfg.port, self._handle, faults=self.faults,
                                    logger=self.log.log, concurrent_async=True, auth=self.auth)
        await self.server.start()
        self.port = self.server.bound_port
        self.addrs[cfg.id] = (cfg.host, self.port)
        self.roles[cfg.id] = cfg.role
        self._emit("node_start", port=self.port, node_role=cfg.role, data_dir=str(data))
        storage = FileStorage(data)
        logged = self._logged_voters(storage)
        if logged is not None:
            # our log already holds a membership change (S28): register with the role it gives
            # us, not the one in the config file (a removed voter, a promoted edge)
            self.ns_role = VOTER if cfg.id in logged else EDGE
            self.roles[cfg.id] = self.ns_role
        voters = await self._bootstrap(logged)
        self._start_raft(voters, storage)
        if self.autoscale_cfg.enabled and not cfg.is_edge:
            launchers = self.autoscale_cfg.launchers
            def launcher_addr(dst: str) -> tuple[str, int]:
                entry = launchers[int(dst[1:])]
                return str(entry["host"]), int(entry["port"])

            self.launcher_client = PeerClient(launcher_addr, cfg.id, None, logger=self.log.log,
                                              auth=self.auth)
        self._tasks.append(asyncio.ensure_future(self._tick_loop()))
        assert self.raft is not None
        if not self.raft.config.push_to_learners:
            # every node: it idles while the node is a voter, so a voter removed by a membership
            # change (S28) keeps up as a learner, and a promoted edge stops pulling
            self._tasks.append(asyncio.ensure_future(self._fetch_loop()))
        if cfg.name_server is not None:
            self._tasks.append(asyncio.ensure_future(self._refresh_loop()))
        self._emit("node_ready", voters=voters)

    async def stop(self) -> None:
        """Stop tasks, close connections and the log."""
        self.stop_event.set()
        for t in self._tasks:
            t.cancel()
        await asyncio.gather(*self._tasks, return_exceptions=True)
        self._tasks.clear()
        self.feed.close()
        if self.server is not None:
            await self.server.stop()
        if self.client is not None:
            await self.client.close()
        if self.ns is not None:
            await self.ns.close()
        if self.launcher_client is not None:
            await self.launcher_client.close()
        if self.log is not None:
            self._emit("node_stop")
            self.log.close()

    async def run(self) -> None:
        """Run until SIGTERM/SIGINT (or `stop_event`)."""
        loop = asyncio.get_running_loop()
        for sig in (signal.SIGINT, signal.SIGTERM):
            with contextlib.suppress(NotImplementedError, RuntimeError):
                loop.add_signal_handler(sig, self.stop_event.set)
        try:
            starter = asyncio.ensure_future(self.start())
            waiter = asyncio.ensure_future(self.stop_event.wait())
            await asyncio.wait({starter, waiter}, return_when=asyncio.FIRST_COMPLETED)
            if starter.done():
                starter.result()
                await waiter
            else:
                starter.cancel()
        finally:
            await self.stop()

    # ------------------------------------------------------------------ bootstrap

    @staticmethod
    def _logged_voters(storage: FileStorage) -> list[str] | None:
        """The voter set of the latest CONFIG entry in our log, or None if there is none."""
        _, _, entries = storage.load()
        for e in reversed(entries):
            if e.type == CONFIG:
                return sorted(str(v) for v in e.data["voters"])
        return None

    async def _bootstrap(self, logged: list[str] | None = None) -> list[str]:
        """Find the start-up voter set: from the name server (plan Section 4) or the static list.

        A node that has joined before keeps the voter set in `bootstrap.json`; if the name server
        does not answer within `bootstrap_wait_s` it starts from that (ISSUE-401). A node that has
        never joined cannot know its peers and waits for the name server. ``logged`` is the voter
        set of the latest CONFIG in our log (S28): Raft takes the voters from the log then, so the
        start-up set only has to be the one the cluster began with.
        """
        cfg = self.cfg
        if cfg.name_server is not None:
            voters = await self._bootstrap_from_name_server(logged)
        else:
            for pid, p in cfg.peers.items():
                if pid != cfg.id:
                    self.addrs[pid] = (str(p["host"]), int(p["port"]))
                    self.zones[pid] = str(p.get("zone") or "")
                self.roles[pid] = str(p.get("role", VOTER))
            voters = sorted(pid for pid, role in self.roles.items() if role == VOTER)
        if logged is None and cfg.role == VOTER and cfg.id not in voters:
            raise RuntimeError("%s is not among the first %d voters %s" % (
                cfg.id, cfg.expected_voters, voters))
        return voters

    async def _bootstrap_from_name_server(self, logged: list[str] | None = None) -> list[str]:
        """Register, wait for the voters, remember them; fall back to the saved set if known.

        With a CONFIG in our log (``logged``) the name server's voter records no longer give the
        start-up set (they follow membership changes), so the node starts from the saved set (or
        the logged one) without waiting for ``expected_voters`` voters.
        """
        cfg = self.cfg
        assert cfg.name_server is not None
        ns = NameClient(cfg.id, str(cfg.name_server["host"]), int(cfg.name_server["port"]),
                        faults=None, logger=self.log.log if self.log else None, auth=self.auth)
        self.ns = ns
        saved = self._load_bootstrap()
        if saved is not None and len(saved["voters"]) != cfg.expected_voters:
            # a set from a cluster of another size (ISSUE-412): never start from it
            self._emit("saved_voter_set_ignored", saved=saved["voters"],
                       expected=cfg.expected_voters)
            saved = None
        # Heartbeats run for the whole life of the node: they also register us later if the name
        # server was down at start-up.
        self._tasks.append(asyncio.ensure_future(ns.keep_alive(
            cfg.id, lambda: self.ns_role, cfg.host, self.port, cfg.heartbeat_s, self.stop_event,
            zone=cfg.zone, load=self.load)))

        if logged is not None:
            return await self._rejoin_after_change(ns, saved, logged)

        async def join() -> list[dict[str, Any]]:
            while not await self._try_register(ns):
                await asyncio.sleep(0.25)
            return await ns.wait_for_voters(cfg.expected_voters)

        try:
            if saved is None:
                records = await join()
            else:
                records = await asyncio.wait_for(join(), cfg.bootstrap_wait_s)
        except asyncio.TimeoutError:
            assert saved is not None
            self._emit("bootstrap_from_saved", voters=saved["voters"])
            for pid, addr in saved["addrs"].items():
                self.addrs.setdefault(pid, (str(addr[0]), int(addr[1])))
            self.roles.update(saved["roles"])
            self.registered = True   # the name server is optional once the voters are known
            return list(saved["voters"])
        self.registered = True
        self.ns_state = "ok"
        self._learn(records)
        voters = sorted(r["node_id"] for r in records)[:cfg.expected_voters]
        self._save_bootstrap(voters)
        return voters

    async def _rejoin_after_change(self, ns: NameClient, saved: dict[str, Any] | None,
                                   logged: list[str]) -> list[str]:
        """Restart of a node whose log holds a membership change (S28).

        Addresses come from the saved file and, if the name server answers within
        `bootstrap_wait_s`, from a lookup; the heartbeats register us later otherwise. The
        start-up set is the saved one (identical on every node that joined with it), else the
        logged set; nothing is saved, so `bootstrap.json` keeps the set the cluster began with.
        """
        if saved is not None:
            for pid, addr in saved["addrs"].items():
                self.addrs.setdefault(pid, (str(addr[0]), int(addr[1])))
            self.roles.update(saved["roles"])
            self.roles[self.cfg.id] = self.ns_role
        with contextlib.suppress(asyncio.TimeoutError, ConnectionError):
            if await asyncio.wait_for(self._try_register(ns), self.cfg.bootstrap_wait_s):
                self.learn_lookup(await asyncio.wait_for(ns.lookup(), self.cfg.bootstrap_wait_s))
                self.ns_state = "ok"
        self.roles[self.cfg.id] = self.ns_role
        self.registered = True
        base = list(saved["voters"]) if saved is not None else list(logged)
        self._emit("bootstrap_after_change", voters=base, logged=logged, node_role=self.ns_role)
        return base

    async def _try_register(self, ns: NameClient) -> bool:
        """One registration attempt; False when the name server cannot be reached."""
        try:
            return await ns.register(self.cfg.id, self.ns_role, self.cfg.host, self.port,
                                     zone=self.cfg.zone)
        except (asyncio.TimeoutError, ConnectionError):
            return False

    async def _reregister(self, ns: NameClient) -> None:
        """Register again with the current role (after a membership change, S28)."""
        await self._try_register(ns)

    def _bootstrap_path(self) -> Path:
        """Where the voter set is remembered."""
        return Path(self.cfg.data_dir) / "bootstrap.json"

    def _load_bootstrap(self) -> dict[str, Any] | None:
        """The saved voter set, or None if this node never joined (or the file is unreadable)."""
        try:
            raw = json.loads(self._bootstrap_path().read_text(encoding="utf-8"))
            if isinstance(raw["voters"], list) and isinstance(raw["addrs"], dict):
                return dict(raw)
        except (OSError, ValueError, KeyError):
            pass
        return None

    def _save_bootstrap(self, voters: list[str]) -> None:
        """Remember the voter set and the peers' addresses (atomic write)."""
        data = {"voters": voters,
                "addrs": {i: list(a) for i, a in self.addrs.items() if i != self.cfg.id},
                "roles": dict(self.roles)}
        path = self._bootstrap_path()
        tmp = path.with_name(path.name + ".tmp")
        tmp.write_text(json.dumps(data, sort_keys=True), encoding="utf-8")
        os.replace(tmp, path)

    def _start_raft(self, voters: list[str], storage: FileStorage) -> None:
        """Create Raft, the gateway and the leader duties, and start Raft."""
        cfg = self.cfg
        assert self.client is not None
        client = self.client
        # Edges pull committed entries from a voter (D35, S26) unless the config says push.
        tunables: dict[str, Any] = {"push_to_learners": False, **cfg.raft}
        raft_cfg = RaftConfig(**tunables)
        raft = RaftNode(
            cfg.id, voters, storage, lambda dst, msg: client.send(dst, msg), self._apply,
            random.Random(cfg.seed), raft_cfg, learner=cfg.id not in voters,
            learners=self._edge_ids())
        self.raft = raft
        self.gateway = Gateway(cfg.id, raft, self.state, self.now, self.address_of,
                               self._forward, increment=cfg.increment,
                               timeout_s=cfg.commit_timeout_s)
        self.duties = LeaderDuties(raft, self.state, self.now, self.gateway.ready)
        raft.on_role_change = self._on_role_change
        raft.load_fn = self.load
        raft.add_listener(self._on_applied)
        raft.start(self.now())
        self._replay_until = raft.last_index

    def _edge_ids(self) -> list[str]:
        """Ids of the known edge nodes."""
        return sorted(i for i, role in self.roles.items() if role == EDGE and i != self.cfg.id)

    def _sync_learners(self) -> None:
        """Voters replicate to every edge node they know (and stop for the ones that left)."""
        raft = self.raft
        if raft is None or raft.is_learner:
            return
        edges = set(self._edge_ids()) - set(raft.voters)   # a promoted edge is a voter (S28)
        for e in edges - set(raft.learners):
            raft.add_learner(e)
        if self.cfg.name_server is not None:
            for gone in set(raft.learners) - edges:
                raft.remove_learner(gone)

    # ------------------------------------------------------------------ Raft callbacks

    def _apply(self, entry: LogEntry) -> Result:
        """Apply one committed entry to the state machine and log it for the checker."""
        result = self.state.apply(entry)
        # Running hash of the applied entries: STATUS reports it as `digest`. Hashing the whole
        # state per STATUS stalled the event loop for over a second (ISSUE-405); equal
        # (applied, hash) on two nodes means the same entries in the same order: the same state.
        line = json.dumps(entry.to_dict(), sort_keys=True, separators=(",", ":"))
        self._applied_hash = hashlib.sha256((self._applied_hash + line).encode()).hexdigest()
        self._emit("commit", index=entry.index, entry_term=entry.term, etype=entry.type,
                   req_id=entry.req_id, ok=result.ok, code=result.code)
        return result

    def _on_applied(self, entry: LogEntry, result: Result) -> None:
        """After every apply: wake writers, publish events, update metrics."""
        assert self.gateway is not None and self.duties is not None
        wake, self._applied_wake = self._applied_wake, asyncio.Event()
        wake.set()                                   # long-polling FETCH requests (D35, S26)
        self.gateway.on_applied(entry, result)
        self.duties.applied(entry)
        if result.events and not result.duplicate:
            self.feed.publish(entry.index, result.events)
        if entry.index > self._replay_until:
            self.commit_rate.mark()
            if entry.type in ("BID", "MAX_BID") and result.ok and not result.duplicate:
                self.bids_total += 1
                self.bid_rate.mark()

    def _on_role_change(self, role: Role, term: int) -> None:
        """Log the change and let the gateway release writers if we stopped leading."""
        self._emit("role_change", new_role=role.value, new_term=term)
        if self.gateway is not None:
            self.gateway.on_role_change(role, term)
        want = EDGE if role is Role.LEARNER else VOTER
        if want != self.ns_role:
            # a membership change made us a voter or a learner (D35, S28): tell the name server
            self.ns_role = want
            self.roles[self.cfg.id] = want
            if self.ns is not None:
                self._tasks.append(asyncio.ensure_future(self._reregister(self.ns)))

    # ------------------------------------------------------------------ loops

    async def _tick_loop(self) -> None:
        """Drive Raft timers and the leader duties; never dies from an exception."""
        assert self.raft is not None and self.duties is not None
        period = self.cfg.tick_ms / 1000
        next_duty = 0
        next_scale = 0
        while not self.stop_event.is_set():
            try:
                now = self.now()
                self.raft.tick(now)
                self._watch_leader()
                if now >= next_duty:
                    next_duty = now + DUTY_PERIOD_MS
                    self.duties.step()
                    self._sync_learners()
                    self.feed.reap()
                if now >= next_scale:
                    next_scale = now + AUTOSCALE_PERIOD_MS
                    self._autoscale_step(now)
            except Exception as exc:  # a bug in one tick must not stop the node
                self._emit("tick_error", error=repr(exc))
            await asyncio.sleep(period)

    def _autoscale_step(self, now: int) -> None:
        """Leader only: feed the loads to the autoscaler and carry out its decision."""
        raft, gw = self.raft, self.gateway
        if not self.autoscale_cfg.enabled or raft is None or gw is None:
            return
        if raft.role is not Role.LEADER or not gw.ready():
            self.autoscaler.reset()
            return
        voter_loads = {self.cfg.id: self.load()}
        voter_loads.update({p: raft.peer_load.get(p, 0.0) for p in raft.voters
                            if p != self.cfg.id})
        # only `eN` learners: a voter removed by a membership change is a learner too (S28)
        edge_loads = {e: self._edge_load(e) for e in raft.learners if is_edge_id(e)}
        action = self.autoscaler.decide(voter_loads, edge_loads, now)
        if action is not None:
            self._tasks.append(asyncio.ensure_future(self._scale(action[0], action[1])))

    def _edge_load(self, edge: str) -> float:
        """Load of an edge node for the autoscaler. With pull (D35, S26) the leader hears from
        an edge only if the edge fetches from it, so the name-server record (whose heartbeats
        carry the load, S25) is the main source. An unknown load is infinite: an edge nobody
        has heard about is never taken for idle and stopped."""
        raft = self.raft
        assert raft is not None
        if raft.config.push_to_learners:
            return raft.peer_load.get(edge, 0.0)
        fetched = self._fetch_loads.get(edge)
        if fetched is not None and time.monotonic() - fetched[1] < EDGE_LOAD_MAX_AGE_S:
            return fetched[0]
        return self.ns_loads.get(edge, float("inf"))

    async def _scale(self, kind: str, edge_id: str | None) -> None:
        """Ask a launcher to start a new edge node or stop an existing one."""
        assert self.raft is not None and self.launcher_client is not None
        launchers = self.autoscale_cfg.launchers
        try:
            if kind == "start":
                # a promoted edge is a voter now (S28): its id stays taken
                existing = sorted(set(self.raft.learners) | set(self.raft.voters)
                                  | self._starting)
                edge_id = self.autoscaler.next_edge_id(existing)
                idx = (edge_number(edge_id) - 1) % len(launchers)   # eN lives on machine N-1
                self._edge_launcher[edge_id] = idx
                port = self.autoscale_cfg.edge_port_base + edge_number(edge_id)
                self._starting.add(edge_id)
                msg = {"type": "START_EDGE", "node_id": edge_id, "port": port}
            else:
                assert edge_id is not None
                idx = self._edge_launcher.get(edge_id, self._launcher_for(edge_id))
                msg = {"type": "STOP_EDGE", "node_id": edge_id}
            msg.update({"from": self.cfg.id, "req_id": "%s-scale-%d" % (self.cfg.id, self.now())})
            reply = await self.launcher_client.request("L%d" % idx, msg, 15.0)
            ok = bool(reply.get("ok"))
        except (asyncio.TimeoutError, ConnectionError, ValueError) as exc:
            ok = False
            self._emit("autoscale_error", action=kind, edge=edge_id, error=repr(exc))
        entry = {"ts": self.now(), "action": kind, "edge": edge_id, "ok": ok}
        self.scale_log = (self.scale_log + [entry])[-10:]
        self._emit("autoscale", **{("scale_" + k): v for k, v in entry.items()})
        if edge_id is not None and kind == "start":
            self._starting.discard(edge_id)

    def _launcher_for(self, edge_id: str) -> int:
        """Index of the launcher on the machine that hosts `edge_id` (first one if unknown)."""
        addr = self.addrs.get(edge_id)
        for i, ln in enumerate(self.autoscale_cfg.launchers):
            if addr is not None and ln.get("host") == addr[0]:
                return i
        return 0

    def _watch_leader(self) -> None:
        """Measure failover: time from losing sight of a leader to knowing a new one."""
        assert self.raft is not None
        leader = self.raft.leader_id
        ms = self.failover.observe(leader)
        if ms is not None:
            self._emit("failover", ms=ms, leader=leader)

    async def _refresh_loop(self) -> None:
        """Keep the address book (voters and edge nodes) fresh from the name server."""
        assert self.ns is not None
        while not self.stop_event.is_set():
            try:
                self.learn_lookup(await self.ns.lookup())
                self.ns_state = "ok"
            except (asyncio.TimeoutError, ConnectionError):
                self.ns_state = "down"
            await asyncio.sleep(REFRESH_PERIOD_S)

    # ------------------------------------------------------------------ request handling

    async def _forward(self, leader: str, msg: dict[str, Any]) -> dict[str, Any]:
        """Edge node: send a client request to the leader and return its reply."""
        assert self.client is not None
        out = dict(msg)
        out["from"] = self.cfg.id
        return await self.client.request(leader, out, self.cfg.commit_timeout_s + 1.0)

    def _handle(self, msg: dict[str, Any], reply: Reply) -> Any:
        """Server entry point. Raft messages are handled synchronously, in arrival order."""
        if msg["type"] in RAFT_TYPES:
            if self.raft is not None:
                self.raft.receive(str(msg.get("from")), msg, self.now())
            return None
        return self._handle_client(msg, reply)

    def _result(self, ok: bool, code: str, data: dict[str, Any] | None = None) -> dict[str, Any]:
        """A RESULT message body (the transport adds `reply_to`)."""
        return {"type": "RESULT", "from": self.cfg.id, "req_id": "%s-r" % self.cfg.id, "ok": ok,
                "code": code, "data": data or {}}

    async def _handle_client(self, msg: dict[str, Any], reply: Reply) -> None:
        """Answer one client, dashboard or operator request."""
        kind = msg["type"]
        error = validate(msg)
        if error:
            await reply(self._result(False, "INVALID", {"error": error}))
            return
        if self.raft is None or self.gateway is None:
            if kind in WRITE_TYPES:
                await reply({"type": "NOT_LEADER", "from": self.cfg.id, "req_id": "starting",
                             "leader": None})
            else:
                await reply(self._result(False, "STARTING"))
            return
        if kind in WRITE_TYPES:
            started = time.monotonic()
            out = await self.gateway.handle_write(msg)
            await reply(out)
            if kind == "PLACE_BID" and out.get("ok"):
                self.bid_latency.record((time.monotonic() - started) * 1000)
        elif kind == "QUERY":
            await reply(await self._fresh_query(msg) if msg.get("fresh") else self._query(msg))
        elif kind == "FETCH":
            await reply(await self._serve_fetch(msg))
        elif kind == "READ_INDEX":
            index = await self.read_index()
            await reply(self._result(True, "OK", {"read_index": index}) if index is not None
                        else self._result(False, "NOT_LEADER", {"leader": self.raft.leader_id}))
        elif kind == "SUBSCRIBE":
            self.feed.subscribe(str(msg["auction_id"]), int(msg.get("since", 0) or 0), reply,
                                lambda: reply.closed)
        elif kind == "STATUS":
            await reply(self._result(True, "OK", self.status()))
        elif kind == "LOG_TAIL":
            await reply(self._result(True, "OK", self._log_tail(int(msg.get("n", 20) or 20),
                                                                self._may_show_secrets(msg))))
        elif kind == "METRICS":
            await reply(self._result(True, "OK", self.metrics()))
        elif kind in ("ADD_VOTER", "REMOVE_VOTER"):
            await reply(await self._membership(kind, msg.get("node_id")))
        else:
            await reply(self._result(False, "UNSUPPORTED", {"type": kind}))

    # ------------------------------------------------------------------ membership (D35, S28)
    async def _membership(self, kind: str, target: Any) -> dict[str, Any]:
        """Leader: add or remove one voter (Raft thesis 4.1, one change at a time).

        ADD_VOTER promotes a running learner (an edge) that has caught up: its commit index
        (asked with STATUS) is within `CATCH_UP_SLACK` of ours. REMOVE_VOTER makes a voter a
        learner. The answer waits until the CONFIG entry is committed. Error codes: see
        `RaftNode.propose_config`, plus NOT_LEADER, UNKNOWN_NODE, NOT_CAUGHT_UP,
        ALREADY_VOTER, NOT_A_VOTER and TIMEOUT."""
        raft, gateway = self.raft, self.gateway
        assert raft is not None and gateway is not None
        if not isinstance(target, str) or not target:
            return self._result(False, "INVALID", {"error": "node_id must be a non-empty string"})
        if raft.role is not Role.LEADER or not gateway.ready():
            return self._result(False, "NOT_LEADER", {"leader": raft.leader_id})
        voters = list(raft.voters)
        if kind == "ADD_VOTER":
            if target in voters:
                return self._result(False, "ALREADY_VOTER", {"voters": voters})
            if target not in self.addrs:
                return self._result(False, "UNKNOWN_NODE", {"node_id": target})
            behind = await self._behind(target)
            if behind is None or behind > CATCH_UP_SLACK:
                return self._result(False, "NOT_CAUGHT_UP",
                                    {"node_id": target, "behind": behind,
                                     "slack": CATCH_UP_SLACK})
            new = voters + [target]
        else:
            if target not in voters:
                return self._result(False, "NOT_A_VOTER", {"voters": voters})
            new = [v for v in voters if v != target]
        code, index = raft.propose_config(new, self.now())
        self._emit("membership_change", change=kind, node=target, code=code, index=index)
        if index is None:
            return self._result(False, code, {"voters": voters})
        loop = asyncio.get_running_loop()
        give_up = loop.time() + self.cfg.commit_timeout_s
        term = raft.term
        while raft.commit_index < index:
            if raft.role is not Role.LEADER or raft.term != term or loop.time() > give_up:
                return self._result(False, "TIMEOUT", {"index": index})
            await asyncio.sleep(0.01)
        return self._result(True, "OK", {"index": index, "voters": list(raft.voters)})

    async def _behind(self, node: str) -> int | None:
        """How many entries `node`'s commit index trails ours (None if it does not answer)."""
        raft, client = self.raft, self.client
        assert raft is not None and client is not None
        self._fetch_seq += 1
        msg = {"type": "STATUS", "from": self.cfg.id,
               "req_id": "%s-cu-%d" % (self.cfg.id, self._fetch_seq)}
        try:
            reply = await client.request(node, msg, 2.0)
            commit = int((reply.get("data") or {})["commit"])
        except (asyncio.TimeoutError, ConnectionError, ValueError, KeyError, TypeError):
            return None
        return max(0, raft.commit_index - commit)

    # ------------------------------------------------------------------ edges pull (D35, S26)
    async def _serve_fetch(self, msg: dict[str, Any]) -> dict[str, Any]:
        """Voter: answer an edge's FETCH with committed entries after `prev_index`.

        Long poll: with nothing new, wait up to `wait_ms` for a commit. Committed entries never
        change, so any voter is a safe source. `prev_term` is checked like Raft's consistency
        check: if we hold `prev_index` committed with another term, the edge's tail never
        committed (left from push replication) and the answer is `FETCH_CONFLICT`."""
        raft = self.raft
        assert raft is not None
        if raft.is_learner:
            return self._result(False, "NOT_VOTER", {"leader": raft.leader_id})
        try:
            prev, prev_term = int(msg["prev_index"]), int(msg["prev_term"])
            limit = max(1, min(int(msg.get("max", 64)), 512))
            wait_ms = max(0, min(int(msg.get("wait_ms", 0)), MAX_FETCH_WAIT_MS))
            load = float(msg.get("load", 0) or 0)
        except (TypeError, ValueError):
            return self._result(False, "INVALID", {"error": "bad FETCH fields"})
        if prev < 0:
            return self._result(False, "INVALID", {"error": "prev_index must be >= 0"})
        self._fetch_loads[str(msg.get("from"))] = (load, time.monotonic())
        loop = asyncio.get_running_loop()
        give_up = loop.time() + wait_ms / 1000.0
        while raft.commit_index <= prev and not self.stop_event.is_set():
            left = give_up - loop.time()
            if left <= 0:
                break
            try:
                await asyncio.wait_for(self._applied_wake.wait(), left)
            except asyncio.TimeoutError:
                break
        view = {"commit": raft.commit_index, "term": raft.term, "leader": raft.leader_id}
        if prev <= raft.commit_index and raft.term_at(prev) != prev_term:
            return self._result(False, "FETCH_CONFLICT", view)
        entries = raft.committed_entries(prev + 1, limit)
        return self._result(True, "OK", {**view, "entries": [e.to_dict() for e in entries]})

    def _fetch_sources(self) -> list[str]:
        """Voters to fetch from, best first: same zone first (S25), then the others; without a
        zone the start is spread by the edge's id so edges do not all pick the same voter."""
        assert self.raft is not None
        voters = [v for v in sorted(self.raft.voters) if v in self.addrs and v != self.cfg.id]
        if not voters:
            return []
        if self.cfg.zone:
            return sorted(voters, key=lambda v: (self.zones.get(v, "") != self.cfg.zone, v))
        start = sum(map(ord, self.cfg.id)) % len(voters)
        return voters[start:] + voters[:start]

    async def _fetch_loop(self) -> None:
        """Edge: keep pulling committed entries from a voter (D35, S26). A source that fails,
        or has nothing new three times in a row, is replaced by the next one."""
        raft, client = self.raft, self.client
        assert raft is not None and client is not None
        turn = empty = 0
        while not self.stop_event.is_set():
            if not raft.is_learner or raft.pushed_recently(self.now()):
                await asyncio.sleep(0.2)      # a voter, or a leader is sending us entries (S28)
                continue
            sources = self._fetch_sources()
            if not sources:
                await asyncio.sleep(0.2)
                continue
            src = sources[turn % len(sources)]
            self.fetch_source = src
            self._fetch_seq += 1
            msg = {"type": "FETCH", "from": self.cfg.id,
                   "req_id": "%s-f-%d" % (self.cfg.id, self._fetch_seq),
                   "prev_index": raft.last_index, "prev_term": raft.last_term,
                   "max": raft.config.max_entries_per_append, "wait_ms": FETCH_WAIT_MS,
                   "load": self.load()}
            try:
                reply = await client.request(src, msg, FETCH_WAIT_MS / 1000.0 + 2.0)
            except (asyncio.TimeoutError, ConnectionError, ValueError):
                turn, empty = turn + 1, 0
                await asyncio.sleep(0.1)
                continue
            data = reply.get("data") or {}
            if reply.get("code") == "FETCH_CONFLICT":
                dropped = raft.drop_conflicting_last()
                self._emit("fetch_conflict", source=src, index=raft.last_index + dropped)
                if not dropped:
                    turn += 1
                    await asyncio.sleep(0.2)
                continue
            if not reply.get("ok"):
                turn, empty = turn + 1, 0
                await asyncio.sleep(0.1)
                continue
            entries = [LogEntry.from_dict(d) for d in data.get("entries", [])]
            leader = data.get("leader")
            got = raft.install_committed(entries, int(data.get("commit", 0)),
                                         int(data.get("term", 0)),
                                         str(leader) if leader else None, self.now())
            if got:
                empty = 0
            else:
                empty += 1
                if empty >= 3:
                    turn, empty = turn + 1, 0

    async def read_index(self) -> int | None:
        """Leader: ReadIndex (Raft thesis 6.4, D35/S23). Note the commit index, send one heartbeat
        round and wait until a majority answered a message sent after that; None if this node is
        not a ready leader or loses leadership or the round times out."""
        raft, gateway = self.raft, self.gateway
        assert raft is not None and gateway is not None
        if raft.role is not Role.LEADER or not gateway.ready():
            return None
        index, term = raft.commit_index, raft.term
        round_id = raft.heartbeat_now(self.now())   # numbered after every earlier send (428)
        if round_id is None:
            return None
        loop = asyncio.get_running_loop()
        give_up = loop.time() + raft.config.election_timeout_max_ms / 1000.0
        while not raft.leadership_confirmed(round_id):
            if raft.role is not Role.LEADER or raft.term != term or loop.time() > give_up:
                return None
            await asyncio.sleep(0.005)
        return index

    async def _fresh_index(self) -> int | None:
        """A read index from the leader: our own if we lead, else asked with READ_INDEX."""
        raft = self.raft
        assert raft is not None
        if raft.role is Role.LEADER:
            return await self.read_index()
        if raft.leader_id is None:
            return None
        self._read_seq += 1
        try:
            reply = await self._forward(raft.leader_id, {
                "type": "READ_INDEX", "req_id": "%s-ri-%d" % (self.cfg.id, self._read_seq)})
        except (asyncio.TimeoutError, ConnectionError, ValueError):
            return None
        index = reply.get("data", {}).get("read_index") if reply.get("ok") else None
        return index if isinstance(index, int) and not isinstance(index, bool) else None

    async def _fresh_query(self, msg: dict[str, Any]) -> dict[str, Any]:
        """QUERY with `fresh`: answer only after applying up to a leader-confirmed read index, so
        the answer includes every write confirmed before the read started (linearizable)."""
        raft = self.raft
        assert raft is not None
        index = await self._fresh_index()
        if index is None:
            return self._result(False, "UNAVAILABLE", {"error": "no leader confirmed a read index"})
        loop = asyncio.get_running_loop()
        give_up = loop.time() + self.cfg.commit_timeout_s
        while raft.last_applied < index:
            if loop.time() > give_up:
                return self._result(False, "UNAVAILABLE",
                                    {"error": "not caught up to read index %d" % index})
            await asyncio.sleep(0.005)
        out = self._query(msg)
        if out.get("ok"):
            out["data"]["read_index"] = index
            out["data"]["fresh"] = True
        return out

    def _query(self, msg: dict[str, Any]) -> dict[str, Any]:
        """QUERY: read the node's own applied state."""
        assert self.raft is not None
        what = msg.get("what")
        data: dict[str, Any]
        if what == "auctions":
            data = {"auctions": self.state.list_auctions()}
        elif what == "auction":
            data = {"auction": self.state.get_auction(str(msg.get("auction_id")))}
        elif what == "balance":
            user = str(msg.get("user", msg.get("from")))
            data = {"user": user, "balance": self.state.balance(user)}
        elif what == "balances":
            data = {"balances": dict(sorted(self.state.balances.items()))}
        elif what == "digest":
            data = {"digest": self.state.digest()}
        else:
            return self._result(False, "INVALID", {"error": "unknown what: %r" % (what,)})
        data["applied"] = self.raft.last_applied
        return self._result(True, "OK", data)

    # ------------------------------------------------------------------ introspection

    def status(self) -> dict[str, Any]:
        """STATUS data (CONTRACTS 8)."""
        raft = self.raft
        assert raft is not None and self.gateway is not None
        s = raft.status()
        caught_up = raft.leader_id is not None and raft.last_applied >= raft.commit_index
        leading = raft.role is Role.LEADER
        ready = self.registered and (self.gateway.ready() if leading else caught_up)
        return {
            "node_id": self.cfg.id, "node_role": self.ns_role, "role": s["role"],
            "term": s["term"], "leader": s["leader"], "commit": s["commit"],
            "applied": s["applied"], "last_index": s["last_index"], "load": self.load(),
            "ready": ready, "voters": s["voters"], "learners": s["learners"],
            "peers": {p: {"match": v["match_index"], "last_heard_ms": v["heard_ago_ms"],
                          "learner": v["learner"]} for p, v in s["peers"].items()},
            "uptime_s": round(time.monotonic() - self.started_at, 1),
            "name_server": self.ns_state, "faults": self.faults.describe(),
            "watchers": self.feed.count, "digest": self._applied_hash,
            "raft_stats": s["stats"], "gateway_stats": dict(self.gateway.stats),
            "address": {"host": self.cfg.host, "port": self.port},
            "autoscale": {"enabled": self.autoscale_cfg.enabled, "recent": list(self.scale_log)},
            "zone": self.cfg.zone, "fetch_source": self.fetch_source,
            "now_ms": self.now(),   # the node's clock, for Cristian offsets (S29, E1)
        }

    def metrics(self) -> dict[str, Any]:
        """METRICS data: bid latency, rates and the last failover time."""
        return {
            "bid_latency_ms": self.bid_latency.snapshot(),
            "commits_per_s": self.commit_rate.rate(),
            "bids_per_s": self.bid_rate.rate(),
            "failover_ms": self.failover.elapsed(),
            "bids_total": self.bids_total,
        }

    def _may_show_secrets(self, msg: dict[str, Any]) -> bool:
        """True if a LOG_TAIL may show proxy maxima: asked for with `show_secrets`, and signed
        with the cluster key when the node has one (D35, S27)."""
        if msg.get("show_secrets") is not True:
            return False
        return self.auth is None or self.auth.verify(msg)

    def _log_tail(self, n: int, show_secrets: bool = False) -> dict[str, Any]:
        """The last `n` committed log entries; the maximum of a MAX_BID is replaced by "hidden"
        unless `show_secrets` (problem #5: the operator view does not show it by default)."""
        assert self.raft is not None
        n = max(1, min(n, MAX_LOG_TAIL))
        commit = self.raft.commit_index
        start = max(1, commit - n + 1)
        entries = [e.to_dict() for e in self.raft.entries_from(start, n) if e.index <= commit]
        if not show_secrets:
            for entry in entries:
                if entry.get("type") == "MAX_BID" and isinstance(entry.get("data"), dict):
                    entry["data"] = {**entry["data"], "max": "hidden"}
        return {"entries": entries, "commit": commit, "redacted": not show_secrets}

