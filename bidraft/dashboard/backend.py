"""The dashboard's brain: polls the nodes, forwards writes, faults and process commands.

Role: everything the HTTP layer (`api.py`) needs, with no HTTP in it, so it can be tested
against fake nodes. It talks to the nodes only through the repository's own classes:
`Cluster` (addresses, SSH-tunnel `local` addresses, launchers), `UserClient` (writes with
leader redirection and idempotent retry, reads, the feed) and `PeerClient` (the launcher).

Design points:

* One background poller (about 1 s) asks every node for STATUS and METRICS in parallel and
  reads the auctions and balances from the best node (the ready leader, else the most up-to-date
  node). Browsers get the cached snapshot, so any number of open tabs puts the same small load
  on the cluster. A node that failed its last poll is probed with a plain TCP connect first, so
  no request piles up in a send queue for a dead node and is delivered long after (a stale FAULT
  or KILL arriving on a node that came back would be surprising).
* Writes go through one `UserClient`; the acting user goes in the message's `from` field and in
  the entry fields. Only whitelisted fields (see `validate.py`) are forwarded.
* The checker reads a data directory given on the command line only, never one from a request.
"""
from __future__ import annotations

import asyncio
import contextlib
import itertools
import json
import logging
import time
from collections.abc import Callable
from pathlib import Path
from typing import Any

from bidraft.checker.checks import check
from bidraft.checker.loader import load_confirmed, load_run
from bidraft.cli.client import UserClient
from bidraft.cli.cluster import Cluster
from bidraft.dashboard.httpd import HttpError
from bidraft.dashboard.hub import EventHub
from bidraft.transport.client import PeerClient

log = logging.getLogger("bidraft.dashboard")

WRITE_DEADLINE_S = 8.0
LAUNCHER_TIMEOUT_S = 20.0
MIN_POLL_GAP_S = 0.15
CHECKER_CACHE_S = 2.0


class NodeError(Exception):
    """A node (or launcher) could not be reached or did not answer in time."""


class Backend:
    """State and operations behind the dashboard API."""

    def __init__(self, cluster: Cluster, *, data_dir: Path | None = None,
                 confirmed_file: Path | None = None, poll_interval_s: float = 1.0,
                 call_timeout_s: float = 1.5,
                 clock: Callable[[], float] = time.time, show_secrets: bool = False) -> None:
        """Nothing is opened until `start()`. `show_secrets` asks nodes for the log tail with
        proxy maxima (they are hidden otherwise; on a cluster with a key the node also needs a
        signed request, so cluster.json must name the key file; D35, S27)."""
        self.cluster = cluster
        self.show_secrets = show_secrets
        self.data_dir = data_dir
        self.confirmed_file = confirmed_file
        self.poll_interval_s = poll_interval_s
        self.call_timeout_s = call_timeout_s
        self._clock = clock
        self._reader: UserClient | None = None
        self._writer: UserClient | None = None
        self._launchers: PeerClient | None = None
        self.hub = EventHub(cluster, self.choose_feed_node)
        self._snapshot: dict[str, Any] | None = None
        self._misses: dict[str, int] = {}
        self._poll_lock = asyncio.Lock()
        self._poke = asyncio.Event()
        self._last_poll = 0.0
        self._poller: asyncio.Task[None] | None = None
        self._launcher_ids = itertools.count(1)
        self._checker_cache: tuple[float, dict[str, Any]] | None = None

    # ------------------------------------------------------------------ lifecycle

    def now_ms(self) -> int:
        """The dashboard's wall clock in milliseconds."""
        return int(self._clock() * 1000)

    async def start(self) -> None:
        """Open the clients, take a first snapshot and start the poller and the feed."""
        self._reader = UserClient("dashboard", self.cluster, request_timeout_s=self.call_timeout_s)
        self._writer = UserClient("dashboard-w", self.cluster, request_timeout_s=3.0)
        self._launchers = PeerClient(self.cluster.launcher_addr, "dashboard",
                                     auth=self.cluster.authenticator())
        await self.poll_once()
        self._poller = asyncio.ensure_future(self._poll_loop())
        await self.hub.start()

    async def stop(self) -> None:
        """Stop every background task and close every connection."""
        await self.hub.stop()
        task, self._poller = self._poller, None
        if task is not None:
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)
        for client in (self._reader, self._writer):
            if client is not None:
                await client.close()
        if self._launchers is not None:
            await self._launchers.close()

    # ------------------------------------------------------------------ talking to nodes

    def _address(self, node: str) -> str:
        """`host:port` shown on the node card (the tunnel address when there is one)."""
        addr = self.cluster.resolve(node)
        return "%s:%d" % addr if addr else "?"

    async def _probe(self, addr: tuple[str, int] | None) -> bool:
        """True if a TCP connection to `addr` can be opened right now (0.6 s limit)."""
        if addr is None:
            return False
        try:
            _r, w = await asyncio.wait_for(asyncio.open_connection(*addr), 0.6)
        except (OSError, asyncio.TimeoutError):
            return False
        w.close()
        with contextlib.suppress(OSError, asyncio.CancelledError, RuntimeError):
            await w.wait_closed()
        return True

    async def call(self, node: str, type_: str, *, gate: bool = False,
                   **fields: Any) -> dict[str, Any]:
        """One read-style request to one node; NodeError when it cannot be reached.

        With `gate=True` (operations that must not be queued for a dead node) or after a failed
        poll the node is first probed with a TCP connect.
        """
        if node not in self.cluster.nodes or self._reader is None:
            raise NodeError("unknown node %s" % node)
        if gate or self._misses.get(node, 0) > 0:
            if not await self._probe(self.cluster.resolve(node)):
                raise NodeError("%s is not reachable" % node)
        try:
            return await asyncio.wait_for(self._reader.read(type_, node=node, **fields),
                                          self.call_timeout_s + 0.5)
        except (ConnectionError, asyncio.TimeoutError) as exc:
            raise NodeError("%s did not answer %s" % (node, type_)) from exc

    # ------------------------------------------------------------------ polling

    async def _poll_node(self, node: str) -> dict[str, Any]:
        """STATUS and METRICS of one node as a card dictionary."""
        started = time.monotonic()
        card: dict[str, Any] = {
            "id": node, "up": False, "status": None, "metrics": None, "rtt_ms": None,
            "error": None, "address": self._address(node), "launcher": self.launcher_for(node)}
        try:
            reply = await self.call(node, "STATUS")
            if reply.get("ok") is False:
                raise NodeError("%s: %s" % (reply.get("code"), reply.get("data")))
            card["status"] = reply.get("data", {})
            card["up"] = True
            card["rtt_ms"] = round((time.monotonic() - started) * 1000, 1)
            self._misses[node] = 0
            with contextlib.suppress(NodeError):
                card["metrics"] = (await self.call(node, "METRICS")).get("data")
        except NodeError as exc:
            card["error"] = str(exc)
            self._misses[node] = self._misses.get(node, 0) + 1
        return card

    async def poll_once(self, min_age_s: float = 0.0) -> None:
        """Refresh the snapshot (skipped when it is younger than `min_age_s`)."""
        if self._snapshot is not None and time.monotonic() - self._last_poll < min_age_s:
            return
        async with self._poll_lock:
            if self._snapshot is not None and time.monotonic() - self._last_poll < min_age_s:
                return
            ids = self.cluster.node_ids()
            cards = await asyncio.gather(*(self._poll_node(n) for n in ids))
            nodes = dict(zip(ids, cards, strict=True))
            snap = self._summarise(nodes)
            await self._read_auctions(snap)
            self._snapshot = snap
            self._last_poll = time.monotonic()

    async def _poll_loop(self) -> None:
        """Poll until cancelled; a poke (after a write or fault) shortens the wait."""
        while True:
            try:
                await asyncio.wait_for(self._poke.wait(), self.poll_interval_s)
                await asyncio.sleep(MIN_POLL_GAP_S)
            except asyncio.TimeoutError:
                pass
            self._poke.clear()
            try:
                await self.poll_once()
            except asyncio.CancelledError:
                raise
            except Exception:
                log.exception("poll failed")

    def poke(self) -> None:
        """Ask the poller to refresh soon."""
        self._poke.set()

    def _summarise(self, nodes: dict[str, dict[str, Any]]) -> dict[str, Any]:
        """Leader, quorum and the other cluster-wide fields from the node cards."""
        ready_leaders = [(c["status"].get("term", 0), n) for n, c in nodes.items()
                         if c["up"] and c["status"].get("role") == "LEADER"
                         and c["status"].get("ready")]
        leader = max(ready_leaders)[1] if ready_leaders else None
        # the leader's voter set, else the newest membership change any node knows (S28): a
        # node that missed a removal still lists the old, longer set (ISSUE-433)
        voters: list[str] = []
        if leader is not None:
            voters = list(nodes[leader]["status"].get("voters", []))
        else:
            known = [(int(c["status"].get("config_index", 0)), len(c["status"].get("voters", [])),
                      list(c["status"].get("voters", []))) for c in nodes.values() if c["up"]]
            if known:
                voters = max(known)[2]
        up_voters = [v for v in voters if nodes.get(v, {}).get("up")]
        previous = self._snapshot or {}
        return {
            "polled_at_ms": self.now_ms(),
            "poll_seq": int(previous.get("poll_seq", 0)) + 1,
            "nodes": nodes,
            "leader": leader,
            "has_leader": leader is not None,
            "any_up": any(c["up"] for c in nodes.values()),
            "voters": voters,
            "quorum": {"voters": len(voters), "up": len(up_voters),
                       "needed": len(voters) // 2 + 1 if voters else 0},
            "auctions": previous.get("auctions", []),
            "balances": previous.get("balances", {}),
            "applied": previous.get("applied", 0),
            "auctions_node": previous.get("auctions_node"),
            "auctions_stale": True,
            "launchers": sorted(self.cluster.launchers),
            "checker_configured": self.data_dir is not None,
        }

    def _ranked(self, snap: dict[str, Any]) -> list[str]:
        """Up nodes, best first: the ready leader, then ready nodes by applied index, then rest."""
        def key(n: str) -> tuple[int, int]:
            st = snap["nodes"][n]["status"]
            return (0 if n == snap["leader"] else (1 if st.get("ready") else 2),
                    -int(st.get("applied", 0)))
        return sorted((n for n, c in snap["nodes"].items() if c["up"]), key=key)

    async def _read_auctions(self, snap: dict[str, Any]) -> None:
        """Fill `auctions` and `balances` from the best node that answers."""
        for node in self._ranked(snap)[:2]:
            try:
                a = await self.call(node, "QUERY", what="auctions")
                b = await self.call(node, "QUERY", what="balances")
            except NodeError:
                continue
            if a.get("ok") and b.get("ok"):
                snap["auctions"] = a["data"].get("auctions", [])
                snap["balances"] = b["data"].get("balances", {})
                snap["applied"] = a["data"].get("applied", 0)
                snap["auctions_node"] = node
                snap["auctions_stale"] = False
                return

    def choose_feed_node(self, current: str | None) -> str | None:
        """Which node the live feed should follow (see `EventHub`)."""
        snap = self._snapshot
        if snap is None:
            return None
        ranked = self._ranked(snap)
        if not ranked:
            return None
        ready = [n for n in ranked if snap["nodes"][n]["status"].get("ready")]
        if current in ready or (not ready and current in ranked):
            return current
        return ready[0] if ready else ranked[0]

    # ------------------------------------------------------------------ read API

    async def state(self, fresh: bool = False) -> dict[str, Any]:
        """The cached snapshot plus this machine's clock, hub status and so on."""
        await self.poll_once(0.2 if fresh else self.poll_interval_s * 3)
        assert self._snapshot is not None
        snap = dict(self._snapshot)
        snap["server_now_ms"] = self.now_ms()
        snap["feed"] = self.hub.describe()
        return snap

    async def auctions(self, fresh: bool = False) -> dict[str, Any]:
        """Auctions and balances (from the best node), without the per-node details."""
        snap = await self.state(fresh)
        return {k: snap[k] for k in ("auctions", "balances", "applied", "auctions_node",
                                     "auctions_stale", "server_now_ms", "leader", "has_leader")}

    async def log_tail(self, node: str, n: int) -> dict[str, Any]:
        """The last `n` committed entries of one node."""
        try:
            extra = {"show_secrets": True} if self.show_secrets else {}
            reply = await self.call(node, "LOG_TAIL", gate=True, n=n, **extra)
        except NodeError as exc:
            raise HttpError(502, "NODE_UNREACHABLE", str(exc)) from exc
        if not reply.get("ok"):
            raise HttpError(502, str(reply.get("code")), "the node refused LOG_TAIL")
        data = dict(reply.get("data", {}))
        data["node"] = node
        return data

    async def metrics(self, fresh: bool = False) -> dict[str, Any]:
        """Per-node METRICS and a cluster summary (leader's latency and rates)."""
        snap = await self.state(fresh)
        nodes = {n: c["metrics"] for n, c in snap["nodes"].items()}
        source = nodes.get(snap["leader"] or "") or next(
            (m for m in nodes.values() if m), None) or {}
        failovers = [m["failover_ms"] for m in nodes.values()
                     if m and m.get("failover_ms") is not None]
        summary = {
            "bid_latency_ms": source.get("bid_latency_ms") or {},
            "commits_per_s": source.get("commits_per_s"),
            "bids_per_s": source.get("bids_per_s"),
            "bids_total": source.get("bids_total"),
            "failover_ms": max(failovers) if failovers else None,
        }
        return {"nodes": nodes, "leader": snap["leader"], "summary": summary,
                "server_now_ms": snap["server_now_ms"]}

    # ------------------------------------------------------------------ writes

    def preferred_nodes(self) -> list[str]:
        """Entry nodes for a write: the leader, then the other up nodes, then the down ones."""
        ids = self.cluster.node_ids()
        snap = self._snapshot
        if snap is None:
            return ids
        leader = snap["leader"]
        up = [n for n in ids if n != leader and snap["nodes"][n]["up"]]
        down = [n for n in ids if n != leader and not snap["nodes"][n]["up"]]
        return ([leader] if leader else []) + up + down

    async def write(self, user: str, type_: str, fields: dict[str, Any],
                    req_id: str | None) -> dict[str, Any]:
        """Forward one validated write and return a trimmed RESULT."""
        assert self._writer is not None
        self._writer.entry_nodes = self.preferred_nodes()
        rid = "%s.%s" % (user, req_id) if req_id else None
        sender = {"from": user}
        reply = await self._writer.write(type_, deadline_s=WRITE_DEADLINE_S, req_id=rid,
                                         **sender, **fields)
        self.poke()
        out: dict[str, Any] = {"ok": bool(reply.get("ok")), "code": reply.get("code"),
                               "data": reply.get("data", {}), "index": reply.get("index"),
                               "duplicate": bool(reply.get("duplicate")),
                               "node": self._writer.last_node}
        self._record_confirmed(reply, rid)
        return out

    def _record_confirmed(self, reply: dict[str, Any], rid: str | None) -> None:
        """Append `{req_id, index}` of a confirmed write for the checker (invariant 5)."""
        if self.confirmed_file is None or not reply.get("ok") or reply.get("index") is None:
            return
        try:
            with open(self.confirmed_file, "a", encoding="utf-8") as fh:
                fh.write(json.dumps({"req_id": reply.get("reply_to") or rid,
                                     "index": reply["index"]}) + "\n")
        except OSError:
            log.warning("could not append to %s", self.confirmed_file)

    # ------------------------------------------------------------------ faults

    async def _fault_one(self, node: str, action: str, targets: list[str], ms: int,
                         jitter_ms: int) -> dict[str, Any]:
        """Send one FAULT message and normalise the FAULT_REPLY."""
        fields: dict[str, Any] = {"action": action, "targets": targets}
        if action == "delay_to":
            fields.update(ms=ms, jitter_ms=jitter_ms)
        try:
            reply = await self.call(node, "FAULT", gate=True, **fields)
        except NodeError as exc:
            return {"ok": False, "node": node, "error": str(exc)}
        out: dict[str, Any] = {"ok": bool(reply.get("ok")), "node": node,
                               "action": reply.get("action"), "state": reply.get("state")}
        if reply.get("error"):
            out["error"] = reply["error"]
        return out

    async def fault(self, req: dict[str, Any]) -> dict[str, Any]:
        """Apply a validated fault request (`validate.fault_request`)."""
        action = req["action"]
        if action == "heal_all":
            ids = self.cluster.node_ids()
            results = await asyncio.gather(*(self._fault_one(n, "heal", [], 0, 0) for n in ids))
            self.poke()
            return {"ok": all(r["ok"] for r in results), "action": "heal_all",
                    "results": dict(zip(ids, results, strict=True))}
        wire = "partition" if action == "isolate" else action
        out = await self._fault_one(req["node"], wire, req["targets"], req["ms"],
                                    req["jitter_ms"])
        out["requested"] = action
        self.poke()
        return out

    # ------------------------------------------------------------------ process control

    def launcher_for(self, node: str) -> str | None:
        """Name of the launcher that manages `node`: its `launcher` field, else the launcher
        named after its `machine` (the `cluster.json` deploy.py wrote before ISSUE-432), else
        the only one."""
        entry = self.cluster.nodes.get(node, {})
        for named in (entry.get("launcher"), entry.get("machine")):
            if isinstance(named, str) and named in self.cluster.launchers:
                return named
        if len(self.cluster.launchers) == 1:
            return next(iter(self.cluster.launchers))
        return None

    async def _launcher_call(self, name: str, type_: str, **fields: Any) -> dict[str, Any]:
        """One request to a launcher; NodeError when it is unreachable."""
        assert self._launchers is not None
        if not await self._probe(self.cluster.launcher_addr(name)):
            raise NodeError("launcher %s is not reachable" % name)
        msg = {"type": type_, "from": "dashboard",
               "req_id": "dashboard-%d" % next(self._launcher_ids), **fields}
        try:
            reply = await self._launchers.request(name, msg, LAUNCHER_TIMEOUT_S)
        except (ConnectionError, asyncio.TimeoutError, ValueError) as exc:
            raise NodeError("launcher %s did not answer %s" % (name, type_)) from exc
        return {"ok": bool(reply.get("ok")), "code": reply.get("code"),
                "data": reply.get("data", {}), "launcher": name}

    async def proc(self, action: str, node: str | None) -> dict[str, Any]:
        """KILL / RESTART / SPAWN a node, or LIST what every launcher manages."""
        if action == "list":
            names = sorted(self.cluster.launchers)
            results = await asyncio.gather(
                *(self._launcher_call(n, "LIST") for n in names), return_exceptions=True)
            listing: dict[str, Any] = {}
            for lname, res in zip(names, results, strict=True):
                listing[lname] = ({"ok": False, "error": str(res)}
                                 if isinstance(res, BaseException) else res)
            return {"ok": True, "launchers": listing}
        assert node is not None
        name = self.launcher_for(node)
        if name is None:
            raise HttpError(409, "NO_LAUNCHER", "no launcher is configured for %s" % node)
        try:
            out = await self._launcher_call(name, action.upper(), node_id=node)
        except NodeError as exc:
            raise HttpError(502, "LAUNCHER_UNREACHABLE", str(exc)) from exc
        self._misses.pop(node, None)
        self.poke()
        return out

    # ------------------------------------------------------------------ checker

    def _run_checker(self) -> dict[str, Any]:
        """Run `bidraft.checker` over the configured data directory (blocking; run in a thread)."""
        assert self.data_dir is not None
        started = time.monotonic()
        base: dict[str, Any] = {"configured": True, "data_dir": str(self.data_dir),
                                "ran_at_ms": self.now_ms()}
        try:
            if not self.data_dir.is_dir():
                return {**base, "ok": None, "error": "no such directory"}
            logs, commit = load_run(self.data_dir)
            if not logs:
                return {**base, "ok": None, "error": "no node logs found in the directory"}
            confirmed = (load_confirmed(self.confirmed_file)
                         if self.confirmed_file is not None and self.confirmed_file.exists()
                         else None)
            report = check(logs, commit, confirmed)
        except Exception as exc:    # unreadable or corrupt files: report, never crash
            return {**base, "ok": None, "error": "%s: %s" % (type(exc).__name__, exc)}
        return {**base, "ok": report.ok, "error": None, "stats": report.stats,
                "violations": [{"invariant": v.invariant, "message": v.message}
                               for v in report.violations],
                "duration_ms": round((time.monotonic() - started) * 1000, 1)}

    async def checker(self, fresh: bool = False) -> dict[str, Any]:
        """The checker verdict for the configured data directory (cached for a moment)."""
        if self.data_dir is None:
            return {"configured": False, "ok": None}
        cached = self._checker_cache
        if cached is not None and not fresh and time.monotonic() - cached[0] < CHECKER_CACHE_S:
            return cached[1]
        result = await asyncio.to_thread(self._run_checker)
        self._checker_cache = (time.monotonic(), result)
        return result
