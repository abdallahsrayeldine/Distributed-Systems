"""Catalogue of every wire message (plan Section 7 plus the additions V04, V08, V11).

Role: single source of truth for message types, required fields and one example per type.
`docs/PROTOCOL.md` is generated from this module by `tools/gen_protocol.py`, and a hygiene
test fails when the two differ, so documentation cannot drift from the code.

Where it sits in the flow: transport carries plain dicts; gateway, naming, launcher, faults and
the dashboard build messages with `make()` and check incoming ones with `validate()`.

Conventions: every message is one JSON object with `type`, `from` (sender id) and `req_id`;
replies add `reply_to` (the request's `req_id`). Raft messages also carry `term`.
"""
from dataclasses import dataclass
from typing import Any

# The message families, used to group the generated documentation.
RAFT = "Raft (between voters, and from the leader to edge nodes)"
NAMING = "Name server (plan Section 4)"
CLIENT = "Users and gateways"
OPS = "Operations, testing and the dashboard"
LAUNCHER = "Per-machine launcher (decision D06, deviation V04)"


@dataclass(frozen=True)
class MessageSpec:
    """Definition of one message type."""

    type: str
    family: str
    sender: str
    receiver: str
    purpose: str
    required: tuple[str, ...]
    example: dict[str, Any]
    added: str = ""  # deviation id when the type is not in plan Section 7


def _ex(type_: str, frm: str, req: str, **fields: Any) -> dict[str, Any]:
    """Build an example message with the common envelope first."""
    return {"type": type_, "from": frm, "req_id": req, **fields}


_ENTRY = {
    "index": 7, "term": 2, "type": "BID", "ts": 1764684000000, "req_id": "alice-12",
    "data": {"auction_id": "a1", "user": "alice", "amount": 15},
}

SPECS: list[MessageSpec] = [
    MessageSpec(
        "REQUEST_VOTE", RAFT, "candidate", "voter",
        "Ask for a vote (or a pre-vote, D26). `clock_ms` is the candidate's clock: a voter refuses "
        "a candidate more than `max_clock_skew_ms` away from its own clock (D35).",
        ("term", "candidate_id", "last_log_index", "last_log_term", "prevote"),
        _ex("REQUEST_VOTE", "n2", "n2-31", term=3, candidate_id="n2", last_log_index=7,
            last_log_term=2, prevote=False, clock_ms=1764684000090)),
    MessageSpec(
        "VOTE", RAFT, "voter", "candidate", "Answer to REQUEST_VOTE.",
        ("term", "granted", "prevote"),
        _ex("VOTE", "n1", "n1-9", reply_to="n2-31", term=3, granted=True, prevote=False)),
    MessageSpec(
        "APPEND_ENTRIES", RAFT, "leader", "voter or edge node",
        "Replicate entries; empty `entries` is the heartbeat.",
        ("term", "leader_id", "prev_log_index", "prev_log_term", "entries", "leader_commit",
         "sent_ms"),
        _ex("APPEND_ENTRIES", "n1", "n1-40", term=3, leader_id="n1", prev_log_index=6,
            prev_log_term=2, entries=[_ENTRY], leader_commit=6, sent_ms=1764684000100)),
    MessageSpec(
        "APPEND_REPLY", RAFT, "voter or edge node", "leader",
        "Answer to APPEND_ENTRIES; carries the node's load for the autoscaler and its clock "
        "(`clock_ms`), from which the leader estimates the clock offset (D35).",
        ("term", "success", "match_index", "conflict_index", "load", "echo_ms"),
        _ex("APPEND_REPLY", "n2", "n2-33", reply_to="n1-40", term=3, success=True,
            match_index=7, conflict_index=0, load=12, echo_ms=1764684000100,
            clock_ms=1764684000104)),
    MessageSpec(
        "REGISTER", NAMING, "node", "name server",
        "Register a node (SRV-style record) with the name server; optional `zone` is the node's "
        "failure domain (D35).",
        ("node_id", "role", "host", "port"),
        _ex("REGISTER", "n1", "n1-1", node_id="n1", role="voter", host="128.214.11.91",
            port=47001, ttl_s=30, zone="svm-11")),
    MessageSpec(
        "HEARTBEAT", NAMING, "node", "name server",
        "Keep the record alive; three missed heartbeats remove it. Optional `load` (watchers plus "
        "writes in flight) lowers the node's SRV weight (D35).",
        ("node_id",),
        _ex("HEARTBEAT", "n1", "n1-2", node_id="n1", load=12)),
    MessageSpec(
        "LOOKUP", NAMING, "node or user", "name server",
        "Look up addresses (SRV-style query); the reply lists records with priority, weight, "
        "port, ttl and zone. With the caller's `zone`, nodes there get priority 0 and the "
        "others 1 (D35).",
        (),
        _ex("LOOKUP", "alice", "alice-1", role="voter", zone="svm-11-2")),
    MessageSpec(
        "CREATE_AUCTION", CLIENT, "user", "gateway or edge node",
        "Create an auction (appended to the log by the leader).",
        ("seller", "item", "start_price", "duration_ms"),
        _ex("CREATE_AUCTION", "seller1", "seller1-1", seller="seller1", item="old lamp",
            start_price=10, duration_ms=120000, increment=1)),
    MessageSpec(
        "DEPOSIT", CLIENT, "user", "gateway or edge node",
        "Add credits to a balance. Like every write it may carry `acked` (client sessions, D35).",
        ("user", "amount"),
        _ex("DEPOSIT", "alice", "alice.9f2c6a1be0d47e35#2", user="alice", amount=100,
            acked=2)),
    MessageSpec(
        "PLACE_BID", CLIENT, "user", "gateway or edge node",
        "Bid a fixed `amount` or give a `max` for automatic bidding (exactly one of the two). "
        "A write's `req_id` is `<client>#<seq>` and its optional `acked` is the lowest sequence "
        "number the client still waits for (D35).",
        ("auction_id", "user"),
        _ex("PLACE_BID", "alice", "alice.9f2c6a1be0d47e35#3", auction_id="a1", user="alice",
            max=40, acked=3)),
    MessageSpec(
        "RESULT", CLIENT, "any node", "requester",
        "Generic answer: `ok`, `code` (OK or an error code), `data` and, for log entries, "
        "the `index`.",
        ("ok", "code", "data"),
        _ex("RESULT", "n1", "n1-50", reply_to="alice.9f2c6a1be0d47e35#3", ok=True, code="OK",
            index=8,
            data={"auction_id": "a1", "price": 16, "leader": "alice", "leading": True,
                  "deadline": 1764684120000, "extended": False})),
    MessageSpec(
        "NOT_LEADER", CLIENT, "follower or edge node", "requester",
        "A write reached a node that is not the leader; `leader` says where to go (or null).",
        ("leader",),
        _ex("NOT_LEADER", "n2", "n2-60", reply_to="alice.9f2c6a1be0d47e35#3",
            leader={"id": "n1", "host": "128.214.11.91", "port": 47001})),
    MessageSpec(
        "QUERY", CLIENT, "user or dashboard", "any node",
        "Read committed state from the node's local copy: `what` is auctions, auction or balance. "
        "Default: fast, from what the node has applied (`applied` says how far). With "
        "`fresh: true` the node first gets a read index confirmed by the leader and waits until "
        "it has applied that far (ReadIndex, D35).",
        ("what",),
        _ex("QUERY", "alice", "alice-4", what="auction", auction_id="a1", fresh=True),
        added="V11"),
    MessageSpec(
        "READ_INDEX", CLIENT, "follower or edge node", "leader",
        "Ask the leader for a read index: it notes its commit index, confirms with one heartbeat "
        "round that it is still the leader, and answers `RESULT` with `data.read_index` (D35).",
        (),
        _ex("READ_INDEX", "n2", "n2-ri-1"), added="D35"),
    MessageSpec(
        "FETCH", CLIENT, "edge node", "any voter",
        "Edges pull (D35): ask a voter for committed entries after `prev_index`; the voter holds "
        "the request up to `wait_ms` when there is nothing new and answers `RESULT` with "
        "`data.entries`, `commit`, `term` and `leader`, or `FETCH_CONFLICT` when it holds "
        "`prev_index` committed with another term than `prev_term`. `load` is the edge's load "
        "(autoscaler).",
        ("prev_index", "prev_term"),
        _ex("FETCH", "e1", "e1-f-7", prev_index=41, prev_term=3, max=64, wait_ms=500, load=12),
        added="D35"),
    MessageSpec(
        "SUBSCRIBE", CLIENT, "watcher", "any node",
        "Watch one auction (or `*` for all). `since` replays committed events after that "
        "log index.",
        ("auction_id",),
        _ex("SUBSCRIBE", "watcher1", "watcher1-1", auction_id="a1", since=0)),
    MessageSpec(
        "EVENT", CLIENT, "any node", "watcher",
        "A committed change. `index` is the log index and `seq` numbers the events one entry "
        "produces, so watchers order and de-duplicate by (index, seq).",
        ("index", "seq", "event"),
        _ex("EVENT", "n3", "n3-70", index=8, seq=0,
            event={"type": "BID", "index": 8, "ts": 1764684000000, "auction_id": "a1",
                   "user": "alice", "kind": "max", "value": 40, "price": 16,
                   "leader": "alice"})),
    MessageSpec(
        "START_EDGE", OPS, "leader", "launcher",
        "Autoscaler asks a launcher to start an edge node.",
        ("node_id", "port"),
        _ex("START_EDGE", "n1", "n1-80", node_id="e1", port=47011)),
    MessageSpec(
        "STOP_EDGE", OPS, "leader", "launcher", "Autoscaler asks a launcher to stop an edge node.",
        ("node_id",),
        _ex("STOP_EDGE", "n1", "n1-81", node_id="e1")),
    MessageSpec(
        "STATUS", OPS, "anyone", "any node",
        "Role, term, leader, commit/applied index, load, readiness, per-peer replication state.",
        (),
        _ex("STATUS", "dashboard", "dash-1")),
    MessageSpec(
        "FAULT", OPS, "test script or dashboard", "any node",
        "Inject a fault (drop or delay messages, partition, heal). Testing only.",
        ("action",),
        _ex("FAULT", "dashboard", "dash-2", action="partition", targets=["n1"])),
    MessageSpec(
        "ADD_VOTER", OPS, "operator (CLI)", "leader",
        "Make a running learner (an edge that has caught up) a voter: one CONFIG entry, one "
        "change at a time, only after the NOOP of the leader's term is committed. The answer "
        "waits for the commit. Signed with the cluster key on a keyed cluster.",
        ("node_id",),
        _ex("ADD_VOTER", "ops", "ops-m1", node_id="e1"), added="D35"),
    MessageSpec(
        "REMOVE_VOTER", OPS, "operator (CLI)", "leader",
        "Make a voter a learner (it keeps running and pulling); never the leader itself. Same "
        "rules as ADD_VOTER.",
        ("node_id",),
        _ex("REMOVE_VOTER", "ops", "ops-m2", node_id="n3"), added="D35"),
    MessageSpec(
        "LOG_TAIL", OPS, "dashboard", "any node",
        "The last `n` committed log entries. The maximum of a MAX_BID shows as \"hidden\" "
        "unless `show_secrets` is true (and, on a cluster with a key, the request is signed; "
        "D35). The reply says `redacted`.",
        (),
        _ex("LOG_TAIL", "dashboard", "dash-3", n=20), added="V08"),
    MessageSpec(
        "METRICS", OPS, "dashboard", "any node",
        "Latency p50/p95, committed bids per second, last failover time.",
        (),
        _ex("METRICS", "dashboard", "dash-4"), added="V08"),
    MessageSpec(
        "SPAWN", LAUNCHER, "dashboard or leader", "launcher", "Start a node process.",
        ("node_id",),
        _ex("SPAWN", "dashboard", "dash-5", node_id="n1"), added="V04"),
    MessageSpec(
        "KILL", LAUNCHER, "dashboard", "launcher",
        "Kill a node process (found by pidfile, never by name; ISSUE-006). With `hard` true it "
        "is killed at once (SIGKILL, like a crash); otherwise it gets SIGTERM and a short grace.",
        ("node_id",),
        _ex("KILL", "dashboard", "dash-6", node_id="n1", hard=True), added="V04"),
    MessageSpec(
        "RESTART", LAUNCHER, "dashboard", "launcher", "Kill and start a node process again.",
        ("node_id",),
        _ex("RESTART", "dashboard", "dash-7", node_id="n1"), added="V04"),
    MessageSpec(
        "LIST", LAUNCHER, "dashboard", "launcher", "List the node processes this launcher manages.",
        (),
        _ex("LIST", "dashboard", "dash-8"), added="V04"),
]

BY_TYPE: dict[str, MessageSpec] = {s.type: s for s in SPECS}
MESSAGE_TYPES: tuple[str, ...] = tuple(BY_TYPE)


def validate(msg: dict[str, Any]) -> str | None:
    """Return None if `msg` is a well-formed message, else a short error string."""
    if not isinstance(msg, dict):
        return "message is not an object"
    for key in ("type", "from", "req_id"):
        if not isinstance(msg.get(key), str) or not msg[key]:
            return "missing or empty %r" % key
    spec = BY_TYPE.get(msg["type"])
    if spec is None:
        return "unknown type %r" % msg["type"]
    for field in spec.required:
        if field not in msg:
            return "%s lacks required field %r" % (spec.type, field)
    if spec.type == "PLACE_BID" and ("amount" in msg) == ("max" in msg):
        return "PLACE_BID needs exactly one of amount or max"
    return None


def make(type_: str, sender: str, req_id: str, **fields: Any) -> dict[str, Any]:
    """Build a message with the common envelope; raises ValueError if it is malformed."""
    msg: dict[str, Any] = {"type": type_, "from": sender, "req_id": req_id, **fields}
    error = validate(msg)
    if error:
        raise ValueError(error)
    return msg


def reply(request: dict[str, Any], type_: str, sender: str, req_id: str,
          **fields: Any) -> dict[str, Any]:
    """Build a reply to `request` (sets `reply_to`)."""
    return {"type": type_, "from": sender, "req_id": req_id, "reply_to": request.get("req_id"),
            **fields}
