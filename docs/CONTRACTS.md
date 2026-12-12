# Internal contracts

The interfaces between components, fixed before building so parts can be written and tested
independently. Source of truth for behaviour is the approved plan and `SPECS.md`; where this file
adds precision it says so (decisions D25-D27 in `DECISIONS.md`). Conventions:

- **Time** is an integer number of milliseconds (`ts`, `now_ms`). Never floats, never wall-clock
  inside deterministic code.
- **Ids** are strings: node ids (`n1`, `n2`, ...), user names, auction ids (`a1`, `a2`, ...),
  request ids.
- **Wire format**: one JSON object per line over TCP. Every message has `type`, `from` (sender
  node/user id) and `req_id`. Replies carry `reply_to` = the request's `req_id`.
- **Python**: 3.10, standard library only for everything under `bidraft/` except `cli/` and
  `dashboard/`. No `asyncio.TaskGroup` / `asyncio.timeout` (3.11). Type hints, dataclasses.

## 1. Log entry

```python
@dataclass(frozen=True)
class LogEntry:
    index: int      # 1-based position; assigned by the Raft leader
    term: int       # leader term in which it was appended
    type: str       # see section 2; Raft itself only knows "NOOP"
    ts: int         # leader time (ms) when appended; never decreases along the log
    req_id: str     # client request id, or a deterministic internal id (e.g. "close:a3")
    data: dict      # JSON-serialisable payload, schema per type
```
JSON form: `{"index":1,"term":1,"type":"NOOP","ts":1700000000000,"req_id":"n1-noop-1","data":{}}`.
Raft does not interpret `type`, `req_id` or `data`.

## 2. Entry types (state machine)

| type | data | applied effect |
|---|---|---|
| `NOOP` | `{}` | nothing (new leader's first entry, Raft 5.4.2) |
| `CONFIG` | `{"voters": [ids]}` | nothing in the auction state; Raft adopts the voter set when the entry is appended (D35, S28, V16); `req_id` `config:<term>:<index>` (reserved), exempt from idempotency |
| `DEPOSIT` | `{"user","amount"}` | `balance[user] += amount` (amount > 0) |
| `CREATE_AUCTION` | `{"seller","item","start_price","duration_ms","increment"?}` | new auction `a<N>` (N = running counter, starting at 1), `deadline = ts + duration_ms`, `increment` defaults to 1 |
| `BID` | `{"auction_id","user","amount"}` | manual bid, see 3.2 |
| `MAX_BID` | `{"auction_id","user","max"}` | proxy bid, see 3.2 |
| `CLOSE` | `{"auction_id"}` | appended by the leader when its clock passes the deadline, see 3.4 |
| `SETTLE` | `{"auction_id","attempt","payment_id"}` | appended by the leader after CLOSE, see 3.5 |
| `EXTEND` | reserved, unused (anti-sniping is derived inside BID/MAX_BID, deviation V07) | |

## 3. State machine rules (`bidraft/state_machine/`)

The state machine is deterministic: the only inputs to `apply` are the state and the entry. No clock,
no randomness, no I/O. `apply` mutates the state in place and returns a result (D25).

```python
class AuctionState:
    def apply(self, entry: LogEntry) -> Result: ...
    def to_dict(self) -> dict: ...        # canonical, JSON-serialisable, key-sorted-stable
    def digest(self) -> str: ...          # sha256 hex of canonical JSON of to_dict()
    def auctions_due(self, now_ms: int) -> list[str]: ...        # open auctions with deadline <= now_ms
    def pending_settlements(self) -> list[tuple[str, int]]: ...  # (auction_id, attempt) of closed, unsettled auctions
    def get_auction(self, auction_id: str) -> dict | None: ...   # public view (see 3.6)
    def list_auctions(self) -> list[dict]: ...
    def balance(self, user: str) -> int: ...

@dataclass(frozen=True)
class Result:
    ok: bool
    code: str            # "OK" or an error code below
    data: dict           # response payload (price, leader, auction_id, ...)
    events: list[dict]   # feed events caused by this entry (3.7); empty on rejection
    duplicate: bool = False
```

### 3.1 Idempotency (decision D25 = deviation V09)
`state.requests: dict[req_id, Result]` is part of the replicated state. If an entry's `req_id` is
already in it, `apply` changes nothing and returns the stored result with `duplicate=True`. The
leader's internal entries use deterministic ids (`close:<aid>`, `settle:<aid>:<attempt>`), so a
retried CLOSE or SETTLE is also harmless. `NOOP` is exempt.

**Client sessions (D35, ISSUE-427).** Clients use request ids `<client>#<seq>`: `client` is the user
name plus 16 random hex digits chosen once per client process, `seq` counts its writes from 1. These
ids are kept in `state.sessions[client]` = `{low, last_ts, answers: {seq: Result}}`, not in
`state.requests`. A write may carry `acked` (copied by the gateway into `data.acked`): the lowest
sequence number the client still waits for. Answers below it are dropped and `low` rises to it
(never past the entry's own `seq`); an entry whose `seq < low` is refused `STALE_REQUEST`, not applied
and not stored. Every entry first forgets the sessions whose `last_ts` is more than 24 h of log time
before its `ts` (`SESSION_TTL_MS`). A resend arriving after its session was forgotten would be applied
again; clients give up after their deadline (15 s by default). Ids without `#` keep the plain table.
On the client side a write that may have reached a log without an answer ends with code `UNKNOWN`
(data has `req_id`, resend it with that id); `UNAVAILABLE` means no node took the request.

### 3.2 Bids
Error codes: `AUCTION_NOT_FOUND`, `AUCTION_CLOSED` (status not open, or `entry.ts >= deadline`),
`BID_TOO_LOW` (data has `price` = current price and `min_bid`), `NOT_HIGHER` (leader re-bids a max
not above their own), `SELLER_CANNOT_BID`, `INVALID` (missing/non-positive/non-integer fields).
Rejections return `ok=False`, no events, and do **not** change state (but are stored for idempotency).

Auction fields that matter: `price` (current visible price), `leader` (user or null), `max[user]`
(highest max or manual amount per user = their "standing" amount), `bids` (history of accepted bids),
`deadline`, `increment`, `start_price`.

Let `inc = increment`, `V` = the bid value (`amount` or `max`), `u` = bidder, `L` = current leader,
`M = max[L]`.

* **First bid** (no leader): requires `V >= start_price`. `leader = u`, `max[u] = V`.
  `price = V` for `BID`, `price = start_price` for `MAX_BID`.
* **Later bids by a user other than the leader**: requires `V >= price + inc`, else `BID_TOO_LOW`.
  * `V > M`: `u` becomes leader. `BID`: `price = V`. `MAX_BID`: `price = min(V, M + inc)`.
  * `V == M`: tie, the earlier bidder keeps the lead, `price = M`.
  * `V < M`: `L` stays leader, `price = min(M, V + inc)`.
  * In all cases `max[u] = max(max[u], V)`, and the bid is recorded in `bids`.
* **Bid by the current leader**: `MAX_BID`/`BID` with `V > M` raises `max[L] = V`, price unchanged;
  `V <= M` is `NOT_HIGHER`.
* Minimum acceptable next bid is `price + inc` (or `start_price` before the first bid).
* Result data: `{"auction_id","price","leader","leading": bool,"deadline","extended": bool}`.

**Anti-sniping (V07)**: after an accepted bid, if `entry.ts >= deadline - 60000` (and `< deadline`)
then `deadline = entry.ts + 60000`, `extended = True`, and an `EXTENDED` event is emitted. Unlimited
repeats. Uses only `entry.ts`.

### 3.3 Time and the deadline
A bid whose `entry.ts >= deadline` is rejected `AUCTION_CLOSED` even if CLOSE is not yet in the log.

### 3.3b NOOP: failover extension (D35, S22, V14)
`NOOP` is the first entry of every new leader. Applying it sets `deadline = ts + 60000` for every
`open` auction whose deadline is below that (including auctions already past their deadline that the
old leader never closed) and emits one `EXTENDED` event per auction with `reason: "failover"`; the
result data is `{"extended": [auction ids in creation order]}` (empty data when none). Nothing else
changes; `NOOP` stays exempt from idempotency.

### 3.4 CLOSE
`CLOSE` is valid only if status is open **and** `entry.ts >= deadline`; otherwise it is rejected with
code `TOO_EARLY` (an extension happened meanwhile) or `AUCTION_CLOSED` (already closed) and changes
nothing. On success: if there are no bids the auction becomes `unsold` (terminal). Otherwise it becomes
`closed` with `candidates` = bidders ordered by highest `max` descending, ties by earliest first bid,
`attempt = 0`; candidate 0 is the leader. Event `CLOSED`.

### 3.5 SETTLE (decisions D09, D15)
Valid only if status is `closed` and `data.attempt == auction.attempt` (stale attempts are rejected
`STALE_ATTEMPT`, changing nothing). `payment_id` must equal `"pay-<auction_id>-<attempt>"` and a
payment id is applied at most once (kept in `state.payments`); a repeated one returns the stored
result with `duplicate=True`. The payer is `candidates[attempt]`; the price is the auction's `price`
for attempt 0 and the candidate's own `max` (their highest standing amount, D09) for later attempts.
* balance >= price: `balance[payer] -= price`, `balance[seller] += price`, status `settled`,
  `outcome = {"winner","price","attempt"}`, event `SETTLED`.
* balance < price: `attempt += 1`. If candidates remain the status stays `closed` (result code
  `SETTLE_RETRY`, data has the next attempt; the leader appends the next SETTLE). Otherwise status
  `unsold`, `outcome = None`, event `UNSOLD`.
Money is conserved: SETTLE only moves credits between two accounts; only DEPOSIT creates credits.

### 3.6 Public auction view (`get_auction`)
`{"id","seller","item","start_price","increment","status","price","leader","deadline","bids":[{"index","user","kind","value","ts","price_after"}],"outcome"}` where `status` is one of `open`, `closed`, `settled`, `unsold`.

Proxy maximums are secret: in `bids[]` and in the `BID` event, `value` is `null` for `kind == "MAX_BID"`
(ISSUE-103). Manual `BID` amounts stay public.

### 3.7 Feed events (in `Result.events`, one dict each, always with `"index"` = entry index)
`AUCTION_CREATED`, `BID` (`auction_id,user,kind,value,price,leader`), `EXTENDED` (`auction_id,deadline`),
`CLOSED`, `SETTLED` (`winner,price`), `UNSOLD`, `DEPOSIT` (`user,balance`).

## 4. Raft core (`bidraft/raft/`)

Event-driven and clock-free: the caller passes `now_ms` into every call, so the same code runs on the
simulated network and on real TCP. No asyncio, sockets or files inside `node.py` (storage is injected).

```python
class Role(str, Enum): FOLLOWER; CANDIDATE; LEADER; LEARNER   # LEARNER = edge node, never votes

@dataclass
class RaftConfig:
    heartbeat_ms: int = 100
    election_timeout_min_ms: int = 500
    election_timeout_max_ms: int = 1000
    max_entries_per_append: int = 64

class Storage(Protocol):              # persistent state, survives a process crash
    def load(self) -> tuple[int, str | None, list[LogEntry]]: ...   # term, voted_for, log
    def save_meta(self, term: int, voted_for: str | None) -> None: ...   # durable before return
    def append(self, entries: list[LogEntry]) -> None: ...               # durable before return
    def truncate_from(self, index: int) -> None: ...                     # delete entries >= index

class RaftNode:
    def __init__(self, node_id, voters: list[str], storage: Storage,
                 send: Callable[[str, dict], None],      # send(dst_node_id, message_dict)
                 apply: Callable[[LogEntry], Any],       # called once per committed entry, in order
                 rng: random.Random, config: RaftConfig = RaftConfig(),
                 learner: bool = False, learners: Sequence[str] = ()): ...
    def start(self, now_ms: int) -> None            # load storage, become follower (or learner), re-apply nothing yet
    def tick(self, now_ms: int) -> None             # timers: election timeout, heartbeats, check-quorum
    def receive(self, src: str, msg: dict, now_ms: int) -> None
    def propose(self, type: str, data: dict, req_id: str, now_ms: int) -> int | None
        # leader only: appends an entry with ts = max(now_ms, last_log_ts), returns its index; None if not leader
    def propose_many(self, items: Sequence[tuple[str, dict, str]], now_ms: int) -> list[int] | None
        # group commit (D35, S24): several (type, data, req_id) entries, one storage append (one fsync),
        # one APPEND_ENTRIES round, the same ts for all; their indexes, or None if not leader
    def add_learner(self, node_id: str) -> None / remove_learner(self, node_id: str) -> None   # edge nodes (not logged)
    def propose_config(self, voters: Sequence[str], now_ms: int) -> tuple[str, int | None]
        # membership change (D35, S28): ("OK", index) or (code, None) with code NOT_LEADER,
        # TERM_NOT_READY (the NOOP of this term is not committed), CHANGE_IN_PROGRESS, INVALID
        # (not exactly one voter added or removed), CANNOT_REMOVE_LEADER. pushed_recently(now_ms):
        # a leader sent APPEND_ENTRIES within election_timeout_min_ms (a promoted edge stops pulling).
    # Edges pull (D35, S26, V15), with RaftConfig.push_to_learners=False (the node's setting; the core
    # default stays push): the leader sends no APPEND_ENTRIES to learners and lists only pushed-to peers
    # in status()["peers"]. Voter: committed_entries(from_index, max_n), term_at(i). Learner:
    # install_committed(entries, commit, term, leader, now_ms) stores entries that continue its log and
    # applies up to min(commit, last_index); drop_conflicting_last() removes its last entry after a
    # FETCH_CONFLICT (never a committed one).
    # read-only state: role, term, leader_id, commit_index, last_applied, last_index, last_term,
    # entry(i) -> LogEntry | None, entries_from(i, n), status() -> dict (role, term, leader, commit, applied,
    # last_index, per-peer match_index and last_heard_ms), stats: dict[str,int]
    def add_listener(self, fn: Callable[[LogEntry, Any], None]) -> None   # after each apply: (entry, result)
    on_role_change: Callable[[Role, int], None] | None   # (new_role, term)
```
Rules (Raft paper section references in code comments): persist term/vote/log **before** replying or
sending; one vote per term, only for an up-to-date candidate (5.4.1); a new leader appends a `NOOP`
and only counts replicas for entries of its own term when advancing commit (5.4.2); log
truncation only on real conflicts; `ts` never decreases along the log (D25: `ts = max(now_ms, last ts)`).
On restart a node replays its whole log through `apply` as commit advances (no snapshots).
**Check-quorum (D16)**: a leader steps down if it has not heard from a majority of voters (itself
included) within `election_timeout_max_ms`. **Pre-vote (D26)**: before a real election a node asks
for pre-votes (`REQUEST_VOTE` with `"prevote": true`, term = term+1, no state change on either side)
and only increments its term if a majority would grant; this stops a partitioned or restarted
node from forcing the stable leader to step down. Learners receive `APPEND_ENTRIES` (or pull) and
reply; they never campaign. **Membership (D35, S28, V16; thesis 4.1)**: the voter set is the newest
`CONFIG` entry in the log, committed or not (else the start-up set), and falls back when that entry
is truncated; it is recomputed at start. Quorums, commit and check-quorum use it at once. A node
outside it is a learner; one that leaves is kept as a learner by everyone, and the leader sends it
entries until its removal commits even when learners pull. Learners answer vote requests (only a
candidate that counts them as voters asks), so a just-added voter that has not stored its `CONFIG`
yet can help elect a leader. The leader accepts a change only when the entry at its commit index is
from its own term (its start-of-term NOOP is committed), which closes the published counterexample
to single-server changes (Ongaro, raft-dev, 2015).
**Clock bound (D35, S21)**: `REQUEST_VOTE` (pre-vote and real) carries the candidate's `clock_ms`;
a voter refuses when `clock_ms - its now > max_clock_skew_ms` (default 1000, 0 = off): only a
candidate that is ahead, because a delayed message makes a clock look behind (ISSUE-435, D37). Every
`APPEND_REPLY` carries the follower's `clock_ms`; the leader estimates the offset as
`clock_ms - (echo_ms + now) / 2` (Cristian, error at most half the round trip) and, in check-quorum,
counts only voters with `|offset| - rtt/2 <= bound`, so a leader whose clock runs away from the
majority in either direction steps down within about one timeout; a fast node cannot be elected
again, a slow one can win a vote but not keep leading. Raft's log rules are unchanged. Messages without `clock_ms` are not
checked. Liveness needs a majority of voters whose clocks agree within the bound.

Wire messages (all carry `type, from, req_id`; names from plan Section 7):
```
REQUEST_VOTE   {"term","candidate_id","last_log_index","last_log_term","prevote"}
VOTE           {"term","granted","prevote"}
APPEND_ENTRIES {"term","leader_id","prev_log_index","prev_log_term","entries":[LogEntry dicts],"leader_commit","sent_ms"}
APPEND_REPLY   {"term","success","match_index","conflict_index","load","echo_ms"}   # load is supplied by a callable set on the node, default 0
```

### 4.1 Simulation (`bidraft/simulation/`)
A deterministic in-process cluster for tests: `SimCluster(n, seed, ...)` with virtual time, per-link
latency, probabilistic drop, partitions, crash/restart of nodes (storage survives, memory does not),
and invariant checkers (one leader per term, log matching, committed entries never lost or changed,
state machines agree). Also used later to test gateway/feed/checker logic without sockets.

## 5. Transport and fault layer (`bidraft/transport/`, `bidraft/faults/`)

```python
class MessageServer:      # asyncio; one JSON object per line
    def __init__(self, host: str, port: int, handler: Callable[[dict, Reply], Awaitable[None] | None]): ...
    async def start(self) / stop(self); bound_port -> int
class Reply:  async def __call__(self, msg: dict) -> None    # sends msg back on the same connection with reply_to set

class PeerClient:         # persistent connection per destination, auto-reconnect with backoff
    def __init__(self, resolve: Callable[[str], tuple[str, int] | None], self_id: str, faults: FaultLayer | None): ...
    def send(self, dst: str, msg: dict) -> None                        # fire and forget, bounded queue, never blocks
    async def request(self, dst: str, msg: dict, timeout_s: float) -> dict   # waits for reply_to == msg["req_id"]
    async def close(self) -> None
```
`resolve(node_id)` maps a node id to `(host, port)` (static config or name-server lookup).

**Message authentication (D35, S27).** `MessageServer(..., auth=Authenticator | None)` and
`PeerClient(..., auth=...)` take an optional `bidraft.transport.auth.Authenticator` (cluster key
from `Authenticator.from_file(path)`; `None` = no checks, the default). With a key, a client signs
every message it sends (`auth = {"ts", "mac"}`) and drops received messages without a valid MAC;
a server refuses a message of a type in `auth.AUTH_TYPES` without a valid MAC before the fault
layer and the handler (Raft types: no answer; others: RESULT `UNAUTHENTICATED`) and signs every
reply. Node config `cluster_key_file`, `NameServer`/`NameClient(auth=)`,
`LauncherServer(auth=)`, `ctl.call(auth=)`, `python -m bidraft.naming|launcher|launcher.ctl
--key-file`, and cluster.json `key_file` (read by `Cluster.authenticator()`, used by
`UserClient`, the dashboard, the demo and the load generator) wire it through. `LOG_TAIL` replies
carry `redacted`; the maximum of a MAX_BID is `"hidden"` unless the request has
`show_secrets: true` and, on a node with a key, a valid MAC.

```python
class FaultLayer:
    def on_send(self, dst: str, msg: dict) -> float | None   # None = drop, else delay in seconds (0.0 = now)
    def on_recv(self, src: str, msg: dict) -> bool           # False = drop
    def handle(self, msg: dict) -> dict                      # FAULT message -> reply dict
```
`FAULT` messages: `{"type":"FAULT","action":"drop_to"|"drop_from"|"delay_to"|"partition"|"heal"|"status", "target"|"targets":[...], "ms":int, "jitter_ms":int}`.
`partition` with `targets` drops traffic both to and from those nodes on this node. Rules are stored in
memory only (a restarted node is healed). Every injected fault, and every dropped/delayed message
class counter, is logged. `STATUS`-type introspection: `layer.describe() -> dict`.

## 6. Observability (`bidraft/obs/`, `bidraft/metrics/`)
* `NodeLog(path, node_id, context=callable returning {"term","role"})`: `log(event, **fields)` appends
  one JSON line with `ts` (ms), `node`, `term`, `role`, `event` and the extra fields (`index` when
  relevant). Line-buffered, flushes per line. `read_events(path)` yields dicts.
* `metrics`: `LatencyRecorder` (p50/p95/max over a sliding window), `RateCounter` (events/s), `Stopwatch`
  for failover time. Pure, no I/O.

## 7. Ownership of directories while building
Each component writes only to its own folder and `tests/<kind>/<component>/`; shared files
(`pyproject.toml`, `docs/*`, `Makefile`, CI) are changed by the lead only.

## 8. Node process, gateway, feed (integration layer, written by the lead)

`python -m bidraft.node --config <file>`; `bidraft/node/` wires transport, Raft, state machine, gateway, feed, faults,
metrics, observability and the name-server client. Config (JSON): `id`, `role` (`voter` or `edge`), `host` (advertised),
`port`, `data_dir`, `name_server` (`{"host","port"}` or null), `peers` (static `{"id": {"host","port"}}` fallback),
`expected_voters` (default 3), `increment` (default 1), `raft` (tunables: heartbeat_ms, election_timeout_min_ms,
election_timeout_max_ms), `tick_ms` (default 10).

**Start-up (plan Section 4).** Register with the name server and wait until `expected_voters` voters are listed (or use
`peers`); start Raft with that voter list (an edge node starts as a learner and registers as `edge`); re-register via
`NameClient.keep_alive`. If the name server is unreachable *after* start-up the node keeps running.
Both registration paths (start-up and the re-register in `keep_alive`) send the node's `zone`, and every
heartbeat carries its `load` (D35, S25). The name server turns them into SRV `priority` (0 = the zone a
`LOOKUP` names, else 1) and `weight` (`naming.registry.weight_for`); clients order nodes with
`bidraft.cli.srv.srv_order` (RFC 2782).

**Gateway.** `CREATE_AUCTION`, `DEPOSIT`, `PLACE_BID` are write requests.
- Non-leader voter: `NOT_LEADER` with `leader` = `{id,host,port}` from the voter list (or null).
- Edge node: forwards to the known leader over `PeerClient.request` and relays the `RESULT`/`NOT_LEADER`.
- Leader: if `state.requests` already holds the `req_id`, answer with the stored result (no new entry); else
  `propose(entry_type, data, req_id)` and answer with `RESULT {ok, code, data, index}` when that index is applied;
  if leadership is lost first, answer `NOT_LEADER`; after 5 s without commit answer `RESULT {ok:false, code:"TIMEOUT"}`
  (the client resends the same `req_id`, which is safe). A leader that has not yet committed an entry of its own term
  answers `NOT_READY`-flavoured `NOT_LEADER` so clients retry.
- Early reject (D35, S24): before proposing (leader) or forwarding (edge), `state.early_reject(type, msg)`
  refuses a `PLACE_BID` that applying would certainly refuse, judged on the node's applied state, which
  may lag but only in the bidder's favour: `AUCTION_CLOSED` (a closed auction never reopens),
  `SELLER_CANNOT_BID`, or `BID_TOO_LOW` for a non-leader below `price + increment` (`start_price` before
  the first bid; an open auction's price never falls). Same codes and checking order as `apply`; the
  `RESULT` has no `index` and nothing is stored, so a resend is judged again. Malformed bids, the
  current leader's bids and unknown auctions still go through the log.
- Group commit (D35, S24): the leader queues the writes that arrive in one event-loop turn and proposes
  them with one `propose_many`; a second copy of a queued `req_id` shares the first one's entry.
- Entry mapping: `CREATE_AUCTION` -> entry `CREATE_AUCTION` (adds the node's default `increment` when absent);
  `DEPOSIT` -> `DEPOSIT`; `PLACE_BID` with `amount` -> `BID`, with `max` -> `MAX_BID`.

**Leader duties** (every ~50 ms, only while leader and the term's first entry is committed): for each
`state.auctions_due(now)` propose `CLOSE` with `req_id = "close:<aid>"`; for each `state.pending_settlements()` propose
`SETTLE` with `req_id = "settle:<aid>:<attempt>"` and `payment_id = "pay-<aid>-<attempt>"`. Pending proposals are
remembered so the same CLOSE/SETTLE is not appended every tick; the state machine deduplicates anyway.

**Reads and feed.** `QUERY` (`what` = `auctions` | `auction` | `balance`) and `STATUS`, `LOG_TAIL`, `METRICS` are answered
by any node from its own applied state. `SUBSCRIBE {auction_id | "*", since}` keeps the connection open: the node first
replays buffered events with `index > since`, then sends every new committed event as `EVENT {index, seq, event}`: `index` is the log index (the same on every node) and
`seq` numbers the events one entry yields (0, 1, ...), so watchers order and de-duplicate by `(index, seq)`. Events come only from applied entries (committed).
**Fresh reads (D35, S23).** `QUERY` with `fresh: true` is linearizable (Raft thesis 6.4, ReadIndex):
the leader notes its commit index, sends one heartbeat round (`RaftNode.heartbeat_now`, which returns
the round's id: the sequence number of its first message, larger than any earlier one, ISSUE-428) and
waits until a majority answered a message of that round or a later one (`leadership_confirmed`); a follower or edge
asks the leader with `READ_INDEX` (answer `RESULT` with `data.read_index`). The node then waits until
it has applied that index (at most `commit_timeout_s`) and answers from its own state with
`read_index` and `fresh: true`; otherwise `UNAVAILABLE`. A leader that is not ready, or cannot reach a
majority, never answers a fresh read. Default reads stay fast and may be stale.

**Edges pull (D35, S26, V15).** An edge long-polls `FETCH {prev_index, prev_term, max, wait_ms, load}` at a voter (its
own zone first, else spread by its id; a source that fails or has nothing new three times in a row is replaced). The
voter waits up to `wait_ms` (at most 2 s) for a commit after `prev_index`, then answers `RESULT` with `entries`
(committed only), `commit`, `term`, `leader`; if it holds `prev_index` committed with another term it answers
`FETCH_CONFLICT` and the edge drops its last entry and asks again. Edges still forward writes and `READ_INDEX` to the
leader named in the replies. For the autoscaler the leader takes an edge's load from the `FETCH` it served itself
(10 s), else from the name-server record (`load`, S25); an edge whose load nobody knows counts as busy, never idle.

**Membership (D35, S28, V16).** `ADD_VOTER {node_id}` and `REMOVE_VOTER {node_id}` go to the leader (others answer
`NOT_LEADER` with `leader`; `UserClient.membership` and the CLI `add-voter`/`remove-voter` follow it). They are
operator messages: signed on a keyed cluster (`AUTH_TYPES`). ADD_VOTER needs a known, running node whose commit index
(asked with STATUS) is within `CATCH_UP_SLACK` = 50 of the leader's, else `UNKNOWN_NODE` / `NOT_CAUGHT_UP`;
`ALREADY_VOTER` and `NOT_A_VOTER` guard the obvious mistakes; the Raft codes come from `propose_config`. The reply
waits until the `CONFIG` entry is committed (`OK {index, voters}`, or `TIMEOUT` after `commit_timeout_s`). Every node
runs the fetch loop, which idles while the node is a voter or a leader has pushed to it recently, so a removed voter
keeps up by pulling and a promoted edge stops pulling. A node whose membership changes registers again with the name
server under its new role (`voter`/`edge`); STATUS `node_role` follows it. At start a node reads the newest `CONFIG`
in its own log first: if there is one it registers with the role it gives, starts Raft from the saved start-up set
(else the logged set) without waiting for `expected_voters` voter records, and does not rewrite `bootstrap.json`.
The autoscaler manages only `eN` learners and never reuses the id of a promoted edge. Replacing a dead voter: remove
it first, then add an edge (never a window with four voters and one of them down).

**STATUS reply** (`RESULT.data`): `{node_id, role, term, leader, commit, applied, last_index, load, ready, voters,
learners, peers: {id: {match, last_heard_ms}}, uptime_s, name_server: "ok"|"down"|"none", faults: <describe()>,
zone, fetch_source, now_ms}` (`peers` lists only nodes the leader replicates to; `fetch_source` = the voter an edge
fetches from; `now_ms` = the node's clock, for Cristian offsets in the S29 experiments).
`ready` = registered (if a name server is used) and caught up with the leader's commit index. **METRICS**:
`{bid_latency_ms: {p50, p95, max, count}, commits_per_s, failover_ms, bids_total}`. **LOG_TAIL**: `{entries: [...]}`.
**Local files** under `data_dir`: `meta.json`, `log.jsonl` (Raft storage), `events.jsonl` (structured log with `commit`
events for the checker). Clients that confirm a bid to a user append `{req_id,index}` to `confirmed.jsonl`.