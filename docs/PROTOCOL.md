# Wire protocol

*Generated from `bidraft/messages.py` by `tools/gen_protocol.py`. Do not edit by hand.*

All messages are JSON, one object per line over TCP. Every message carries `type`, `from`
(sender id) and `req_id`; a reply also carries `reply_to` (the request's `req_id`). Raft messages
carry `term`. Times are integer milliseconds. The set follows plan Section 7; types marked with a
deviation id (see `DEVIATIONS.md`) are additions. The Bully messages (ELECTION, ANSWER,
COORDINATOR) are removed: Raft is the only election.

Replies to requests use `RESULT` (or `NOT_LEADER`); streaming updates use `EVENT`.

## Raft (between voters, and from the leader to edge nodes)

### REQUEST_VOTE
Ask for a vote (or a pre-vote, D26). `clock_ms` is the candidate's clock: a voter refuses a candidate more than `max_clock_skew_ms` away from its own clock (D35). From **candidate** to **voter**.
Required fields: `term`, `candidate_id`, `last_log_index`, `last_log_term`, `prevote`.

```json
{
  "type": "REQUEST_VOTE",
  "from": "n2",
  "req_id": "n2-31",
  "term": 3,
  "candidate_id": "n2",
  "last_log_index": 7,
  "last_log_term": 2,
  "prevote": false,
  "clock_ms": 1764684000090
}
```

### VOTE
Answer to REQUEST_VOTE. From **voter** to **candidate**.
Required fields: `term`, `granted`, `prevote`.

```json
{
  "type": "VOTE",
  "from": "n1",
  "req_id": "n1-9",
  "reply_to": "n2-31",
  "term": 3,
  "granted": true,
  "prevote": false
}
```

### APPEND_ENTRIES
Replicate entries; empty `entries` is the heartbeat. From **leader** to **voter or edge node**.
Required fields: `term`, `leader_id`, `prev_log_index`, `prev_log_term`, `entries`, `leader_commit`, `sent_ms`.

```json
{
  "type": "APPEND_ENTRIES",
  "from": "n1",
  "req_id": "n1-40",
  "term": 3,
  "leader_id": "n1",
  "prev_log_index": 6,
  "prev_log_term": 2,
  "entries": [
    {
      "index": 7,
      "term": 2,
      "type": "BID",
      "ts": 1764684000000,
      "req_id": "alice-12",
      "data": {
        "auction_id": "a1",
        "user": "alice",
        "amount": 15
      }
    }
  ],
  "leader_commit": 6,
  "sent_ms": 1764684000100
}
```

### APPEND_REPLY
Answer to APPEND_ENTRIES; carries the node's load for the autoscaler and its clock (`clock_ms`), from which the leader estimates the clock offset (D35). From **voter or edge node** to **leader**.
Required fields: `term`, `success`, `match_index`, `conflict_index`, `load`, `echo_ms`.

```json
{
  "type": "APPEND_REPLY",
  "from": "n2",
  "req_id": "n2-33",
  "reply_to": "n1-40",
  "term": 3,
  "success": true,
  "match_index": 7,
  "conflict_index": 0,
  "load": 12,
  "echo_ms": 1764684000100,
  "clock_ms": 1764684000104
}
```

## Name server (plan Section 4)

### REGISTER
Register a node (SRV-style record) with the name server; optional `zone` is the node's failure domain (D35). From **node** to **name server**.
Required fields: `node_id`, `role`, `host`, `port`.

```json
{
  "type": "REGISTER",
  "from": "n1",
  "req_id": "n1-1",
  "node_id": "n1",
  "role": "voter",
  "host": "128.214.11.91",
  "port": 47001,
  "ttl_s": 30,
  "zone": "svm-11"
}
```

### HEARTBEAT
Keep the record alive; three missed heartbeats remove it. Optional `load` (watchers plus writes in flight) lowers the node's SRV weight (D35). From **node** to **name server**.
Required fields: `node_id`.

```json
{
  "type": "HEARTBEAT",
  "from": "n1",
  "req_id": "n1-2",
  "node_id": "n1",
  "load": 12
}
```

### LOOKUP
Look up addresses (SRV-style query); the reply lists records with priority, weight, port, ttl and zone. With the caller's `zone`, nodes there get priority 0 and the others 1 (D35). From **node or user** to **name server**.

```json
{
  "type": "LOOKUP",
  "from": "alice",
  "req_id": "alice-1",
  "role": "voter",
  "zone": "svm-11-2"
}
```

## Users and gateways

### CREATE_AUCTION
Create an auction (appended to the log by the leader). From **user** to **gateway or edge node**.
Required fields: `seller`, `item`, `start_price`, `duration_ms`.

```json
{
  "type": "CREATE_AUCTION",
  "from": "seller1",
  "req_id": "seller1-1",
  "seller": "seller1",
  "item": "old lamp",
  "start_price": 10,
  "duration_ms": 120000,
  "increment": 1
}
```

### DEPOSIT
Add credits to a balance. Like every write it may carry `acked` (client sessions, D35). From **user** to **gateway or edge node**.
Required fields: `user`, `amount`.

```json
{
  "type": "DEPOSIT",
  "from": "alice",
  "req_id": "alice.9f2c6a1be0d47e35#2",
  "user": "alice",
  "amount": 100,
  "acked": 2
}
```

### PLACE_BID
Bid a fixed `amount` or give a `max` for automatic bidding (exactly one of the two). A write's `req_id` is `<client>#<seq>` and its optional `acked` is the lowest sequence number the client still waits for (D35). From **user** to **gateway or edge node**.
Required fields: `auction_id`, `user`.

```json
{
  "type": "PLACE_BID",
  "from": "alice",
  "req_id": "alice.9f2c6a1be0d47e35#3",
  "auction_id": "a1",
  "user": "alice",
  "max": 40,
  "acked": 3
}
```

### RESULT
Generic answer: `ok`, `code` (OK or an error code), `data` and, for log entries, the `index`. From **any node** to **requester**.
Required fields: `ok`, `code`, `data`.

```json
{
  "type": "RESULT",
  "from": "n1",
  "req_id": "n1-50",
  "reply_to": "alice.9f2c6a1be0d47e35#3",
  "ok": true,
  "code": "OK",
  "index": 8,
  "data": {
    "auction_id": "a1",
    "price": 16,
    "leader": "alice",
    "leading": true,
    "deadline": 1764684120000,
    "extended": false
  }
}
```

### NOT_LEADER
A write reached a node that is not the leader; `leader` says where to go (or null). From **follower or edge node** to **requester**.
Required fields: `leader`.

```json
{
  "type": "NOT_LEADER",
  "from": "n2",
  "req_id": "n2-60",
  "reply_to": "alice.9f2c6a1be0d47e35#3",
  "leader": {
    "id": "n1",
    "host": "128.214.11.91",
    "port": 47001
  }
}
```

### QUERY (added: V11)
Read committed state from the node's local copy: `what` is auctions, auction or balance. Default: fast, from what the node has applied (`applied` says how far). With `fresh: true` the node first gets a read index confirmed by the leader and waits until it has applied that far (ReadIndex, D35). From **user or dashboard** to **any node**.
Required fields: `what`.

```json
{
  "type": "QUERY",
  "from": "alice",
  "req_id": "alice-4",
  "what": "auction",
  "auction_id": "a1",
  "fresh": true
}
```

### READ_INDEX (added: D35)
Ask the leader for a read index: it notes its commit index, confirms with one heartbeat round that it is still the leader, and answers `RESULT` with `data.read_index` (D35). From **follower or edge node** to **leader**.

```json
{
  "type": "READ_INDEX",
  "from": "n2",
  "req_id": "n2-ri-1"
}
```

### FETCH (added: D35)
Edges pull (D35): ask a voter for committed entries after `prev_index`; the voter holds the request up to `wait_ms` when there is nothing new and answers `RESULT` with `data.entries`, `commit`, `term` and `leader`, or `FETCH_CONFLICT` when it holds `prev_index` committed with another term than `prev_term`. `load` is the edge's load (autoscaler). From **edge node** to **any voter**.
Required fields: `prev_index`, `prev_term`.

```json
{
  "type": "FETCH",
  "from": "e1",
  "req_id": "e1-f-7",
  "prev_index": 41,
  "prev_term": 3,
  "max": 64,
  "wait_ms": 500,
  "load": 12
}
```

### SUBSCRIBE
Watch one auction (or `*` for all). `since` replays committed events after that log index. From **watcher** to **any node**.
Required fields: `auction_id`.

```json
{
  "type": "SUBSCRIBE",
  "from": "watcher1",
  "req_id": "watcher1-1",
  "auction_id": "a1",
  "since": 0
}
```

### EVENT
A committed change. `index` is the log index and `seq` numbers the events one entry produces, so watchers order and de-duplicate by (index, seq). From **any node** to **watcher**.
Required fields: `index`, `seq`, `event`.

```json
{
  "type": "EVENT",
  "from": "n3",
  "req_id": "n3-70",
  "index": 8,
  "seq": 0,
  "event": {
    "type": "BID",
    "index": 8,
    "ts": 1764684000000,
    "auction_id": "a1",
    "user": "alice",
    "kind": "max",
    "value": 40,
    "price": 16,
    "leader": "alice"
  }
}
```

## Operations, testing and the dashboard

### START_EDGE
Autoscaler asks a launcher to start an edge node. From **leader** to **launcher**.
Required fields: `node_id`, `port`.

```json
{
  "type": "START_EDGE",
  "from": "n1",
  "req_id": "n1-80",
  "node_id": "e1",
  "port": 47011
}
```

### STOP_EDGE
Autoscaler asks a launcher to stop an edge node. From **leader** to **launcher**.
Required fields: `node_id`.

```json
{
  "type": "STOP_EDGE",
  "from": "n1",
  "req_id": "n1-81",
  "node_id": "e1"
}
```

### STATUS
Role, term, leader, commit/applied index, load, readiness, per-peer replication state. From **anyone** to **any node**.

```json
{
  "type": "STATUS",
  "from": "dashboard",
  "req_id": "dash-1"
}
```

### FAULT
Inject a fault (drop or delay messages, partition, heal). Testing only. From **test script or dashboard** to **any node**.
Required fields: `action`.

```json
{
  "type": "FAULT",
  "from": "dashboard",
  "req_id": "dash-2",
  "action": "partition",
  "targets": [
    "n1"
  ]
}
```

### ADD_VOTER (added: D35)
Make a running learner (an edge that has caught up) a voter: one CONFIG entry, one change at a time, only after the NOOP of the leader's term is committed. The answer waits for the commit. Signed with the cluster key on a keyed cluster. From **operator (CLI)** to **leader**.
Required fields: `node_id`.

```json
{
  "type": "ADD_VOTER",
  "from": "ops",
  "req_id": "ops-m1",
  "node_id": "e1"
}
```

### REMOVE_VOTER (added: D35)
Make a voter a learner (it keeps running and pulling); never the leader itself. Same rules as ADD_VOTER. From **operator (CLI)** to **leader**.
Required fields: `node_id`.

```json
{
  "type": "REMOVE_VOTER",
  "from": "ops",
  "req_id": "ops-m2",
  "node_id": "n3"
}
```

### LOG_TAIL (added: V08)
The last `n` committed log entries. The maximum of a MAX_BID shows as "hidden" unless `show_secrets` is true (and, on a cluster with a key, the request is signed; D35). The reply says `redacted`. From **dashboard** to **any node**.

```json
{
  "type": "LOG_TAIL",
  "from": "dashboard",
  "req_id": "dash-3",
  "n": 20
}
```

### METRICS (added: V08)
Latency p50/p95, committed bids per second, last failover time. From **dashboard** to **any node**.

```json
{
  "type": "METRICS",
  "from": "dashboard",
  "req_id": "dash-4"
}
```

## Per-machine launcher (decision D06, deviation V04)

### SPAWN (added: V04)
Start a node process. From **dashboard or leader** to **launcher**.
Required fields: `node_id`.

```json
{
  "type": "SPAWN",
  "from": "dashboard",
  "req_id": "dash-5",
  "node_id": "n1"
}
```

### KILL (added: V04)
Kill a node process (found by pidfile, never by name; ISSUE-006). With `hard` true it is killed at once (SIGKILL, like a crash); otherwise it gets SIGTERM and a short grace. From **dashboard** to **launcher**.
Required fields: `node_id`.

```json
{
  "type": "KILL",
  "from": "dashboard",
  "req_id": "dash-6",
  "node_id": "n1",
  "hard": true
}
```

### RESTART (added: V04)
Kill and start a node process again. From **dashboard** to **launcher**.
Required fields: `node_id`.

```json
{
  "type": "RESTART",
  "from": "dashboard",
  "req_id": "dash-7",
  "node_id": "n1"
}
```

### LIST (added: V04)
List the node processes this launcher manages. From **dashboard** to **launcher**.

```json
{
  "type": "LIST",
  "from": "dashboard",
  "req_id": "dash-8"
}
```
