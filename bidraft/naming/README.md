# bidraft/naming

The name server of plan Section 4 (decision D07: a JSON `LOOKUP` returning **SRV-style** records,
not the DNS wire protocol). One fixed process on a high port; it stores addresses only and
**never says who the leader is** (Raft elects; followers answer `NOT_LEADER`).

| File | Content |
|---|---|
| `registry.py` | `Registry`: pure logic, injected time. Records have `node_id, role (voter/edge), host, port, priority, weight, ttl_s (<= 60), zone`. A node that misses 3 heartbeats is removed. Local load balancing (D35): `priority` is 0 for nodes in the zone a `LOOKUP` names (all 0 without one), 1 otherwise; `weight` = round(100 * 10 / (10 + load)), at least 1, from the load in the last heartbeat. Bad `zone` or `load` values are `INVALID` |
| `server.py` | `NameServer`: wraps the registry in `transport.MessageServer`, expires silent nodes in the background |
| `client.py` | `NameClient`: `register` (with `zone`), `heartbeat` (with `load`), `lookup` (with the caller's `zone`), `wait_for_voters(n)` (bootstrap like Consul's `bootstrap_expect`), `keep_alive` (re-registers with the same zone) |
| `__main__.py` | `python -m bidraft.naming --port 47002 --heartbeat-interval 5` |

## Messages
In: `REGISTER`, `HEARTBEAT`, `LOOKUP` (see `docs/PROTOCOL.md`). Out: `RESULT` with `ok`, `code`
(`OK`, `UNKNOWN_NODE` when a heartbeat arrives for an expired node, `INVALID`) and `data`
(`record` or `records`).

## Authentication (D35, S27)
`python -m bidraft.naming --key-file conf/cluster.key` (or `NameServer(auth=)`): REGISTER and
HEARTBEAT must be signed with the cluster key, so a stranger cannot register a fake node; LOOKUP
stays open, because users look nodes up without a key. Nodes pass their key to `NameClient(auth=)`.

## Failure behaviour
If the name server dies, running nodes keep working (Raft peers are already known); only new
nodes and users wait. `NameClient.keep_alive` swallows errors and re-registers when the name
server comes back and has forgotten the node.

## Test
`pytest tests/unit/naming`
