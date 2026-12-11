# bidraft/node

The node process (voter or edge): the integration layer that wires every other package together.
Spec: `docs/CONTRACTS.md` section 8.

| File | Content |
|---|---|
| `config.py` | `NodeConfig`: id, role, host/port, `data_dir`, `name_server` or static `peers`, `expected_voters`, Raft timers, `zone` (failure-domain label sent to the name server, D35), `cluster_key_file` (path of the HMAC key; empty = no message authentication, D35/S27). Unknown keys are an error |
| `node.py` | `Node`: owns the clock and event loop; bootstrap (name server or static peers), Raft tick loop, request handlers (QUERY, fresh QUERY and READ_INDEX via ReadIndex (D35), FETCH for edges that pull (D35/S26: long poll, committed entries only, `FETCH_CONFLICT`); on an edge the fetch loop (same-zone voter first, switches on failure); SUBSCRIBE, STATUS, ADD_VOTER/REMOVE_VOTER (leader only: catch-up check by STATUS, one `CONFIG` entry, answer after its commit, D35/S28), LOG_TAIL (maxima `"hidden"` unless a signed request asks with `show_secrets`, D35/S27), METRICS), metrics, name-server refresh (and `learn_lookup`: edge nodes that left the name server stop being learners, ISSUE-414). A voter set that worked is saved as `bootstrap.json` in the data directory and used if the name server is down at start, but only if its size equals `expected_voters` (ISSUE-401, ISSUE-412). A node whose log holds a `CONFIG` entry registers with the role that entry gives it and starts from the saved set without waiting for the name server's voter count (S28) |
| `gateway.py` | `Gateway`: write path. `NOT_LEADER` from followers, forwarding on edge nodes, idempotent replay, early reject of hopeless bids (D35), group commit of the writes of one event-loop turn (`propose_many`, D35), wait for commit, `TIMEOUT` after 5 s |
| `duties.py` | `LeaderDuties`: the leader proposes `CLOSE` at the deadline and `SETTLE` after it, with deterministic ids |
| `autoscaler.py` | `Autoscaler`: pure policy (sustained high load starts an edge node, sustained quiet stops the newest), `AutoscaleConfig` |
| `feed.py` | `Feed`: buffers committed events, replays from `since`, one bounded queue per watcher |
| `__main__.py` | `python -m bidraft.node --config node.json` |

```
python -m bidraft.node --config node.json
```
```json
{"id": "n1", "role": "voter", "host": "128.214.11.91", "port": 47001, "data_dir": "data/n1",
 "name_server": {"host": "128.214.11.91", "port": 47002}, "expected_voters": 3}
```
Files written under `data_dir`: `meta.json` and `log.jsonl` (Raft storage), `events.jsonl` (structured
log; its `commit` lines are what the checker reads).

Edge nodes: `"role": "edge"`; they replicate as learners, forward writes to the leader and serve reads and the
feed. With `"autoscale": {"enabled": true, "high": 50, "low": 5, "sustain_s": 20, "launchers": [{"host", "port"}],
"edge_port_base": 47010}` the leader starts `eN` (port base+N) through a launcher when its busiest voter stays at
or above `high` for `sustain_s`, and stops the newest edge when all edges stay at or below `low`. The launcher's
`edge_argv` starts edges from a template config with `--id {node_id} --port {port} --data-dir ...` overrides.

Rules worth knowing:
* Raft messages are handled synchronously and in arrival order; client requests run as tasks.
* A leader serves writes only after it has committed an entry of its own term (`Gateway.ready`).
* A leader that is not ready, or an election in progress, answers `NOT_LEADER` with `leader: null`.
* Log timestamps are leader wall-clock milliseconds; the state machine never reads a clock.
* A node never exits when the name server dies after start-up.

Tests: `tests/unit/node` (config, feed, duties) and `tests/scenarios/node` (a real localhost cluster:
full auction, failover, restart, isolated leader, edge forwarding, watchers; the checker runs after).
