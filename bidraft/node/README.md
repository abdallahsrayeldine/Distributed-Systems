# bidraft/node

The node process (voter or edge): the integration layer that wires every other package together.
Spec: `docs/CONTRACTS.md` section 8.

| File | Content |
|---|---|
| `config.py` | `NodeConfig`: id, role, host/port, `data_dir`, `name_server` or static `peers`, `expected_voters`, Raft timers. Unknown keys are an error |
| `node.py` | `Node`: owns the clock and event loop; bootstrap (name server or static peers), Raft tick loop, request handlers (QUERY, SUBSCRIBE, STATUS, LOG_TAIL, METRICS), metrics, name-server refresh |
| `gateway.py` | `Gateway`: write path. `NOT_LEADER` from followers, forwarding on edge nodes, idempotent replay, propose and wait for commit, `TIMEOUT` after 5 s |
| `duties.py` | `LeaderDuties`: the leader proposes `CLOSE` at the deadline and `SETTLE` after it, with deterministic ids |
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

Rules worth knowing:
* Raft messages are handled synchronously and in arrival order; client requests run as tasks.
* A leader serves writes only after it has committed an entry of its own term (`Gateway.ready`).
* A leader that is not ready, or an election in progress, answers `NOT_LEADER` with `leader: null`.
* Log timestamps are leader wall-clock milliseconds; the state machine never reads a clock.
* A node never exits when the name server dies after start-up.

Tests: `tests/unit/node` (config, feed, duties) and `tests/scenarios/node` (a real localhost cluster:
full auction, failover, restart, isolated leader, edge forwarding, watchers; the checker runs after).
