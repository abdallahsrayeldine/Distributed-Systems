# bidraft/simulation

Deterministic in-process Raft cluster for tests (plan Section 5.1 and 7; contract
`docs/CONTRACTS.md` section 4.1). Also meant for testing gateway, feed and checker logic later
without sockets.

## Files

| File | Role |
|---|---|
| `cluster.py` | `SimCluster`: virtual time, seeded randomness, per-link latency, drop and duplicate probability, partitions, `isolate`/`heal`, one-way blocking, per-node clock offsets, `crash`/`restart`, runtime learners |
| `invariants.py` | `InvariantChecker`: safety checks run continuously, raising `InvariantViolation` with seed and time |
| `kv.py` | `KVState`: trivial replicated state machine (`SET`, `INCR`, `NOOP`) with a digest |

## Using it

```python
c = SimCluster(5, seed=7, drop=0.05, learners=1)
leader = c.wait_for_leader()
c.propose_via_leader("SET", {"key": "x", "value": 1})
c.isolate(leader)              # or c.partition(["n1", "n2"], ["n3", "n4", "n5"])
c.run_for(3000)                # virtual ms
c.crash("n2"); c.restart("n2") # storage survives, memory is lost, log is replayed
c.heal(); c.wait_converged()
```

Other helpers: `run_until(pred, max_ms)`, `leaders()`, `leader()`, `node(id)`, `state(id)`,
`committed_index()`, `message_filter` (drop or rewrite a message to build adversarial schedules
such as Raft Figure 8) and `on_send` (observe traffic). Every message is JSON-round-tripped like on
a wire, so nodes cannot share mutable state. A failing run replays exactly from its seed.

## Invariants checked

One leader per term, leader completeness, log matching, committed entries never lost or changed
(also not by truncation), commit index monotone, applied in order and exactly once, same index
applied as the same entry everywhere, replayed state equals live state, and persist-before-send
(memory term, vote and log length never ahead of storage).

## Messages

It carries the four Raft messages of `bidraft/raft/` between simulated nodes and defines no
messages of its own.

## Test

```
.venv/Scripts/python -m pytest tests/scenarios/raft
```
