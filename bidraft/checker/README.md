# bidraft/checker

The checker script required by the plan (Section 8): after a run it compares the logs of all
nodes and verifies the six safety invariants (`docs/SPECS.md`).

| File | Content |
|---|---|
| `checks.py` | `check(logs, commit, confirmed)` pure function returning a `Report` of violations |
| `loader.py` | reads `<data_dir>/<node>/log.jsonl` and the `commit` events of `events.jsonl` |
| `__main__.py` | `python -m bidraft.checker <data_dir> [--confirmed confirmed.jsonl]` |

## How it works
The committed prefix of the node with the highest commit index is the *canonical log*. Every
other node must hold an identical prefix (invariant 1; indexes contiguous, `ts` and `term` never
decrease). The canonical log is replayed through a fresh `AuctionState` and every step is
re-verified independently: a bid accepted after the deadline (2), more than one outcome or a
settled auction without exactly one charge (3, 4), balances that differ from deposits and
settlements, money created or lost (4), confirmed requests missing from the log (5). Invariant 6
(a minority never commits) follows from 1 and 5, and the simulator scenarios also assert the
commit index of isolated nodes.

## Inputs written by nodes
`log.jsonl` (Raft log) and `events.jsonl` with `{"event": "commit", "index": N}` lines. Clients
that confirm bids to users append `{"req_id", "index"}` lines to a `confirmed.jsonl` file.

## Test
`pytest tests/unit/checker` (includes a deliberately broken state machine to prove the checker
detects violations rather than trusting the state machine).
