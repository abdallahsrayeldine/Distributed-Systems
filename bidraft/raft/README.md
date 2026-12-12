# bidraft/raft

Our own Raft consensus core (plan Section 5.1; contract `docs/CONTRACTS.md` section 4; decisions
D16 check-quorum, D25 monotone `ts`, D26 pre-vote). It is event-driven and clock-free: the caller
passes `now_ms` into `tick()` and `receive()`, and it never touches sockets, threads or files, so
the same code runs on the simulator (`bidraft/simulation/`) and on real TCP.

## Files

| File | Role |
|---|---|
| `node.py` | `RaftNode`, `RaftConfig`, `Role`: elections, pre-vote, check-quorum, clock bound (D35: `clock_ms` in votes and replies, `max_clock_skew_ms`; votes refuse only a candidate ahead, the leader check allows for half the round trip, ISSUE-435/D37), replication, commit, apply, learners (pushed to, or with `push_to_learners=False` pulling: `committed_entries`, `install_committed`, `drop_conflicting_last`, D35/S26), group commit (`propose_many`: one storage append and one APPEND_ENTRIES round per batch, D35), membership change (`propose_config`, `CONFIG` entries, D35/S28), ReadIndex support (`heartbeat_now` returns a round id = the sequence number of its first message, ISSUE-428; `leadership_confirmed(round_id)` counts answers echoing that message or a later one as `reply_to`), `status()` (per-peer `clock_offset_ms`), stats |
| `log.py` | `RaftLog`: in-memory 1-based log (term lookup, truncation, `conflict_index` helper, up-to-date check) |
| `storage.py` | `Storage` protocol, `MemoryStorage` (survives simulated crashes), `FileStorage` (`meta.json` via temp file + fsync + atomic rename; `log.jsonl` append + fsync; truncate by rewriting through a temp file; torn last line tolerated on load) |
| `rpc.py` | Builders for the four wire messages, so the dict shapes live in one place |

## Messages

In and out (all carry `type`, `from`, `req_id`; replies also `reply_to`):

- `REQUEST_VOTE {term, candidate_id, last_log_index, last_log_term, prevote}`
- `VOTE {term, granted, prevote}`
- `APPEND_ENTRIES {term, leader_id, prev_log_index, prev_log_term, entries, leader_commit, sent_ms}`
- `APPEND_REPLY {term, success, match_index, conflict_index, load, echo_ms}`

`load` comes from `node.load_fn` (a callable, default 0); `echo_ms` echoes `sent_ms` so the leader
can measure round trips.

## Behaviour in one paragraph

Randomised election timeouts come from the injected `rng`. Before a real election a node asks for
pre-votes and only bumps its term if a majority would grant; a node that heard a leader within the
minimum election timeout refuses (leader stickiness). A leader steps down when it has not heard
from a majority of voters within `election_timeout_max_ms`. A new leader appends a `NOOP` and only
counts replicas for entries of its own term (Raft 5.4.2). Followers answer a failed consistency
check with `conflict_index` so the leader backtracks a whole term at once. `ts` never decreases
along the log (`ts = max(now_ms, last ts)`). Term, vote and log are persisted before any reply or
send. Learners receive `APPEND_ENTRIES` (or pull); they never campaign and are not counted in
the quorum, but they answer vote requests (S28: a just-added voter may not have stored its
`CONFIG` yet). Membership changes (D35, S28, thesis 4.1): `propose_config` appends a `CONFIG`
entry; the voter set is the newest one in the log, committed or not, and falls back on truncation;
one change at a time, only after the leader's start-of-term NOOP is committed; removed voters stay
learners. `tests/scenarios/raft/test_membership_change.py` reproduces the published counterexample
with the guard switched off (a committed entry is lost) and shows it safe with the guard on. The
quorum is `floor(n_voters / 2) + 1`, so 3, 4 and 5 voters all work. Committed entries
go to the `apply` callback exactly once, in order, then to listeners; a restarted node replays its
whole log as the commit index advances (no snapshots).

## Test

```
.venv/Scripts/python -m pytest tests/unit/raft tests/scenarios/raft
```

`tests/unit/raft` drives a single node by hand (`harness.py`); `tests/scenarios/raft` runs whole
clusters on the simulator over many seeds, including an 80-seed fault fuzz.
