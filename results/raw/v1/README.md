# Raw rows from before S29

- `sweep.jsonl`, `fanout.jsonl`, `failover.jsonl`: the v1.0 measurements of 2026-12-02 (no message
  authentication, no group commit), the source of the earlier RESULTS tables.
- `sweep-pre-435.jsonl`: the first S29 sweep (2026-12-12, keyed cluster, group commit) before the
  clock-bound fix ISSUE-435; its 64-worker row contains the 7 s leaderless gap that found the bug.

New S29 rows are written to `results/raw/` by `tools/measure.py`.
