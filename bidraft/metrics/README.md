# bidraft/metrics

Pure measurement helpers for the STATUS/METRICS messages, the dashboard and the load
generator (plan Section 5.5, slice S11; contract `docs/CONTRACTS.md` section 6).

| Class | Use |
|---|---|
| `LatencyRecorder(window)` | sliding window of latency samples; `p50`, `p95`, `max`, `count`, `snapshot()` |
| `RateCounter(window_ms, now_ms)` | events per second over a window; `mark()`, `rate()`, `snapshot()` |
| `Stopwatch(now_ms)` | one interval: `start()`, `stop()`, `elapsed()` |
| `FailoverWatch(now_ms)` | failover time of one node: `observe(leader)` once per tick; the interval from "leader lost" to "leader known"; `elapsed()`, `last_ms` (ISSUE-408) |

Design notes
- No I/O and no hidden clock. Time is an integer number of milliseconds from an injected
  `now_ms` callable (default `monotonic_ms`).
- Percentiles are nearest-rank (an actual sample, never interpolated); an empty window gives
  `None`, which serialises to JSON `null`.
- `RateCounter` counts events in the half-open window `(now - window, now]` and divides by the
  full window, so it under-reports during the first window instead of inflating.

Messages in/out: none directly; the node puts `snapshot()` dicts into STATUS/METRICS replies.

Test: `pytest tests/unit/metrics`
