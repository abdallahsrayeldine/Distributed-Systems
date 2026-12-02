# bidraft/faults

Fault injection for the partition and slow-link demos (plan Section 5.5, slice S7; contract
`docs/CONTRACTS.md` section 5).

Main file: `layer.py` (`FaultLayer`).

| Hook / method | Meaning |
|---|---|
| `on_send(dst, msg) -> float \| None` | None = drop, else delay in seconds (0.0 = send now) |
| `on_recv(src, msg) -> bool` | False = drop |
| `handle(msg) -> dict` | process a `FAULT` message, return the `FAULT_REPLY` |
| `apply_rule(action, targets, ms, jitter_ms)` | same as `handle` from Python (raises ValueError) |
| `describe() -> dict` | active rules plus counters, for STATUS |

Messages in: `FAULT {"action": drop_to|drop_from|delay_to|partition|heal|status, "target" or
"targets": [...], "ms": int, "jitter_ms": int}`. Message out: `FAULT_REPLY {ok, action, state,
error?, reply_to}`.

Semantics
- `drop_to X`: outgoing messages to X are dropped. `drop_from X`: incoming ones from X.
- `partition [X, Y]`: both directions for those nodes. Rules accumulate; `heal` removes them
  (all, or only the named targets). `delay_to X ms jitter_ms`: delay = ms + uniform[0, jitter_ms];
  ms = jitter_ms = 0 removes it; each must be an int in [0, 3600000] (`MAX_DELAY_MS`), larger
  values are rejected with `ok: false`. Per-destination order is kept by the transport (the delay is
  applied at the head of the queue).
- `FAULT` messages are never faulted themselves (a partitioned node must still receive `heal`).
- Rules live in memory only: a restarted node starts healed.
- Every rule change and every dropped or delayed message goes to the injected
  `logger(event, **fields)` (events `fault_rule`, `fault_drop`, `fault_delay`, `fault_rejected`)
  and into the counters in `describe()["counters"]`.

Wiring: give the same `FaultLayer` to `MessageServer(..., faults=layer)` (inbound hook, and it
answers `FAULT` messages itself) and to `PeerClient(..., faults=layer)` (outbound hook).

Test: `pytest tests/unit/faults tests/unit/transport/test_faults_integration.py`
