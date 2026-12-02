# bidraft/obs

Per-node structured log (plan Section 5.5; `docs/SPECS.md` "Observability"; contract section 6).

- `NodeLog(path, node_id, context=None, clock=...)`: `log(event, **fields)` appends one JSON
  line `{"ts","node","term","role","event", ...extras}`. Flushed per line, so a killed node
  loses nothing. `ts` is integer milliseconds. `context()` returns `{"term","role"}`; both may
  be overridden per call. Fields named `ts`, `node` or `event` are stored as `x_<name>`.
- `read_events(path, event=None)`: generator of the logged dicts; skips blank or partial lines.

Wiring: `node.py` creates a `NodeLog` and passes `log.log` (signature `logger(event, **fields)`)
as the logger of `MessageServer`, `PeerClient` and `FaultLayer`. Events written by those:
`fault_rule`, `fault_drop`, `fault_delay`, `peer_up`, `peer_down`, `malformed_message`,
`oversize_line`, `handler_error`, `send_dropped`.

Messages in/out: none (files only). Test: `pytest tests/unit/obs`
