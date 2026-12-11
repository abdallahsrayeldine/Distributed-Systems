# bidraft/transport

Newline-delimited JSON over TCP with asyncio (plan Section 5.5, slice S1; contract
`docs/CONTRACTS.md` section 5). Standard library only, Python 3.10 compatible.

| File | Content |
|---|---|
| `framing.py` | `encode_message` / `decode_line`, `MAX_LINE_BYTES` (1 MiB), `FrameTooLarge`, `MalformedMessage` |
| `server.py` | `MessageServer(host, port, handler, *, faults, logger, max_line_bytes, concurrent_async, max_inflight_per_conn)`, `Reply` |
| `client.py` | `PeerClient(resolve, self_id, faults, *, logger, queue_size, backoff_*..., auth)` |
| `auth.py` | `Authenticator` (HMAC-SHA256 sign/verify with a 30 s window), `AUTH_TYPES`, `write_key`, `load_key` (D35, S27) |

## Behaviour
- **Server**: `port=0` is allowed, `bound_port` gives the real one. The handler
  `handler(msg, reply)` may be sync or async; `await reply({...})` answers on the same
  connection with `reply_to` set to the request's `req_id`. Lines are handled in arrival order;
  async handlers are awaited inline unless `concurrent_async=True` (use it for slow gateway
  handlers); then at most `max_inflight_per_conn` (default 256) handlers of one connection run
  at once and the read loop stops reading until one finishes (TCP back-pressure, no unbounded
  task growth). A reply without a `type` is sent with `type: "REPLY"`. A malformed line is logged and skipped. An oversize line, or EOF in the middle of
  a line, closes that connection only. Handler exceptions are logged and counted.
- **Client**: `send(dst, msg)` never blocks: it stamps `from`, asks the fault layer, encodes and
  queues. One persistent connection and one sender task per destination; reconnect with
  exponential backoff (50 ms doubling, capped at 1 s). The queue holds `queue_size` messages
  (default 1024); when full the *oldest* is dropped and `stats["dropped_overflow"]` counts it.
  `request(dst, msg, timeout_s)` raises `asyncio.TimeoutError` on timeout (its subclass
  `RequestNotSent` when the request was never written to a connection, so the destination
  certainly never saw it; D35) and `ConnectionError` if the connection broke while the request
  was in flight (retry with the same `req_id`).
  An unexpected exception inside a sender task is logged (`sender_error`, counted in
  `stats["sender_errors"]`) and the task backs off and continues; it never stays dead.
- **Faults**: `PeerClient` calls `faults.on_send` (drop or delay) before queueing and
  `faults.on_recv` for every message it reads. `MessageServer(faults=...)` calls `on_recv` for
  inbound messages and answers `FAULT` messages itself. Wire the **same** `FaultLayer` into
  both, otherwise `drop_from` and the inbound half of `partition` do not affect Raft traffic,
  which arrives on the server side. Delays preserve per-destination order. Rules are checked
  when a message is queued, not when it is dequeued: a message already queued behind an injected
  delay keeps its own release time, so `heal` does not release that backlog early and a later
  `partition` does not purge it (like packets already in flight on a slow link). Delays are
  capped at 1 hour (`MAX_DELAY_MS`) so the backlog is always bounded.
- **Logging**: optional `logger(event, **fields)` (pass `NodeLog.log`). Events: `peer_up`,
  `peer_down` (once per outage), `peer_closed`, `write_error`, `send_dropped`,
  `malformed_message` (also for JSON nested too deeply to parse), `oversize_line`,
  `handler_error`, `reply_error`, `sender_error`.
- **Stats**: both classes expose `stats: dict[str, int]` counters (for STATUS/METRICS).

## Authentication (D35, S27)
With `auth=Authenticator(...)` the client signs every message and drops replies without a valid
MAC; the server refuses node and control messages (`AUTH_TYPES`: Raft, FETCH, READ_INDEX, FAULT,
ADD_VOTER, REMOVE_VOTER, REGISTER, HEARTBEAT, launcher commands) without one (Raft silently, others with RESULT
`UNAUTHENTICATED`) and signs every reply. User messages stay open: users have no key. There is no
encryption, and a node holding the key is trusted (Byzantine faults are out of scope). The key
itself is never logged; `repr(Authenticator)` hides it.

## Messages in/out
Any JSON object with a string `type`; the envelope (`from`, `req_id`, `reply_to`) is described
in the contract. Transport itself only reads `type`, `from`, `req_id` and `reply_to`, and
intercepts `FAULT` when a fault layer is attached to the server.

## Test
`pytest tests/unit/transport` (real sockets on 127.0.0.1, no pytest-asyncio needed).
