# bidraft/cli

The `bidraft` command line and the client library behind it (a **user program**, not a node).

| File | Content |
|---|---|
| `cluster.py` | `Cluster`: `cluster.json` with node addresses, optional SSH-tunnel `local` addresses, name server, launchers, optional `key_file` (cluster key, relative to the file; `authenticator()` signs every request of `UserClient`, D35/S27) |
| `srv.py` | Client-side load balancer (D35): `srv_order` (RFC 2782: lowest priority, then weighted random), `discover` (LOOKUP with the user's zone; falls back to `cluster.json` order if the name server is missing, silent for 1 s or lists nothing; known addresses, such as tunnels, are never replaced). CLI `--zone` |
| `client.py` | `UserClient`: `write()` (retries with the same request id, follows `NOT_LEADER`; session ids `<user>.<random>#<seq>` with `acked`; ends `UNKNOWN` when the write may have reached the log without an answer, `UNAVAILABLE` when no node took it; D35), `read()`, `watch()` (ordered by `(index, seq)`, de-duplicated, reconnects). The CLI's `--req-id` resends a write with a given id. `sim_rtt_ms` (CLI `--sim-rtt-ms`) simulates a distant user: half the round trip before each request, half after the reply, outside the timeout; feed events are not delayed (S29) |
| `main.py` | commands `create`, `deposit`, `bid`, `auctions`, `auction`, `balance`, `watch`, `status`, `fault`, `add-voter`, `remove-voter` (membership, D35/S28: sent to the leader, following NOT_LEADER) |

```
python -m bidraft.cli --cluster cluster.json create "old lamp" 10 120 --seller sam
python -m bidraft.cli --cluster cluster.json deposit 100 --user alice
python -m bidraft.cli --cluster cluster.json bid a1 --max 40 --user alice
python -m bidraft.cli --cluster cluster.json watch a1 --entry n2
python -m bidraft.cli --cluster cluster.json status
```

Messages out: `CREATE_AUCTION`, `DEPOSIT`, `PLACE_BID`, `QUERY`, `SUBSCRIBE`, `STATUS`, `FAULT`;
in: `RESULT`, `NOT_LEADER`, `EVENT` (see `docs/PROTOCOL.md`). `--confirmed-file` appends every
confirmed write to the file the checker reads for invariant 5.

From the laptop the svm nodes are only reachable through SSH tunnels; put the tunnel address in the
`local` field of `cluster.json` (see `docs/SPECS.md`).

## Test
`pytest tests/unit/cli` (a fake in-process node answers `NOT_LEADER`, `TIMEOUT`, events).
