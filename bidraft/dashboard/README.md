# bidraft/dashboard

A web dashboard for the demo: an auction page for users and an admin page for the cluster. It is a
laptop-side program (like the CLI): it talks to the nodes with `UserClient`, `Cluster` and
`PeerClient`, over the SSH-tunnel `local` addresses in `cluster.json`. The nodes never serve HTTP.
Backend: asyncio and the standard library only (own small HTTP/1.1 server). Front end: plain
HTML, CSS and JavaScript modules, no npm, no CDN, works offline.

## Run

```
python -m bidraft.dashboard --cluster cluster.json --port 8080
```

Then open `http://127.0.0.1:8080/` (auctions) and `http://127.0.0.1:8080/admin` (cluster).

| Flag | Default | Meaning |
|---|---|---|
| `--cluster` | required | cluster description (`bidraft.cli.cluster`) |
| `--host` | `127.0.0.1` | bind address; anything but loopback prints a warning (no login) |
| `--port` | `8080` | HTTP port (0 = any free port) |
| `--data-dir` | none | directory with `<node>/events.jsonl` and `log.jsonl` for `/api/checker` |
| `--confirmed-file` | none | JSON-lines file recording each acknowledged write (checker input) |
| `--poll-interval` | `1.0` | seconds between polls of the nodes |
| `--show-secrets` | off | the admin log tail shows the maxima of automatic bids (hidden otherwise, D35) |

On a cluster with a key (the svm deployment), `cluster.json` names it in `key_file`; the
dashboard then signs FAULT and launcher commands, and `--show-secrets` works (a node shows maxima
only to a signed request). Without the key those buttons answer `UNAUTHENTICATED`.

Process control (kill, restart, start) needs a `launcher` entry per machine in `cluster.json`, and
each node names its launcher with a `"launcher": "<name>"` field (`tools/deploy.py` writes it), else
the launcher named after its `machine` field (older generated files, ISSUE-432); with a single
launcher it is used for all nodes. Without launchers the buttons answer "no launcher". The quorum
tile counts the ready leader's voter set, else the newest membership change a node reports (S28,
ISSUE-433).

## Modules

| File | Role |
|---|---|
| `main.py`, `__main__.py` | command line |
| `app.py` | `Dashboard`: wires backend, HTTP server and static files; start/stop |
| `httpd.py` | minimal HTTP/1.1 server: limits, timeouts, Host/Origin checks, SSE streaming |
| `static.py` | static file serving with path-traversal protection |
| `validate.py` | whitelisting validation of every request body |
| `backend.py` | polling, aggregation, writes, faults, process control, checker |
| `hub.py` | `EventHub`: ring buffer and fan-out of the live feed, fail-over between nodes |
| `api.py` | route handlers |
| `static/` | the front end (`index.html`, `css/app.css`, `js/*.js`, `favicon.svg`) |

## API

| Route | Meaning |
|---|---|
| `GET /api/state[?fresh=1]` | per-node status, leader, quorum, auctions, balances, server time |
| `GET /api/auctions` | auction list with public data only (maximum bids hidden) |
| `POST /api/write` | `CREATE_AUCTION`, `DEPOSIT`, `PLACE_BID` (`amount` or `max`); returns the node's RESULT |
| `GET /api/log_tail?node=&n=` | last `n` (at most 200) log entries of a node (admin; maxima `"hidden"` unless `--show-secrets`; `redacted` says which) |
| `GET /api/metrics[?fresh=1]` | METRICS of the leader plus a short history |
| `POST /api/fault` | `drop_to`, `drop_from`, `delay_to`, `partition`, `heal`, `status`, `isolate`, `heal_all` |
| `POST /api/proc` | `kill`, `restart`, `spawn` a node, or `list` |
| `GET /api/checker[?fresh=1]` | verdict of the safety checker over `--data-dir` |
| `GET /api/events` | Server-Sent Events: `hello`, `auction` (id `index.seq`), `lagged`, keep-alives |

Events are ordered by `(index, seq)` and de-duplicated; `Last-Event-ID` resumes. When the node the
feed follows dies, the hub moves to another reachable node and resumes after the last event it
delivered, so the browser sees no gap and no repeat.

## Security notes

- Bound to loopback by default; `Host` must be a loopback name and `Origin`, when present, must
  match it (blocks DNS rebinding and cross-site POSTs from other pages).
- Bodies are limited to 64 KiB, headers to 16 KiB, 64 connections, 32 live-feed clients; JSON must
  be `application/json`; unknown fields are rejected; anything malformed gets a 4xx, never a crash.
- Static files: no `..`, encoded dots, backslashes, drive letters, hidden files or symlink escapes.
- Strict Content-Security-Policy (no inline script or style, no external origins).
- No credentials are read or stored. The admin view has no authentication: keep the loopback bind,
  or put it behind an SSH tunnel.

## Tests

`tests/unit/dashboard` (server, routing, validation, API against a fake cluster, hub),
`tests/scenarios/dashboard` (real 3-node cluster, in-process launcher), `tests/ui` (Playwright,
marker `ui`, skipped when Playwright or a browser is missing; screenshots in
`tests/ui/screenshots/`, git-ignored).
