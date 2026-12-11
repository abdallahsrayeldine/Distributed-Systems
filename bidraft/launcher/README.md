# bidraft/launcher

The per-machine supervisor (decision D06). We have no root and no containers, so one small
standard-library process per machine, started by hand, starts and stops the node processes of
that machine. The dashboard uses it for kill/restart; the leader's autoscaler uses it to start and
stop edge nodes (plan Section 4).

| File | Content |
|---|---|
| `procs.py` | spawn / find / stop by **pidfile + start-time token**, never by process name (ISSUE-006); Windows-safe liveness check |
| `launcher.py` | `Launcher` (spawn, kill, restart, start_edge, stop_edge, list) and `LauncherServer` |
| `__main__.py` | `python -m bidraft.launcher --config launcher.json --port 47003` |
| `ctl.py` | the control CLI: `python -m bidraft.launcher.ctl --port 47003 spawn n1` (also `kill [--hard]`, `restart`, `list`, `start-edge`, `stop-edge`); `build_parser()` is tested |

## Messages
In: `SPAWN`, `KILL`, `RESTART`, `LIST` (deviation V04), `START_EDGE`, `STOP_EDGE`. Out: `RESULT`
(`ok`, `code` such as `OK`, `ALREADY_RUNNING`, `NOT_RUNNING`, `UNKNOWN_NODE`, `NO_EDGE_TEMPLATE`,
`INVALID` for a node id that is not a plain name: a letter or digit, then up to 31 letters, digits,
`_` or `-`, ISSUE-415).

## Config (JSON)
`{"run_dir": "run", "nodes": {"n1": {"argv": [...], "cwd": ".", "env": {}}}, "edge_argv": [... "{node_id}" ... "{port}" ...]}`.
Node stdout/stderr go to `<run_dir>/<node_id>.out`, pids to `<run_dir>/<node_id>.pid`.

## Safety
With `--key-file conf/cluster.key` (deploy passes it to the launcher and to `ctl`) every launcher
command must carry a valid MAC (D35, S27); unsigned commands get `UNAUTHENTICATED`, so nobody
without the key can kill or start processes.
The pidfile records the process start time (Linux). A recycled pid is never signalled. We never
use `pkill -f` and never `os.kill(pid, 0)` on Windows (it terminates the process there).

## Test
`pytest tests/unit/launcher` (starts real throw-away Python processes).
