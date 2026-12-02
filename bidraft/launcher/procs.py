"""Start, find and stop node processes safely (pidfile based).

Role: the process-control layer of the launcher. Processes are found through a pidfile
`<run_dir>/<node_id>.pid` holding `{"pid", "token"}`, where `token` identifies *that* process
(its start time on Linux). Never `pkill -f <name>`: on shared machines that kills other people's
processes and even our own shell (ISSUE-006). Works on Linux (the svm machines) and Windows
(the laptop's local multi-process fallback).
"""
import json
import os
import signal
import subprocess
import sys
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

IS_WINDOWS = sys.platform.startswith("win")


@dataclass
class ProcessSpec:
    """How to start one node process."""

    node_id: str
    argv: list[str]
    cwd: str | None = None
    env: dict[str, str] = field(default_factory=dict)


def start_token(pid: int) -> str | None:
    """A value that identifies the process behind `pid` (guards against pid reuse)."""
    if IS_WINDOWS:
        return None
    try:
        stat = Path("/proc/%d/stat" % pid).read_text()
    except OSError:
        return None
    # field 22 (starttime); the command name in field 2 may contain spaces, so split after ')'
    return stat.rsplit(")", 1)[1].split()[19]


def is_alive(pid: int) -> bool:
    """True if a process with this pid exists. (Never `os.kill(pid, 0)` on Windows: it kills.)"""
    if IS_WINDOWS:
        out = subprocess.run(["tasklist", "/FI", "PID eq %d" % pid, "/NH"], capture_output=True,
                             text=True, check=False).stdout
        return str(pid) in out.split()
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    # a zombie (exited, not yet reaped) is not alive for our purposes
    try:
        state = Path("/proc/%d/stat" % pid).read_text().rsplit(")", 1)[1].split()[0]
        return state != "Z"
    except OSError:
        return True


def spawn(spec: ProcessSpec, run_dir: Path) -> int:
    """Start the process detached from us, log to `<run_dir>/<node_id>.out`, write the pidfile."""
    run_dir.mkdir(parents=True, exist_ok=True)
    out = open(run_dir / ("%s.out" % spec.node_id), "ab")  # noqa: SIM115 (owned by the child)
    kwargs: dict[str, Any] = {}
    if sys.platform == "win32":      # literal check: mypy narrows on it (ISSUE-407)
        kwargs["creationflags"] = subprocess.CREATE_NEW_PROCESS_GROUP
    else:
        kwargs["start_new_session"] = True
    proc = subprocess.Popen(spec.argv, cwd=spec.cwd, env={**os.environ, **spec.env},
                            stdout=out, stderr=subprocess.STDOUT, stdin=subprocess.DEVNULL,
                            **kwargs)
    out.close()
    time.sleep(0.02)
    (run_dir / ("%s.pid" % spec.node_id)).write_text(
        json.dumps({"pid": proc.pid, "token": start_token(proc.pid)}), encoding="utf-8")
    return proc.pid


def read_pidfile(run_dir: Path, node_id: str) -> dict[str, Any] | None:
    """The recorded pid/token of a node, or None."""
    path = run_dir / ("%s.pid" % node_id)
    try:
        return dict(json.loads(path.read_text(encoding="utf-8")))
    except (OSError, ValueError):
        return None


def running_pid(run_dir: Path, node_id: str) -> int | None:
    """The pid of the node's process if it is alive and still the same process, else None."""
    info = read_pidfile(run_dir, node_id)
    if not info:
        return None
    pid = int(info["pid"])
    if not is_alive(pid):
        return None
    if info.get("token") is not None and start_token(pid) != info["token"]:
        return None  # the pid was reused by an unrelated process: do not touch it
    return pid


def stop(run_dir: Path, node_id: str, grace_s: float = 2.0, hard: bool = False) -> bool:
    """Stop the node's process found via the pidfile. True if a process was stopped.

    SIGTERM first (the node shuts down cleanly), SIGKILL if it is still there after `grace_s`;
    `hard=True` sends SIGKILL at once, which is what a crash looks like (demo: kill the leader).
    """
    pid = running_pid(run_dir, node_id)
    if pid is None:
        return False
    try:
        os.kill(pid, getattr(signal, "SIGKILL", signal.SIGTERM) if hard else signal.SIGTERM)
    except (ProcessLookupError, PermissionError):
        return False
    deadline = time.time() + grace_s
    while time.time() < deadline and running_pid(run_dir, node_id) == pid:
        time.sleep(0.02)
    if running_pid(run_dir, node_id) == pid and not IS_WINDOWS:
        os.kill(pid, getattr(signal, "SIGKILL", signal.SIGTERM))  # no SIGKILL on Windows
        time.sleep(0.05)
    return True
