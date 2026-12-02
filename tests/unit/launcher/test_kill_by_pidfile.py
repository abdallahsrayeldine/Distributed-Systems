"""Guard for ISSUE-006: processes are stopped by pidfile, never by name pattern.

Two nodes run the *identical* command line. A `pkill -f`-style kill of one would take both (and,
over SSH, even its own shell). The launcher must stop exactly the process recorded in the
pidfile, and must refuse to signal a process whose recorded start token no longer matches.
"""
import json
import subprocess
import sys

import pytest

from bidraft.launcher import Launcher, ProcessSpec, procs

pytestmark = pytest.mark.unit

SLEEP = [sys.executable, "-c", "import time; time.sleep(120)"]


def make(tmp_path):
    specs = {"a": ProcessSpec("a", list(SLEEP)), "b": ProcessSpec("b", list(SLEEP))}
    return Launcher(tmp_path / "run", specs)


def test_killing_one_node_leaves_an_identically_started_node_alone(tmp_path):
    launcher = make(tmp_path)
    try:
        assert launcher.spawn("a")["ok"] and launcher.spawn("b")["ok"]
        pid_b = procs.running_pid(launcher.run_dir, "b")
        assert pid_b is not None
        assert launcher.kill("a")["ok"] is True
        assert procs.running_pid(launcher.run_dir, "a") is None
        assert procs.running_pid(launcher.run_dir, "b") == pid_b   # untouched
    finally:
        launcher.kill("a")
        launcher.kill("b")


@pytest.mark.skipif(procs.IS_WINDOWS, reason="start-time token is only available on Linux")
def test_a_recycled_pid_is_never_signalled(tmp_path):
    launcher = make(tmp_path)
    stranger = subprocess.Popen(SLEEP)
    try:
        launcher.run_dir.mkdir(parents=True)
        (launcher.run_dir / "a.pid").write_text(
            json.dumps({"pid": stranger.pid, "token": "not-its-token"}), encoding="utf-8")
        assert procs.running_pid(launcher.run_dir, "a") is None
        assert launcher.kill("a")["code"] == "NOT_RUNNING"
        assert stranger.poll() is None          # the unrelated process is still running
    finally:
        stranger.kill()
        stranger.wait()
