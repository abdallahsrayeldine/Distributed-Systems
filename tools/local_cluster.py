"""Run a BidRaft cluster on this machine: a name server and N voters on 127.0.0.1.

    python tools/local_cluster.py                     # 3 voters, files in run/local
    python tools/local_cluster.py --voters 5 --dir run/five

Writes `<dir>/cluster.json` for the CLI and the dashboard, then runs until Ctrl+C, which stops
every process it started. Raft data stays in `<dir>/data` (delete the folder for a fresh start);
each process writes its output to `<dir>/<id>.out`.
"""
from __future__ import annotations

import argparse
import json
import subprocess
import sys
import time
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[1]
HOST = "127.0.0.1"


def node_configs(folder: Path, voters: int, base_port: int) -> dict[str, dict[str, Any]]:
    """Config of every voter: the name server is on `base_port`, voter i on `base_port + i`."""
    name_server = {"host": HOST, "port": base_port}
    return {
        "n%d" % i: {"id": "n%d" % i, "role": "voter", "host": HOST, "bind_host": HOST,
                    "port": base_port + i, "data_dir": str(folder / "data" / ("n%d" % i)),
                    "name_server": name_server, "expected_voters": voters, "heartbeat_s": 1.0}
        for i in range(1, voters + 1)
    }


def cluster_file(configs: dict[str, dict[str, Any]], base_port: int) -> dict[str, Any]:
    """The `cluster.json` the CLI and the dashboard read."""
    return {"nodes": {nid: {"host": HOST, "port": c["port"]} for nid, c in configs.items()},
            "name_server": {"host": HOST, "port": base_port}}


class LocalCluster:
    """The processes of one local cluster, tracked by their own handles."""

    def __init__(self, folder: Path, voters: int = 3, base_port: int = 47200) -> None:
        """Write the config files; nothing runs until `start()`."""
        self.folder = folder
        self.base_port = base_port
        folder.mkdir(parents=True, exist_ok=True)
        self.configs = node_configs(folder, voters, base_port)
        for nid, cfg in self.configs.items():
            (folder / ("%s.json" % nid)).write_text(json.dumps(cfg, indent=1), encoding="utf-8")
        self.cluster_json = folder / "cluster.json"
        self.cluster_json.write_text(json.dumps(cluster_file(self.configs, base_port), indent=1),
                                     encoding="utf-8")
        self.procs: dict[str, subprocess.Popen[bytes]] = {}

    def _spawn(self, name: str, args: list[str]) -> None:
        """Start `python -m <args>` with its output in `<folder>/<name>.out`."""
        with open(self.folder / ("%s.out" % name), "ab") as out:
            self.procs[name] = subprocess.Popen([sys.executable, "-m", *args], cwd=str(ROOT),
                                                stdout=out, stderr=subprocess.STDOUT)

    def start(self) -> None:
        """Start the name server, then every voter."""
        self._spawn("ns", ["bidraft.naming", "--host", HOST, "--port", str(self.base_port)])
        for nid in self.configs:
            self._spawn(nid, ["bidraft.node", "--config", str(self.folder / ("%s.json" % nid))])

    def stopped(self) -> list[str]:
        """Names of processes that have exited."""
        return [name for name, p in self.procs.items() if p.poll() is not None]

    def stop(self) -> None:
        """Stop every process this object started."""
        for p in self.procs.values():
            if p.poll() is None:
                p.terminate()
        for p in self.procs.values():
            try:
                p.wait(10)
            except subprocess.TimeoutExpired:
                p.kill()
                p.wait(10)


def main(argv: list[str] | None = None) -> None:
    """Start the cluster and keep it running until Ctrl+C."""
    parser = argparse.ArgumentParser(description="Run a BidRaft cluster on 127.0.0.1")
    parser.add_argument("--voters", type=int, default=3, choices=(3, 4, 5))
    parser.add_argument("--dir", type=Path, default=ROOT / "run" / "local")
    parser.add_argument("--base-port", type=int, default=47200)
    args = parser.parse_args(argv)
    cluster = LocalCluster(args.dir.resolve(), args.voters, args.base_port)
    cluster.start()
    print("cluster running: %s; stop with Ctrl+C" % ", ".join(cluster.procs))
    print("cluster file:    %s" % cluster.cluster_json)
    try:
        while True:
            time.sleep(1)
            for name in cluster.stopped():
                print("process %s exited (see %s.out)" % (name, cluster.folder / name))
                cluster.procs.pop(name)
    except KeyboardInterrupt:
        pass
    finally:
        cluster.stop()
        print("stopped")


if __name__ == "__main__":
    main()
