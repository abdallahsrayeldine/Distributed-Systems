"""ISSUE-432: the dashboard's Kill, Restart and Start buttons were disabled on the deployed cluster.

Found while recording the demo video (2026-12-06): `tools/deploy.py` writes a `cluster.json` whose
launchers are keyed by machine alias and whose nodes carry `machine` but no `launcher` field, and
`Backend.launcher_for` only accepted a `launcher` field or a single launcher. Every node got no
launcher, so the admin view greyed out process control. The backend now falls back to the node's
`machine`, and `cluster_json` writes `launcher` too.
"""
import json
from pathlib import Path

import pytest

from bidraft.cli.cluster import Cluster
from bidraft.dashboard.backend import Backend
from bidraft.deploy.plan import DeployPlan

pytestmark = pytest.mark.regression


def _backend(tmp_path: Path, raw: dict) -> Backend:
    raw = {k: v for k, v in raw.items() if k != "key_file"}   # no key needed here
    path = tmp_path / "cluster.json"
    path.write_text(json.dumps(raw), encoding="utf-8")
    return Backend(Cluster.load(path))


def test_every_deployed_node_maps_to_the_launcher_on_its_machine(tmp_path: Path) -> None:
    raw = DeployPlan().cluster_json()
    assert len(raw["launchers"]) == 3
    for nid, entry in raw["nodes"].items():
        assert entry["launcher"] == entry["machine"] in raw["launchers"], nid
    backend = _backend(tmp_path, raw)
    assert all(backend.launcher_for(n) == raw["nodes"][n]["machine"] for n in raw["nodes"])


def test_a_cluster_json_from_before_the_fix_still_works(tmp_path: Path) -> None:
    raw = DeployPlan().cluster_json()
    for entry in raw["nodes"].values():
        entry.pop("launcher", None)              # files generated before ISSUE-432 was fixed
    backend = _backend(tmp_path, raw)
    assert all(backend.launcher_for(n) == raw["nodes"][n]["machine"] for n in raw["nodes"])
