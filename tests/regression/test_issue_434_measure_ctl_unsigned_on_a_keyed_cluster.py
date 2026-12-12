"""ISSUE-434: `tools/measure.py` sent launcher commands without the cluster key.

Found while preparing the measurements: every launcher on svm checks a MAC on its commands, but
`measure.ctl` (used to restart a killed voter after each failover run and to start and stop
edges for the fan-out) built `bidraft.launcher.ctl` without `--key-file`, so every such call would
have been refused with `UNAUTHENTICATED` and the run would have stopped after its first kill. It now
signs when the deployed cluster has a key, and not on a `--no-key` deployment.
"""
from __future__ import annotations

import json
import shlex
from pathlib import Path

import pytest

import tools.measure as measure
from bidraft.deploy import DeployPlan

pytestmark = pytest.mark.regression


def _command(monkeypatch: pytest.MonkeyPatch, plan: DeployPlan) -> list[str]:
    seen: list[str] = []
    monkeypatch.setattr(measure, "remote", lambda _alias, script, timeout=900: seen.append(
        script) or "")
    measure.ctl(plan, "svm-11", "spawn", "n1")
    return shlex.split(seen[0])


def test_launcher_commands_are_signed_on_a_keyed_cluster(monkeypatch: pytest.MonkeyPatch) -> None:
    words = _command(monkeypatch, DeployPlan())
    assert words[words.index("--key-file") + 1] == "conf/cluster.key"


def test_and_not_signed_on_a_cluster_deployed_without_a_key(
        monkeypatch: pytest.MonkeyPatch) -> None:
    assert "--key-file" not in _command(monkeypatch, DeployPlan(keyed=False))


def test_measure_follows_the_generated_cluster_file(tmp_path: Path,
                                                    monkeypatch: pytest.MonkeyPatch) -> None:
    for keyed in (True, False):
        (tmp_path / "cluster.json").write_text(json.dumps(DeployPlan(keyed=keyed).cluster_json()),
                                               encoding="utf-8")
        monkeypatch.setattr(measure, "GENERATED_CLUSTER", tmp_path / "cluster.json")
        assert measure.deployed_keyed() is keyed
