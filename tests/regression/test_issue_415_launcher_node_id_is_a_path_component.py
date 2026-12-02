"""ISSUE-415: the launcher used a node id from the network as a file name.

Found by the independent review. `START_EDGE` with `node_id="../../evil"` created `evil.out` and
`evil.pid` two folders above the run directory and registered the id; KILL read pidfiles from such
paths. The launcher listens on every interface without authentication (the trust model of the
course network), so the id must at least be a plain name.
"""
from __future__ import annotations

from pathlib import Path

import pytest

from bidraft.launcher import procs
from bidraft.launcher.launcher import Launcher, valid_node_id

pytestmark = pytest.mark.regression

BAD = ["../../evil", "..", "a/b", "a\b", ".hidden", "", "x" * 40, "a b", "a;rm", "e1\n", "n1\x00"]


@pytest.mark.parametrize("name", BAD)
def test_unsafe_ids_are_refused_everywhere(name: str, tmp_path: Path,
                                           monkeypatch: pytest.MonkeyPatch) -> None:
    spawned: list[str] = []
    monkeypatch.setattr(procs, "spawn", lambda spec, run_dir: spawned.append(spec.node_id) or 1)
    launcher = Launcher(tmp_path / "run", {}, ["prog", "{node_id}", "{port}"])
    assert not valid_node_id(name)
    for result in (launcher.start_edge(name, 1), launcher.spawn(name), launcher.kill(name),
                   launcher.restart(name), launcher.stop_edge(name)):
        assert not result["ok"] and result["code"] in ("INVALID", "UNKNOWN_NODE")
    assert spawned == [] and launcher.list() == [] and not (tmp_path / "evil.pid").exists()


@pytest.mark.parametrize("name", ["n1", "e12", "ns", "node-3", "a_b"])
def test_plain_ids_are_accepted(name: str) -> None:
    assert valid_node_id(name)
