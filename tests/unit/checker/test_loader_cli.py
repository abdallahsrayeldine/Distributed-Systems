"""Loader and command line of the checker, using temporary run directories."""
import json
from pathlib import Path

import pytest

from bidraft.checker.__main__ import main
from bidraft.checker.loader import load_run
from tests.unit.checker.test_checks import history

pytestmark = pytest.mark.unit


def write_node(root: Path, name: str, entries, commit: int, torn: bool = False) -> None:
    node = root / name
    node.mkdir()
    lines = [json.dumps(e.to_dict()) for e in entries]
    text = "\n".join(lines) + "\n" + ('{"index": 99, "te' if torn else "")
    (node / "log.jsonl").write_text(text, encoding="utf-8")
    events = [{"event": "commit", "index": min(commit, 3)}, {"event": "commit", "index": commit}]
    (node / "events.jsonl").write_text("\n".join(json.dumps(e) for e in events) + "\n",
                                       encoding="utf-8")


def test_load_run_reads_logs_commit_and_ignores_a_torn_last_line(tmp_path):
    write_node(tmp_path, "n1", history(), 8)
    write_node(tmp_path, "n2", history()[:5], 5, torn=True)
    logs, commit = load_run(tmp_path)
    assert commit == {"n1": 8, "n2": 5}
    assert len(logs["n1"]) == 8 and len(logs["n2"]) == 5


def test_cli_exit_codes(tmp_path, capsys):
    assert main([str(tmp_path / "missing")]) == 2
    assert main([str(tmp_path)]) == 2                      # empty directory
    write_node(tmp_path, "n1", history(), 8)
    write_node(tmp_path, "n2", history(), 8)
    assert main([str(tmp_path)]) == 0
    assert "OK" in capsys.readouterr().out
    confirmed = tmp_path / "confirmed.jsonl"
    confirmed.write_text(json.dumps({"req_id": "never-committed"}) + "\n", encoding="utf-8")
    assert main([str(tmp_path), "--confirmed", str(confirmed)]) == 1
    assert "invariant 5" in capsys.readouterr().out
