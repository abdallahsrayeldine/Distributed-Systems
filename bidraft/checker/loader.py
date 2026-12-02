"""Load a finished run from disk for the checker.

Role: turns `<data_dir>/<node>/log.jsonl` (the Raft log, one LogEntry JSON per line) and
`<data_dir>/<node>/events.jsonl` (structured node log; `commit` events carry `index`) into the
plain structures `checks.check` expects. A torn last line (node killed mid-write) is ignored,
exactly as Raft's FileStorage does on restart.
"""
import json
from pathlib import Path
from typing import Any

from bidraft.entries import LogEntry


def read_jsonl(path: Path) -> list[dict[str, Any]]:
    """Read a JSON-lines file, skipping blank lines and a torn (unparseable) last line."""
    if not path.exists():
        return []
    rows: list[dict[str, Any]] = []
    lines = path.read_text(encoding="utf-8").splitlines()
    for number, line in enumerate(lines):
        if not line.strip():
            continue
        try:
            rows.append(json.loads(line))
        except json.JSONDecodeError:
            if number == len(lines) - 1:
                break  # torn final line: expected after a crash
            raise
    return rows


def load_run(data_dir: Path) -> tuple[dict[str, list[LogEntry]], dict[str, int]]:
    """Return (logs, commit) for every node directory under `data_dir` that has a log."""
    logs: dict[str, list[LogEntry]] = {}
    commit: dict[str, int] = {}
    for node_dir in sorted(p for p in data_dir.iterdir() if p.is_dir()):
        log_file = node_dir / "log.jsonl"
        if not log_file.exists():
            continue
        logs[node_dir.name] = [LogEntry.from_dict(row) for row in read_jsonl(log_file)]
        indexes = [int(e["index"]) for e in read_jsonl(node_dir / "events.jsonl")
                   if e.get("event") == "commit" and "index" in e]
        commit[node_dir.name] = max(indexes, default=0)
    return logs, commit


def load_confirmed(path: Path) -> list[dict[str, Any]]:
    """Bids a client saw confirmed, one `{"req_id","index"}` JSON object per line."""
    return read_jsonl(path)
