"""The checker: verifies the safety invariants from the nodes' logs (plan Section 8).

Public names: `check` (pure), `Report`, `Violation`, and the file loaders. Command line:
`python -m bidraft.checker <data_dir> [--confirmed file.jsonl]`.
"""
from bidraft.checker.checks import Report, Violation, check
from bidraft.checker.loader import load_confirmed, load_run

__all__ = ["Report", "Violation", "check", "load_confirmed", "load_run"]
