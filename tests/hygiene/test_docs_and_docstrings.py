"""Guard: every Python file has a module docstring and every package folder has a README.

Why: the brief requires a self-explaining codebase. Enforcing it in CI stops documentation
from drifting away from the code.
"""
import ast
from pathlib import Path

from tests.conftest import ROOT, tracked_and_new_files

CODE_DIRS = ("bidraft", "tests", "tools")


def _python_files():
    return [
        p for p in tracked_and_new_files()
        if p.suffix == ".py" and p.relative_to(ROOT).parts[0] in CODE_DIRS
    ]


def test_every_python_file_has_a_module_docstring():
    missing = []
    for path in _python_files():
        tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
        if not ast.get_docstring(tree):
            missing.append(str(path.relative_to(ROOT)))
    assert not missing, "files without a module docstring: " + ", ".join(missing)


def test_every_component_package_has_a_readme():
    """Each sub-package of bidraft/ (raft/, naming/, ...) needs its own README.md."""
    missing = []
    for pkg_init in (ROOT / "bidraft").glob("*/__init__.py"):
        if not (pkg_init.parent / "README.md").exists():
            missing.append(str(pkg_init.parent.relative_to(ROOT)))
    assert not missing, "packages without README.md: " + ", ".join(missing)


def test_required_project_records_exist():
    required = [
        "README.md", "docs/DECISIONS.md", "docs/DEVIATIONS.md", "docs/ISSUES.md",
        "docs/JOURNAL.md", "docs/SPECS.md", "docs/REFERENCES.md",
    ]
    absent = [name for name in required if not Path(ROOT / name).exists()]
    assert not absent, "missing project records: " + ", ".join(absent)
