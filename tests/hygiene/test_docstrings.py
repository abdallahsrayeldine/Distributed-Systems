"""Guard: every Python file has a module docstring.

Why: the codebase explains itself; enforcing it in CI keeps it that way.
"""
import ast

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

