"""Regression for ISSUE-005: no text file in the repo may start with a UTF-8 byte-order mark.

Windows PowerShell 5.1 `Set-Content -Encoding utf8` writes a BOM. TOML parsers reject it
("Invalid statement at line 1") and shell/YAML tools mis-read it. Use the Edit/Write tools or
`[System.IO.File]::WriteAllText(..., UTF8Encoding($false))` for scripted edits.
"""
import pytest

from tests.conftest import ROOT, tracked_and_new_files

BOM = b"\xef\xbb\xbf"
TEXT_SUFFIXES = {".py", ".md", ".toml", ".yml", ".yaml", ".json", ".txt", ".cfg", ".ini", ""}


@pytest.mark.regression
def test_no_text_file_starts_with_a_bom():
    offenders = []
    for path in tracked_and_new_files():
        if path.suffix.lower() in TEXT_SUFFIXES and path.read_bytes().startswith(BOM):
            offenders.append(path.relative_to(ROOT).as_posix())
    assert not offenders, "files with a UTF-8 BOM: " + ", ".join(offenders)
