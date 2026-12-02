"""Guard: no credentials or private keys in the repository.

Why: the repo is shared with the teachers and the svm credentials stay with the user.
This is a coarse pattern scan, not a replacement for care.
"""
import re

from tests.conftest import ROOT, tracked_and_new_files

PATTERNS = [
    re.compile(r"-----BEGIN [A-Z ]*PRIVATE KEY-----"),
    re.compile(r"gh[pousr]_[A-Za-z0-9]{30,}"),
    re.compile(r"(?i)\b(password|passwd|secret|token)\s*[:=]\s*['\"][^'\"\s]{6,}['\"]"),
]
SELF = "tests/hygiene/test_no_secrets.py"


def test_no_secrets_in_tree():
    hits = []
    for path in tracked_and_new_files():
        rel = path.relative_to(ROOT).as_posix()
        if rel == SELF or path.suffix in {".png", ".jpg", ".pdf"}:
            continue
        try:
            text = path.read_text(encoding="utf-8")
        except UnicodeDecodeError:
            continue
        for pattern in PATTERNS:
            if pattern.search(text):
                hits.append(f"{rel} matches {pattern.pattern[:30]}")
    assert not hits, "possible secrets: " + "; ".join(hits)
