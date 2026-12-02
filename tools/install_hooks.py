"""Install the local git pre-push hook that runs the fast test subset.

Role: developer tooling, run once with `python tools/install_hooks.py` (or `make hooks`).
It writes `.git/hooks/pre-push`, which runs pytest through the repo's own virtualenv
(falling back to python3/python) so a red build is caught before it reaches GitHub.
It deliberately does not call `make`: Git for Windows has no make (ISSUE-004).
Nothing here is imported by the nodes.
"""
import stat
from pathlib import Path

HOOK = """#!/bin/sh
# Installed by tools/install_hooks.py. Runs the fast test subset before every push.
root="$(git rev-parse --show-toplevel)"
if [ -x "$root/.venv/Scripts/python.exe" ]; then py="$root/.venv/Scripts/python.exe"
elif [ -x "$root/.venv/bin/python" ]; then py="$root/.venv/bin/python"
elif command -v python3 >/dev/null 2>&1; then py=python3
else py=python; fi
echo "pre-push: running fast tests"
"$py" -m pytest -m "not scenario and not multiprocess and not ui" -x -q || {
  echo "pre-push: tests failed, push aborted"; exit 1; }
"""


def main() -> None:
    """Write the hook file and mark it executable."""
    hook = Path(__file__).resolve().parent.parent / ".git" / "hooks" / "pre-push"
    hook.write_text(HOOK, newline="\n")
    hook.chmod(hook.stat().st_mode | stat.S_IEXEC)
    print("installed", hook)


if __name__ == "__main__":
    main()
