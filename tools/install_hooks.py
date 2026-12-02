"""Install the local git pre-push hook that runs the fast test subset.

Role: developer tooling, run once with `make hooks`. It writes `.git/hooks/pre-push`,
which calls `make fast` so a red build is caught before it reaches GitHub.
Nothing here is imported by the nodes.
"""
import stat
from pathlib import Path

HOOK = """#!/bin/sh
# Installed by tools/install_hooks.py. Runs the fast test subset before every push.
echo "pre-push: running fast tests (make fast)"
make fast || { echo "pre-push: tests failed, push aborted"; exit 1; }
"""


def main() -> None:
    """Write the hook file and mark it executable."""
    hook = Path(__file__).resolve().parent.parent / ".git" / "hooks" / "pre-push"
    hook.write_text(HOOK, newline="\n")
    hook.chmod(hook.stat().st_mode | stat.S_IEXEC)
    print("installed", hook)


if __name__ == "__main__":
    main()
