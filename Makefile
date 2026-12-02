# One-command operations. `make ci` mirrors .github/workflows/ci.yml.
# On Windows run these from Git Bash, or call the python commands directly.
PY ?= python

.PHONY: install test fast lint types hygiene scenarios ci hooks

install:
	$(PY) -m pip install -e ".[dev]"

# Everything except real-process and browser tests.
test:
	$(PY) -m pytest -m "not multiprocess and not ui"

# Fast subset used by the pre-push hook.
fast:
	$(PY) -m pytest -m "not scenario and not multiprocess and not ui" -x -q

lint:
	$(PY) -m ruff check .

types:
	$(PY) -m mypy

hygiene:
	$(PY) -m pytest tests/hygiene

scenarios:
	$(PY) -m pytest -m scenario || [ $$? -eq 5 ]  # 5 = no tests collected yet (ISSUE-003)

ci: lint types test
	$(PY) -m pytest -m multiprocess || [ $$? -eq 5 ]  # 5 = no tests collected yet (ISSUE-003)

# Install the pre-push hook (runs `make fast` before every push).
hooks:
	$(PY) tools/install_hooks.py   # same as: python tools/install_hooks.py
