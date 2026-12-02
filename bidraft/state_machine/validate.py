"""Strict field extraction for entry payloads (docs/CONTRACTS.md 3.2, code ``INVALID``).

Flow: first step of every ``_apply_*`` handler in ``state.py``. Each getter returns the typed value
or ``None`` when the field is missing or of the wrong type, so a handler can reject with
``INVALID`` before touching any state (a rejected entry must never leave a half-applied change).
Booleans are refused as integers on purpose (``True`` is an ``int`` in Python) and floats are never
accepted, which keeps the canonical JSON free of numbers whose text form could differ.
"""
from __future__ import annotations

from typing import Any


def get_name(data: dict[str, Any], key: str) -> str | None:
    """Non-empty string field (user names, ids, item names), else None."""
    value = data.get(key)
    return value if isinstance(value, str) and value != "" else None


def get_int(data: dict[str, Any], key: str) -> int | None:
    """Real integer field (not bool, not float), else None."""
    value = data.get(key)
    return value if isinstance(value, int) and not isinstance(value, bool) else None


def get_pos_int(data: dict[str, Any], key: str) -> int | None:
    """Integer field greater than zero, else None."""
    value = get_int(data, key)
    return value if value is not None and value > 0 else None
