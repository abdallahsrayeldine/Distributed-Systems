"""Regression for ISSUE-302: FAULT delay_to must reject absurdly large ms / jitter_ms.

A 400-digit `ms` was accepted (ok=true) and then made every `on_send` to that destination
raise OverflowError at `total_ms / 1000.0`, which propagates out of `PeerClient.send`. Large
finite values would also block the destination queue head for ever. Flow: FAULT message ->
`FaultLayer.handle` -> `apply_rule` -> `on_send` -> `PeerClient._enqueue`.
"""
from __future__ import annotations

import random

import pytest

from bidraft.faults.layer import FaultLayer


@pytest.mark.regression
@pytest.mark.parametrize("field", ["ms", "jitter_ms"])
@pytest.mark.parametrize("value", [10**400, 10**9])
def test_huge_delay_is_rejected_and_state_unchanged(field: str, value: int):
    layer = FaultLayer("n1", rng=random.Random(1))
    msg = {"type": "FAULT", "action": "delay_to", "target": "n2", "ms": 0, "jitter_ms": 0}
    msg[field] = value
    reply = layer.handle(msg)
    assert reply["ok"] is False
    assert layer.describe()["delay_to"] == {}
    verdict = layer.on_send("n2", {"type": "X"})  # must not raise
    assert verdict == 0.0


@pytest.mark.regression
def test_reasonable_delay_is_still_accepted():
    layer = FaultLayer("n1", rng=random.Random(1))
    reply = layer.handle(
        {"type": "FAULT", "action": "delay_to", "target": "n2", "ms": 3000, "jitter_ms": 500}
    )
    assert reply["ok"] is True
    verdict = layer.on_send("n2", {"type": "X"})
    assert verdict is not None and 3.0 <= verdict <= 3.5
