"""ISSUE-421: the kill step checked the payment of a seller shared by every run.

Found by the independent review. The seller "kurt" was the same in every rehearsal (the same
mistake as ISSUE-411 for the close step), so a leftover auction of an earlier run settling during
this one changed the balance and failed the exact check.
"""
from __future__ import annotations

import asyncio
from types import SimpleNamespace
from typing import Any

import pytest

from bidraft.demo import steps
from bidraft.demo.env import DemoEnv

pytestmark = pytest.mark.regression


class Stop(Exception):
    """Ends the step after the seller was chosen."""


def seller_of_kill_step(monkeypatch: pytest.MonkeyPatch) -> str:
    sellers: list[str] = []

    async def fake_balance(_env: DemoEnv, user: str) -> int:
        sellers.append(user)
        return 0

    async def fake_create(_env: DemoEnv, seller: str, *_a: Any, **_k: Any) -> str:
        sellers.append(seller)
        raise Stop

    monkeypatch.setattr(steps, "balance", fake_balance)
    monkeypatch.setattr(steps, "create", fake_create)
    env = DemoEnv(cluster=SimpleNamespace(), voters=["n1"], kill=None, spawn=None,  # type: ignore[arg-type]
                  check=None, say=lambda _l: None)  # type: ignore[arg-type]
    with pytest.raises(Stop):
        asyncio.run(steps.step_leader_killed(env))
    assert len(set(sellers)) == 1, sellers
    return sellers[0]


def test_the_seller_is_not_a_fixed_name(monkeypatch: pytest.MonkeyPatch) -> None:
    seller = seller_of_kill_step(monkeypatch)
    assert seller != "kurt" and seller.startswith("kurt")
