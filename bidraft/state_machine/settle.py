"""Candidate ordering and settlement pricing (docs/CONTRACTS.md 3.4, 3.5; decisions D09, D15).

Flow: at CLOSE ``state.py`` calls ``build_candidates`` to fix, once and for all, who is asked to
pay and in what order. Each SETTLE then calls ``settlement_price`` / ``expected_payment_id`` for
the current attempt and ``transfer`` to move credits. Pure helpers: money only moves between two
accounts here, never into or out of existence, which is the conservation invariant.
"""
from __future__ import annotations

from bidraft.state_machine.model import Auction


def build_candidates(auction: Auction) -> list[str]:
    """Bidders in the order they are asked to pay.

    The leader is always first (so candidate 0 pays the visible price, 3.4). The rest follow by
    highest standing amount descending, ties by earliest first bid (log index), which is
    deterministic because ``first_bid`` holds log indexes.
    """
    leader = auction.leader
    rest = sorted(
        (u for u in auction.max if u != leader),
        key=lambda u: (-auction.max[u], auction.first_bid[u]),
    )
    return ([leader] if leader is not None else []) + rest


def expected_payment_id(auction_id: str, attempt: int) -> str:
    """Payment id the leader must use for this attempt (``pay-<auction_id>-<attempt>``)."""
    return f"pay-{auction_id}-{attempt}"


def settlement_price(auction: Auction, attempt: int) -> int:
    """Credits charged at ``attempt``: the visible price for the leader (attempt 0), otherwise
    the fallback candidate's own highest standing amount (D09)."""
    if attempt == 0:
        return auction.price
    return auction.max[auction.candidates[attempt]]


def transfer(balances: dict[str, int], payer: str, seller: str, amount: int) -> bool:
    """Move ``amount`` from payer to seller if the payer can afford it; return whether it moved."""
    if balances.get(payer, 0) < amount:
        return False
    balances[payer] = balances.get(payer, 0) - amount
    balances[seller] = balances.get(seller, 0) + amount
    return True
