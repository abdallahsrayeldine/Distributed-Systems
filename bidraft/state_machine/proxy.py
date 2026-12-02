"""Bid acceptance and proxy-bid pricing (docs/CONTRACTS.md 3.2).

Flow: ``AuctionState._apply_bid`` validates the entry and the auction status, then asks
``evaluate_bid`` what the bid would do. This module is pure: it reads an ``Auction`` and returns
either a ``Rejection`` or a ``BidDecision``; ``state.py`` applies the decision. Keeping the maths
here makes the pricing rules table-testable without building log entries.

Notation (as in the contract): ``V`` = bid value, ``u`` = bidder, ``L`` = current leader,
``M = max[L]``, ``inc`` = increment.
"""
from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

from bidraft.state_machine import results
from bidraft.state_machine.model import KIND_BID, Auction


@dataclass(frozen=True)
class Rejection:
    """A bid that must be refused: error ``code`` plus the data to return to the client."""

    code: str
    data: dict[str, Any] = field(default_factory=dict)


@dataclass(frozen=True)
class BidDecision:
    """What an accepted bid does: the new leader, visible price and bidder's standing amount."""

    leader: str
    price: int
    standing: int  # new max[u] = max(old max[u], V)


def min_next_bid(auction: Auction) -> int:
    """Smallest acceptable bid from a user other than the leader (3.2, last rule).

    Before the first bid that is ``start_price``; afterwards ``price + increment``.
    """
    if auction.leader is None:
        return auction.start_price
    return auction.price + auction.increment


def evaluate_bid(auction: Auction, user: str, kind: str, value: int) -> BidDecision | Rejection:
    """Decide the effect of ``kind`` bid ``value`` by ``user`` on an open auction.

    Pure: nothing is mutated. Status, deadline and seller checks happen before this call.
    """
    leader = auction.leader

    # First bid: only the reserve price matters. A proxy bid reveals nothing: the visible price
    # stays at the reserve until someone competes, a manual bid pays what it says.
    if leader is None:
        if value < auction.start_price:
            return Rejection(
                results.BID_TOO_LOW,
                {"price": auction.price, "min_bid": auction.start_price},
            )
        price = value if kind == KIND_BID else auction.start_price
        return BidDecision(leader=user, price=price, standing=value)

    leader_max = auction.max[leader]

    # The leader re-bidding: may only raise their own ceiling; the price does not move because
    # nobody else's standing amount changed.
    if user == leader:
        if value <= leader_max:
            return Rejection(results.NOT_HIGHER, {"price": auction.price})
        return BidDecision(leader=leader, price=auction.price, standing=value)

    min_bid = auction.price + auction.increment
    if value < min_bid:
        return Rejection(results.BID_TOO_LOW, {"price": auction.price, "min_bid": min_bid})

    standing = max(auction.max.get(user, 0), value)
    if value > leader_max:
        # Overtaken: manual bids pay what they offer; proxy bids pay one increment over the old
        # leader's maximum but never more than their own maximum.
        price = value if kind == KIND_BID else min(value, leader_max + auction.increment)
        return BidDecision(leader=user, price=price, standing=standing)
    if value == leader_max:
        # Tie: the earlier bidder keeps the lead and the price rises to the shared maximum.
        return BidDecision(leader=leader, price=leader_max, standing=standing)
    # Outbid by proxy: the leader stays, price = second-highest maximum + increment, capped at
    # the leader's maximum so the winner never pays more than they agreed to.
    return BidDecision(
        leader=leader, price=min(leader_max, value + auction.increment), standing=standing
    )
