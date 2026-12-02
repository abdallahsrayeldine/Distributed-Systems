"""Auction state machine package: deterministic ``apply(entry) -> Result`` (CONTRACTS.md 3).

Re-exports the public API so other components write ``from bidraft.state_machine import
AuctionState, Result``. Raft and the gateway never import the submodules directly.
"""
from bidraft.state_machine.results import Result
from bidraft.state_machine.state import AuctionState

__all__ = ["AuctionState", "Result"]
