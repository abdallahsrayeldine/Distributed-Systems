"""What the demo steps need from the outside: a cluster description plus operator hooks.

Role: the steps in `steps.py` talk to the cluster only through `UserClient` and these hooks, so
the same code runs on the three svm machines (hooks = launcher messages, checker over copied data)
and in the scenario tests (hooks = stopping and starting in-process nodes).
"""
from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from typing import Any

from bidraft.cli.client import UserClient
from bidraft.cli.cluster import Cluster

Hook = Callable[[], Awaitable[None]]
NodeHook = Callable[[str], Awaitable[None]]


@dataclass
class StepResult:
    """Outcome of one demo step."""

    name: str
    ok: bool
    seconds: float
    detail: str = ""


@dataclass
class DemoEnv:
    """Cluster plus timing and operator hooks for one demo run."""

    cluster: Cluster
    voters: list[str]
    kill: NodeHook                       # hard-kill a node process (like a crash)
    spawn: NodeHook                      # start a killed node again
    check: Callable[[], Awaitable[str]]  # run the invariant checker; "" when all invariants hold
    stop_ns: Hook | None = None          # stop / start the name server (None: not available)
    start_ns: Hook | None = None
    auction_s: float = 75.0              # length of a normal demo auction
    snipe_s: float = 60.0                # anti-sniping window of the nodes (V07)
    margin_s: float = 8.0                # how far past the start the anti-sniping bid is placed
    autoscale: bool = False              # the cluster runs with the demo autoscaler thresholds
    say: Callable[[str], None] = print
    ctx: dict[str, Any] = field(default_factory=dict)   # values handed from step to step
    down: set[str] = field(default_factory=set)         # nodes the steps killed and not restarted
    faulted: set[str] = field(default_factory=set)      # nodes with a fault rule installed
    ns_down: bool = False                               # the steps stopped the name server
    _clients: list[UserClient] = field(default_factory=list)

    def client(self, user: str, entry: list[str] | None = None) -> UserClient:
        """A client for `user`; closed by `close()`."""
        c = UserClient(user, self.cluster, entry or self.voters)
        self._clients.append(c)
        return c

    async def close(self) -> None:
        """Close every client made by `client()`."""
        await asyncio.gather(*(c.close() for c in self._clients), return_exceptions=True)
        self._clients.clear()
