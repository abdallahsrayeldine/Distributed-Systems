"""The demo steps (plan Section 8) as assertions against a running cluster.

Flow: `run_steps(env)` runs each step in order, prints what it does, records pass/fail and the
time, and runs the invariant checker after every step that injects a failure. A step raises
`AssertionError` with a plain message when what the audience should see did not happen. The
presenter's script (docs/DEMO_SCRIPT.md) follows the same order and says what to show and what to
do if a step fails.
"""
from __future__ import annotations

import asyncio
import time
from collections.abc import Awaitable, Callable
from typing import Any

from bidraft.demo.env import DemoEnv, StepResult

Step = Callable[[DemoEnv], Awaitable[None]]


# ---------------------------------------------------------------- helpers

async def status(env: DemoEnv, node: str) -> dict[str, Any] | None:
    """STATUS data of a node, or None if it does not answer."""
    try:
        reply = await env.client("ops").read("STATUS", node=node)
    except ConnectionError:
        return None
    data = reply.get("data")
    return data if reply.get("ok") and isinstance(data, dict) else None


async def wait_until(cond: Callable[[], Awaitable[Any]], timeout_s: float, what: str) -> Any:
    """Poll `cond` until it returns something truthy; fail with `what` after the timeout."""
    end = time.monotonic() + timeout_s
    while time.monotonic() < end:
        value = await cond()
        if value:
            return value
        await asyncio.sleep(0.25)
    raise AssertionError("timed out after %.0f s waiting for %s" % (timeout_s, what))


async def ready_leader(env: DemoEnv, among: list[str] | None = None) -> str | None:
    """Id of the node that reports itself the ready leader, if any."""
    for node in among or env.voters:
        st = await status(env, node)
        if st and st["role"] == "LEADER" and st["ready"]:
            return node
    return None


async def wait_leader(env: DemoEnv, among: list[str] | None = None,
                      timeout_s: float = 30.0) -> str:
    """Wait for a ready leader among `among` (default: all voters)."""
    async def cond() -> str | None:
        return await ready_leader(env, among)
    return str(await wait_until(cond, timeout_s, "a ready leader"))


async def auction_view(env: DemoEnv, aid: str) -> dict[str, Any]:
    """Public view of an auction from any voter that answers."""
    reply = await env.client("viewer").read("QUERY", what="auction", auction_id=aid)
    view = reply["data"]["auction"]
    assert view is not None, "auction %s is unknown" % aid
    return dict(view)


async def balance(env: DemoEnv, user: str) -> int:
    """Credits of `user` according to any voter that answers."""
    reply = await env.client("viewer").read("QUERY", what="balance", user=user)
    return int(reply["data"]["balance"])


async def create(env: DemoEnv, seller: str, item: str, duration_s: float,
                 start_price: int = 10) -> str:
    """Create an auction and return its id."""
    r = await env.client(seller).write("CREATE_AUCTION", seller=seller, item=item,
                                       start_price=start_price,
                                       duration_ms=int(duration_s * 1000))
    assert r["ok"], "could not create the auction: %r" % (r,)
    return str(r["data"]["auction_id"])


async def bid(env: DemoEnv, user: str, aid: str, **how: Any) -> dict[str, Any]:
    """Place a bid: `amount=` for a fixed bid, `max=` for automatic bidding."""
    return await env.client(user).write("PLACE_BID", auction_id=aid, user=user, **how)


async def wait_settled(env: DemoEnv, aid: str, extra_s: float = 40.0) -> dict[str, Any]:
    """Wait until the auction is settled (or unsold) and return its view."""
    async def cond() -> dict[str, Any] | None:
        try:
            view = await auction_view(env, aid)
        except ConnectionError:
            return None
        return view if view["status"] in ("settled", "unsold") else None
    return dict(await wait_until(cond, env.auction_s + env.snipe_s + extra_s,
                                 "auction %s to settle" % aid))


async def converged(env: DemoEnv, nodes: list[str] | None = None) -> bool:
    """True when the given nodes report the same applied index and digest."""
    sts = [await status(env, n) for n in (nodes or env.voters)]
    return all(sts) and len({(s["applied"], s["digest"]) for s in sts if s}) == 1


async def wait_converged(env: DemoEnv, nodes: list[str] | None = None,
                         timeout_s: float = 30.0) -> None:
    """Wait until the nodes agree on what they applied."""
    async def cond() -> bool:
        return await converged(env, nodes)
    await wait_until(cond, timeout_s, "the nodes to apply the same entries")


async def kill_node(env: DemoEnv, node: str) -> None:
    """Hard-kill a node and remember it, so the run can start it again if a step fails."""
    env.down.add(node)
    await env.kill(node)


async def spawn_node(env: DemoEnv, node: str) -> None:
    """Start a node and forget that it was down."""
    await env.spawn(node)
    env.down.discard(node)


def fresh_user(env: DemoEnv, base: str) -> str:
    """`base` plus a tag that is the same within one run and different between runs (ISSUE-411)."""
    if "tag" not in env.ctx:
        env.ctx["tag"] = int(time.time() * 1000) % 1_000_000_000
    return "%s%d" % (base, env.ctx["tag"])


def started_edges(statuses: list[dict[str, Any] | None]) -> set[tuple[int, str]]:
    """(time, edge id) of every successful autoscaler start that the given STATUS replies list."""
    found: set[tuple[int, str]] = set()
    for st in statuses:
        for item in ((st or {}).get("autoscale") or {}).get("recent", []):
            if item.get("action") == "start" and item.get("ok"):
                found.add((int(item.get("ts", 0)), str(item.get("edge"))))
    return found


async def restore(env: DemoEnv) -> None:
    """Undo what the steps injected: start killed nodes, start the name server, heal faults.

    Best effort and idempotent: a failure here is reported, never raised (the run's result is
    already decided).
    """
    for node in sorted(env.down):
        try:
            await spawn_node(env, node)
            if env.ctx.get("killed") == node:
                del env.ctx["killed"]                # the restart step must not do it again
            env.say("    restored: started %s again" % node)
        except Exception as exc:
            env.say("    could not restore %s: %r" % (node, exc))
    if env.ns_down and env.start_ns is not None:
        try:
            await env.start_ns()
            env.ns_down = False
            env.say("    restored: started the name server again")
        except Exception as exc:
            env.say("    could not restore the name server: %r" % (exc,))
    for node in sorted(env.faulted):
        try:
            await env.client("restore").read("FAULT", node=node, action="heal")
            env.faulted.discard(node)
            env.say("    restored: healed the faults of %s" % node)
        except Exception as exc:
            env.say("    could not heal %s: %r" % (node, exc))


async def checker_ok(env: DemoEnv) -> None:
    """Run the invariant checker and fail with its violations."""
    problems = await env.check()
    assert not problems, "invariant checker failed:\n" + problems
    env.say("    checker: all invariants hold")


# ---------------------------------------------------------------- steps

async def step_cluster_ready(env: DemoEnv) -> None:
    """Three servers started, registered, elected a leader and are ready."""
    leader = await wait_leader(env)
    sts = {n: await status(env, n) for n in env.voters}
    assert all(sts.values()), "a voter does not answer: %s" % sts
    assert all(s and s["ready"] for s in sts.values()), "a voter is not ready"
    assert len({s["term"] for s in sts.values() if s}) == 1, "the voters disagree on the term"
    env.say("    leader %s, term %s, voters ready: %s" % (
        leader, (sts[leader] or {}).get("term", "?"), ", ".join(env.voters)))
    for user in ("alice", "bob", "carol", "dave"):
        r = await env.client(user).write("DEPOSIT", user=user, amount=1000)
        assert r["ok"], "deposit failed: %r" % (r,)


async def step_create_and_bid(env: DemoEnv) -> None:
    """Create an auction, bid, outbid, and see a too-low bid refused."""
    # a buyer that exists only in this run: auctions left over from an earlier run on the same
    # cluster may still settle while this one runs and must not disturb the payment check
    tag = int(time.time() * 1000) % 1_000_000_000
    buyer, seller = "bob%d" % tag, "lena%d" % tag
    assert (await env.client(buyer).write("DEPOSIT", user=buyer, amount=100))["ok"]
    env.ctx["buyer"], env.ctx["seller"] = buyer, seller
    aid = await create(env, seller, "demo lamp", env.auction_s)
    env.ctx["lamp"] = aid
    env.ctx["lamp_balances"] = {u: await balance(env, u) for u in (seller, buyer)}
    r1 = await bid(env, "alice", aid, amount=12)
    assert r1["ok"] and r1["data"]["leader"] == "alice", r1
    r2 = await bid(env, buyer, aid, amount=15)
    assert r2["ok"] and r2["data"]["leader"] == buyer and r2["data"]["price"] == 15, r2
    low = await bid(env, "alice", aid, amount=14)
    assert not low["ok"] and low["code"] == "BID_TOO_LOW", low
    env.ctx["lamp_price"] = 15
    env.say("    %s: alice 12, %s 15 leads, alice 14 refused (%s)" % (aid, buyer, low["code"]))


async def step_proxy_bidding(env: DemoEnv) -> None:
    """Automatic bidding to a secret maximum."""
    aid = await create(env, "sally", "proxy vase", env.auction_s)
    r1 = await bid(env, "alice", aid, max=40)
    assert r1["ok"] and r1["data"]["price"] == 10, r1
    r2 = await bid(env, "bob", aid, amount=20)
    assert r2["ok"] and r2["data"]["leader"] == "alice" and r2["data"]["price"] == 21, r2
    view = await auction_view(env, aid)
    hidden = [b for b in view["bids"] if b["kind"] == "MAX_BID"]
    assert hidden and all(b["value"] is None for b in hidden), "the maximum must stay hidden"
    env.say("    alice's maximum 40 outbids bob's 20 at price 21; the maximum is not shown")


async def step_live_feed(env: DemoEnv) -> None:
    """Every server pushes the same committed events to its watchers."""
    aid = await create(env, "sally", "feed clock", env.auction_s)
    seen: dict[str, list[tuple[int, int, str]]] = {n: [] for n in env.voters}

    async def watch(node: str) -> None:
        async for msg in env.client("w-" + node).watch(aid, node, since=0):
            seen[node].append((int(msg["index"]), int(msg.get("seq", 0)),
                               str(msg["event"].get("type"))))

    tasks = [asyncio.ensure_future(watch(n)) for n in env.voters]
    try:
        await asyncio.sleep(1.0)
        r = await bid(env, "carol", aid, amount=12)
        assert r["ok"], r

        async def all_saw_bid() -> bool:
            return all(any(t == "BID" for _i, _s, t in v) for v in seen.values())
        await wait_until(all_saw_bid, 10, "every server to deliver the BID event")
    finally:
        for t in tasks:
            t.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
    streams = {tuple(v) for v in seen.values()}
    assert len(streams) == 1, "servers delivered different events: %s" % seen
    env.say("    %d servers delivered the same %d events in the same order" % (
        len(env.voters), len(next(iter(streams)))))


async def step_simultaneous_bids(env: DemoEnv) -> None:
    """Two equal bids at once: the log order decides, exactly one wins."""
    aid = await create(env, "sally", "race bike", env.auction_s)
    a, b = await asyncio.gather(bid(env, "carol", aid, amount=20),
                                bid(env, "dave", aid, amount=20))
    wins = [r for r in (a, b) if r["ok"]]
    assert len(wins) == 1, "expected exactly one winner of the race, got %r and %r" % (a, b)
    loser = b if a["ok"] else a
    assert loser["code"] == "BID_TOO_LOW", loser
    winner = "carol" if a["ok"] else "dave"
    view = await auction_view(env, aid)
    assert view["leader"] == winner and view["price"] == 20, view
    await wait_converged(env)
    env.say("    both bid 20 at once: %s won, the other was refused (%s)" % (
        winner, loser["code"]))


async def step_anti_sniping(env: DemoEnv) -> None:
    """A bid inside the last window pushes the deadline out."""
    aid = await create(env, "sally", "snipe watch", env.snipe_s + env.margin_s)
    await asyncio.sleep(env.margin_s + 1.0)             # now less than the window remains
    before = (await auction_view(env, aid))["deadline"]
    r = await bid(env, "alice", aid, amount=12)
    assert r["ok"], r
    after = (await auction_view(env, aid))["deadline"]
    assert after > before, "the deadline did not move (%s -> %s)" % (before, after)
    env.say("    deadline moved by %.1f s because the bid came in the last %.0f s" % (
        (after - before) / 1000, env.snipe_s))


async def step_close_and_pay(env: DemoEnv) -> None:
    """The first auction closes by itself and the winner pays exactly once."""
    aid = env.ctx["lamp"]
    before = env.ctx["lamp_balances"]
    view = await wait_settled(env, aid)
    assert view["status"] == "settled", view
    price = int(view["outcome"]["price"])
    buyer = env.ctx["buyer"]
    assert view["outcome"]["winner"] == buyer and price == env.ctx["lamp_price"], view
    await wait_converged(env)
    assert await balance(env, buyer) == before[buyer] - price, "the buyer was not charged once"
    seller = env.ctx["seller"]
    assert await balance(env, seller) == before[seller] + price, "the seller was not paid once"
    env.say("    %s wins at %d, pays once; the seller receives %d" % (buyer, price, price))


async def step_leader_killed(env: DemoEnv) -> None:
    """Kill the leader before the deadline: a new leader closes and settles."""
    seller = fresh_user(env, "kurt")
    seller_before = await balance(env, seller)
    aid = await create(env, seller, "failover guitar", env.auction_s)
    assert (await bid(env, "alice", aid, amount=30))["ok"]
    old = await wait_leader(env)
    env.say("    killing leader %s (SIGKILL)" % old)
    await kill_node(env, old)
    env.ctx["killed"] = old
    survivors = [n for n in env.voters if n != old]
    new = await wait_leader(env, survivors)
    assert new != old
    r = await bid(env, "bob", aid, amount=35)
    assert r["ok"], "a bid after the failover was refused: %r" % (r,)
    view = await wait_settled(env, aid)
    assert view["status"] == "settled" and view["outcome"]["winner"] == "bob", view
    price = int(view["outcome"]["price"])
    await wait_converged(env, survivors)
    assert await balance(env, seller) == seller_before + price, "paid not exactly once"
    env.say("    %s took over, bob won at %d, settled once" % (new, price))
    await checker_ok(env)


async def step_restart_server(env: DemoEnv) -> None:
    """Start the killed server again: it catches up and agrees."""
    node = env.ctx["killed"]
    await spawn_node(env, node)
    await wait_converged(env, timeout_s=60)
    env.say("    %s is back and applied the same entries as the others" % node)
    await checker_ok(env)


async def step_partition(env: DemoEnv) -> None:
    """Cut the leader off: the majority elects a new one; the old one refuses bids."""
    old = await wait_leader(env)
    others = [n for n in env.voters if n != old]
    old_term = (await status(env, old) or {})["term"]
    env.say("    cutting leader %s off from %s" % (old, ", ".join(others)))
    ops = env.client("ops")
    env.faulted.add(old)
    reply = await ops.read("FAULT", node=old, action="partition", targets=others)
    assert reply.get("ok"), reply
    try:
        new = await wait_leader(env, others)
        assert new != old
        refused = True
        try:
            r = await env.client("probe").read("DEPOSIT", node=old, user="alice", amount=1)
            refused = r.get("type") == "NOT_LEADER" or not r.get("ok")
        except ConnectionError:
            refused = True
        assert refused, "the cut-off leader accepted a write"
        aid = await create(env, "sally", "partition chair", env.auction_s)
        r = await bid(env, "dave", aid, amount=12)
        assert r["ok"], "the majority side must keep accepting bids: %r" % (r,)
        env.say("    new leader %s (term > %s); %s refuses writes" % (new, old_term, old))
    finally:
        await ops.read("FAULT", node=old, action="heal")
        env.faulted.discard(old)
    await wait_converged(env, timeout_s=60)
    await checker_ok(env)


async def step_name_server_down(env: DemoEnv) -> None:
    """Stop the name server: bidding continues; start it again."""
    assert env.stop_ns is not None and env.start_ns is not None, "no name server hooks"
    aid = await create(env, "sally", "ns table", env.auction_s)
    env.ns_down = True
    await env.stop_ns()
    env.say("    name server stopped")
    try:
        r = await bid(env, "alice", aid, amount=12)
        assert r["ok"], "bidding must not depend on the name server: %r" % (r,)
        r = await bid(env, "bob", aid, amount=13)
        assert r["ok"], r
    finally:
        await env.start_ns()
        env.ns_down = False
    env.say("    bids 12 and 13 were accepted without it; name server started again")
    await wait_converged(env)
    await checker_ok(env)


async def step_edge_scaling(env: DemoEnv) -> None:
    """Many watchers on one server make the leader start edge nodes."""
    assert env.autoscale, "the cluster was not started with the demo autoscaler thresholds"
    aid = await create(env, "sally", "scale piano", env.auction_s)
    node = env.voters[0]
    before = started_edges([await status(env, v) for v in env.voters])
    addr = env.cluster.resolve(node)
    assert addr is not None
    writers: list[asyncio.StreamWriter] = []
    drains: list[asyncio.Task[None]] = []
    try:
        for i in range(10):
            reader, writer = await asyncio.open_connection(*addr)
            writer.write((('{"type":"SUBSCRIBE","from":"scale-%d","req_id":"s%d",'
                           '"auction_id":"%s","since":0}\n') % (i, i, aid)).encode())
            await writer.drain()
            writers.append(writer)

            async def drain(r: asyncio.StreamReader = reader) -> None:
                while await r.readline():
                    pass
            drains.append(asyncio.ensure_future(drain()))

        async def edge_started() -> str | None:
            # only a start that is new since before the load counts (the log keeps old ones)
            new = started_edges([await status(env, v) for v in env.voters]) - before
            return str(sorted(new)[-1][1]) if new else None
        edge = await wait_until(edge_started, 90, "the leader to start an edge node")
        env.say("    load on %s made the leader start edge node %s" % (node, edge))
    finally:
        for w in writers:
            w.close()
        for task in drains:
            task.cancel()
        await asyncio.gather(*drains, return_exceptions=True)


async def step_quorum(env: DemoEnv) -> None:
    """With N voters a majority is enough; one fewer than a majority stops all writes."""
    n = len(env.voters)
    majority = n // 2 + 1
    can_lose = n - majority
    aid = await create(env, "quorum-seller", "quorum desk", env.auction_s)
    leader = await wait_leader(env)
    victims = [v for v in env.voters if v != leader][:can_lose]
    for v in victims:
        await kill_node(env, v)
    env.say("    %d of %d voters: killed %s, a majority of %d remains" % (
        n, n, ", ".join(victims), majority))
    alive = [v for v in env.voters if v not in victims]
    await wait_leader(env, alive)
    r = await bid(env, "alice", aid, amount=12)
    assert r["ok"], "a majority is alive, the bid must be accepted: %r" % (r,)
    extra = next(v for v in alive if v != leader)
    await kill_node(env, extra)
    env.say("    killed %s as well: no majority is left" % extra)
    stuck = await env.client("bob", [v for v in alive if v != extra]).write(
        "PLACE_BID", deadline_s=6.0, auction_id=aid, user="bob", amount=20)
    assert not stuck["ok"], "without a majority nothing may be committed: %r" % (stuck,)
    await spawn_node(env, extra)
    # the refused bid may still be committed now (it reached the leader's log): that is correct
    # Raft behaviour, so the new bid is higher and only its acceptance is checked
    r = await bid(env, "carol", aid, amount=25)
    assert r["ok"], "a bid must be accepted again once a majority is back: %r" % (r,)
    for v in victims:
        await spawn_node(env, v)
    await wait_converged(env, timeout_s=90)
    env.say("    majority back: bids accepted again; every voter caught up")
    await checker_ok(env)


STEPS: list[tuple[str, str, Step]] = [
    ("ready", "The servers start, elect a leader and become ready", step_cluster_ready),
    ("bid", "Create an auction, bid, outbid, refuse a low bid", step_create_and_bid),
    ("proxy", "Automatic bidding to a secret maximum", step_proxy_bidding),
    ("feed", "Live feed from every server", step_live_feed),
    ("race", "Two simultaneous bids", step_simultaneous_bids),
    ("snipe", "Anti-sniping extends the deadline", step_anti_sniping),
    ("close", "Close and pay exactly once", step_close_and_pay),
    ("kill", "Kill the leader before the deadline", step_leader_killed),
    ("restart", "Restart the killed server", step_restart_server),
    ("partition", "Partition the leader (fault layer)", step_partition),
    ("nsdown", "Stop the name server, bidding continues", step_name_server_down),
    ("quorum", "Lose voters up to the majority limit and beyond", step_quorum),
    ("edges", "Load makes the autoscaler add edge nodes", step_edge_scaling),
]


async def run_steps(env: DemoEnv, names: list[str] | None = None,
                    keep_going: bool = False) -> list[StepResult]:
    """Run the chosen steps (default: all that the cluster supports) and report each."""
    results: list[StepResult] = []
    for name, title, fn in STEPS:
        if names is not None and name not in names:
            continue
        if names is None and (name == "edges" and not env.autoscale or name == "quorum"):
            continue                         # opt-in steps: `--steps quorum`, `--steps edges`
        if name == "nsdown" and env.stop_ns is None:
            env.say("SKIP %s: no name server hooks" % title)
            continue
        env.say("STEP %s: %s" % (name, title))
        started = time.monotonic()
        try:
            await fn(env)
            results.append(StepResult(name, True, time.monotonic() - started))
        except (AssertionError, ConnectionError, KeyError, asyncio.TimeoutError) as exc:
            detail = "%s: %s" % (type(exc).__name__, exc)
            env.say("    FAILED %s" % detail)
            results.append(StepResult(name, False, time.monotonic() - started, detail))
            await restore(env)               # a failed step may have left things broken
            if not keep_going:
                break
    await restore(env)                       # nodes the last steps left down, faults, name server
    await env.close()
    return results
