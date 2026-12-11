"""Browser tests of the dashboard against a live 3-node cluster.

Screenshots go to tests/ui/screenshots.

Covers the demo path in a real browser: two bidders and a seller, deposit, create, fixed and
automatic bids, rejection codes, the proxy-bidding message, the live update through the feed,
anti-sniping notice and final winner, the admin cards, topology, log tail, fault buttons,
the checker verdict, and killing and restarting a node (no-leader banner and recovery).
"""
from __future__ import annotations

import json
import re
import urllib.request
from collections.abc import Callable
from typing import Any

import pytest

from tests.scenarios.dashboard.stack import LiveStack
from tests.ui.conftest import shot
from tests.ui.text import without_times

pw = pytest.importorskip("playwright.sync_api")
expect = pw.expect

pytestmark = pytest.mark.ui

SLOW = 20000     # ms: generous timeout for things that wait for a poll or an election


def api(stack: LiveStack, path: str, body: dict[str, Any] | None = None) -> dict[str, Any]:
    """Call the dashboard API from the test (blocking is fine: the stack has its own thread)."""
    data = None if body is None else json.dumps(body).encode()
    req = urllib.request.Request(stack.url + path, data=data, method="POST" if data else "GET",
                                 headers={"Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=20) as resp:
            out = json.loads(resp.read())
    except urllib.error.HTTPError as err:
        out = json.loads(err.read())
    assert isinstance(out, dict)
    return out


def open_as(stack: LiveStack, pg: Any, user: str, path: str = "/") -> None:
    """Open the dashboard in `pg` and type the user name."""
    pg.goto(stack.url + path)
    pg.fill("#user-name", user)
    expect(pg.locator("#cluster-pill-text")).to_contain_text("Leader", timeout=SLOW)


def deposit(pg: Any, amount: int) -> None:
    """Deposit through the form and wait for the confirmation."""
    pg.fill("[data-testid=deposit-amount]", str(amount))
    pg.press("[data-testid=deposit-amount]", "Enter")          # keyboard-only submit
    expect(pg.locator("#deposit-result")).to_contain_text("Deposited %d cr" % amount, timeout=SLOW)


def create(pg: Any, item: str, price: int = 10, duration: str = "120") -> str:
    """Create an auction through the form and return its id."""
    pg.fill("[data-testid=create-item]", item)
    pg.fill("[data-testid=create-price]", str(price))
    pg.select_option("[data-testid=create-duration]", duration)
    pg.click("[data-testid=create-submit]")
    expect(pg.locator("#create-result")).to_contain_text("Listed as a", timeout=SLOW)
    match = re.search(r"Listed as (a\d+)", pg.inner_text("#create-result"))
    assert match, pg.inner_text("#create-result")
    return match.group(1)


def card(pg: Any, aid: str) -> Any:
    """Locator of one auction card."""
    return pg.locator('article[data-auction="%s"]' % aid)


def bid(pg: Any, aid: str, value: int, mode: str = "amount") -> Any:
    """Place a bid on a card and return the card's result locator."""
    c = card(pg, aid)
    expect(c).to_be_visible(timeout=SLOW)
    c.locator("input[value=%s]" % mode).check()
    c.locator("[data-testid=bid-input]").fill(str(value))
    c.locator("[data-testid=bid-submit]").click()
    return c.locator("[data-testid=bid-result]")


def test_page_loads_without_errors_and_shows_the_cluster(stack: LiveStack, page: Any) -> None:
    open_as(stack, page, "alice")
    expect(page.locator("[data-testid=live-indicator]")).to_have_attribute(
        "data-state", "open", timeout=SLOW)
    assert page.title().startswith("BidRaft")
    assert "n1" in page.inner_text("#cluster-pill") or "n2" in page.inner_text("#cluster-pill") \
        or "n3" in page.inner_text("#cluster-pill")
    shot(page, "01-user-view-empty")
    assert page.errors == []


def test_user_flow_deposit_create_bid_reject_proxy_and_live_update(
        stack: LiveStack, make_page: Callable[..., Any]) -> None:
    seller, bob, carol = make_page(), make_page(), make_page()
    open_as(stack, seller, "sam")
    open_as(stack, bob, "bob")
    open_as(stack, carol, "carol")

    deposit(bob, 100)
    expect(bob.locator("[data-testid=balance]")).to_contain_text("100", timeout=SLOW)
    aid = create(seller, "Brass desk lamp", price=10)
    for pg in (bob, carol):
        expect(card(pg, aid)).to_contain_text("Brass desk lamp", timeout=SLOW)
    expect(card(seller, aid).locator("[data-testid=countdown]")).to_contain_text(
        re.compile(r"0[01]:\d\d"))

    # the seller cannot bid; the form says so
    expect(card(seller, aid).locator("[data-testid=bid-input]")).to_be_disabled()

    # bob gives an automatic maximum of 40: he leads at the start price, the maximum stays hidden
    result = bid(bob, aid, 40, "max")
    expect(result).to_contain_text("You are leading at 10 cr", timeout=SLOW)
    expect(result).to_contain_text("40 cr stays hidden")
    expect(card(bob, aid)).to_contain_text("Your maximum")
    shot(bob, "02-proxy-bid-outcome")

    # the other watchers see it through the live feed without reloading
    expect(card(carol, aid).locator("[data-testid=price]")).to_have_text("10cr", timeout=SLOW)
    expect(carol.locator("#ticker-user")).to_contain_text("bob set an automatic bid", timeout=SLOW)
    # the maximum is never shown (times like 20:16:40 are removed first: ISSUE-429)
    assert "40" not in without_times(carol.inner_text("#ticker-user"))

    # a bid below the minimum is rejected with its code
    low = bid(carol, aid, 5)
    expect(low).to_contain_text("BID_TOO_LOW", timeout=SLOW)
    expect(low).to_contain_text("smallest bid you can place is 11 cr")
    shot(carol, "03-rejected-bid")

    # a higher fixed bid loses to the hidden maximum: proxy bidding raises the price by one step
    beaten = bid(carol, aid, 20)
    expect(beaten).to_contain_text("Outbid by an automatic bid", timeout=SLOW)
    expect(beaten).to_contain_text("bob leads at 21 cr")
    expect(card(bob, aid).locator("[data-testid=price]")).to_have_text("21cr", timeout=SLOW)
    expect(card(bob, aid)).to_contain_text("bob (you)")
    expect(card(seller, aid).locator(".bids li")).to_have_count(2)
    # the unspent part of bob's maximum is not shown to anybody else
    assert "40" not in card(carol, aid).inner_text()
    assert bob.errors == [] and carol.errors == [] and seller.errors == []


def test_anti_sniping_notice_and_final_winner(
        stack: LiveStack, make_page: Callable[..., Any]) -> None:
    buyer = make_page()
    open_as(stack, buyer, "dave")
    deposit(buyer, 200)
    # a 7 s auction made through the API (the form offers 30 s at the shortest)
    made = api(stack, "/api/write", {
        "type": "CREATE_AUCTION", "user": "erin", "item": "Last-minute clock",
        "start_price": 5, "duration_ms": 7000})
    assert made["ok"], made
    aid = made["data"]["auction_id"]
    expect(card(buyer, aid)).to_be_visible(timeout=SLOW)
    # wait until the countdown is inside the (shortened) anti-sniping window, then bid
    expect(card(buyer, aid).locator("[data-testid=countdown]")).to_have_text(
        re.compile(r"00:0[23]"), timeout=SLOW)
    result = bid(buyer, aid, 30, "max")
    expect(result).to_contain_text("You are leading", timeout=SLOW)
    expect(card(buyer, aid).locator("[data-testid=extended-notice]")).to_be_visible(timeout=SLOW)
    expect(buyer.locator("#ticker-user")).to_contain_text("extended", timeout=SLOW)
    shot(buyer, "04-anti-sniping-extended")
    # after the (extended) deadline the cluster closes and settles by itself
    outcome = card(buyer, aid).locator("[data-testid=outcome]")
    expect(outcome).to_contain_text("Sold to", timeout=30000)
    expect(outcome).to_contain_text("dave")
    expect(outcome).to_contain_text("5 cr")
    expect(card(buyer, aid)).to_contain_text("Sold")
    expect(buyer.locator("#balance-value")).to_have_text("195", timeout=SLOW)
    expect(buyer.locator("[data-testid=toast]").first).to_contain_text("You won", timeout=SLOW)
    shot(buyer, "05-sold")
    assert buyer.errors == []


def test_user_input_is_validated_and_rendered_as_text(stack: LiveStack, page: Any) -> None:
    open_as(stack, page, "mallory")
    page.fill("#user-name", "not valid!")
    expect(page.locator("#user-name")).to_have_attribute("aria-invalid", "true")
    page.fill("#user-name", "mallory")
    evil = '<img src=x onerror="window.__pwned=1"><b>bold</b>'
    aid = create(page, evil, price=3, duration="30")
    expect(card(page, aid).locator("h3")).to_have_text(evil, timeout=SLOW)    # shown literally
    assert page.evaluate("window.__pwned") is None
    assert page.locator("article h3 b").count() == 0
    page.fill("#user-name", "")
    page.fill("[data-testid=deposit-amount]", "10")
    page.click("[data-testid=deposit-submit]")
    expect(page.locator("#deposit-result")).to_contain_text("NO_USER")
    assert page.errors == []


def test_admin_view_cards_topology_log_tail_and_checker(stack: LiveStack, page: Any) -> None:
    api(stack, "/api/write", {"type": "DEPOSIT", "user": "zed", "amount": 7})
    open_as(stack, page, "ops", "/admin")
    cards = page.locator("[data-testid=node-card]")
    expect(cards).to_have_count(3, timeout=SLOW)
    leaders = page.locator("[data-testid=node-role]", has_text="LEADER")
    expect(leaders).to_have_count(1, timeout=SLOW)
    expect(page.locator("[data-testid=node-role]", has_text="FOLLOWER")).to_have_count(2)
    first = cards.first
    expect(first).to_contain_text("Commit / applied")
    expect(first).to_contain_text("Name server")
    expect(first).to_contain_text("ready")
    expect(page.locator("[data-testid=topology] svg g.node")).to_have_count(3)
    expect(page.locator("[data-testid=topology] line.repl")).to_have_count(2)
    expect(page.locator("[data-testid=metric-tiles]")).to_contain_text("Quorum")
    expect(page.locator("[data-testid=metric-tiles]")).to_contain_text("3/3")
    expect(page.locator("[data-testid=log-table] tbody tr").first).to_be_visible(timeout=SLOW)
    expect(page.locator("[data-testid=log-table]")).to_contain_text("DEPOSIT")
    verdict = page.locator("[data-testid=checker-verdict]")
    expect(verdict).to_contain_text("All invariants hold", timeout=SLOW)
    shot(page, "06-admin-view", full_page=True)
    page.click("#theme-toggle")
    expect(page.locator("html")).to_have_attribute("data-theme", "light")
    shot(page, "07-admin-view-light", full_page=True)
    assert page.errors == []


def test_fault_buttons_isolate_and_heal(stack: LiveStack, page: Any) -> None:
    open_as(stack, page, "ops", "/admin")
    expect(page.locator("[data-testid=node-card]")).to_have_count(3, timeout=SLOW)
    follower = page.locator("[data-testid=node-card]").filter(
        has=page.locator("[data-testid=node-role]", has_text="FOLLOWER")).first
    name = follower.get_attribute("data-node")
    follower.locator("[data-testid=btn-isolate]").click()
    expect(follower.locator("[data-testid=node-faults]")).to_contain_text("partition", timeout=SLOW)
    expect(page.locator("[data-testid=topology] line.cut").first).to_be_visible(timeout=SLOW)
    expect(page.locator(".msg", has_text="Isolated %s" % name)).to_be_visible()
    shot(page, "08-node-isolated", full_page=True)
    # the cluster still has a leader and a majority; the leader stops hearing from that follower
    leader_card = page.locator("[data-testid=node-card]").filter(
        has=page.locator("[data-testid=node-role]", has_text="LEADER")).first
    expect(leader_card.locator(".peer-chips .peer-chip.stale").first).to_be_visible(timeout=SLOW)
    follower.locator("[data-testid=btn-heal]").click()
    expect(follower.locator("[data-testid=node-faults]")).to_have_text("none", timeout=SLOW)
    expect(page.locator("[data-testid=topology] line.cut")).to_have_count(0, timeout=SLOW)
    # the generic form: delay messages to another node, then heal everything
    follower.get_by_text("Fault...").click()
    follower.locator("select").select_option("delay_to")
    follower.get_by_text("Apply fault").click()
    expect(follower.locator("[data-testid=node-faults]")).to_contain_text("delay", timeout=SLOW)
    page.click("[data-testid=heal-all]")
    expect(follower.locator("[data-testid=node-faults]")).to_have_text("none", timeout=SLOW)
    assert page.errors == []


def test_killing_the_leader_shows_the_banner_and_a_restart_brings_it_back(
        stack: LiveStack, page: Any) -> None:
    open_as(stack, page, "ops", "/admin")
    expect(page.locator("[data-testid=node-card]")).to_have_count(3, timeout=SLOW)
    leader_card = page.locator("[data-testid=node-card]").filter(
        has=page.locator("[data-testid=node-role]", has_text="LEADER")).first
    victim = leader_card.get_attribute("data-node")
    kill = leader_card.locator("[data-testid=btn-kill]")
    kill.click()
    expect(kill).to_contain_text("Confirm kill")        # two clicks: a kill needs confirming
    kill.click()
    victim_card = page.locator('[data-testid=node-card][data-node="%s"]' % victim)
    expect(victim_card.locator("[data-testid=node-role]")).to_have_text("DOWN", timeout=SLOW)
    expect(page.locator("[data-testid=banner-node-down], [data-testid=banner-no-leader]").first
           ).to_be_visible(timeout=SLOW)
    shot(page, "09-leader-killed", full_page=True)
    # the two remaining voters elect a new leader
    expect(page.locator("#cluster-pill-text")).to_contain_text("2/3 up", timeout=SLOW)
    leaders = page.locator("[data-testid=node-role]", has_text="LEADER")
    expect(leaders).to_have_count(1, timeout=SLOW)
    # restart the killed node through the launcher message path
    victim_card.locator("[data-testid=btn-start]").click()
    expect(page.locator("#cluster-pill-text")).to_contain_text("3/3 up", timeout=SLOW)
    expect(victim_card.locator("[data-testid=node-role]")).to_have_text("FOLLOWER", timeout=SLOW)
    assert ("SPAWN", victim) in (stack.launcher.log if stack.launcher else [])
    # and the checker still passes after the failover
    page.click("#checker-run")
    expect(page.locator("[data-testid=checker-verdict]")).to_contain_text(
        "All invariants hold", timeout=SLOW)
    # a log-tail request that raced with the kill is answered 502 (node unreachable): expected
    assert [e for e in page.errors if "502" not in e] == []


def test_layout_fits_a_phone_width(stack: LiveStack, make_page: Callable[..., Any]) -> None:
    phone = make_page(390, 844)
    open_as(stack, phone, "pat")
    phone.wait_for_timeout(500)
    assert phone.evaluate("document.documentElement.scrollWidth") <= 391
    shot(phone, "10-phone-width", full_page=True)
    phone.goto(stack.url + "/admin")
    phone.wait_for_timeout(800)
    assert phone.evaluate("document.documentElement.scrollWidth") <= 391
    shot(phone, "11-phone-admin", full_page=True)
