"""Nothing is bought, booked, paid, cancelled or sent on a page before the person confirmed that press."""

import asyncio
import json
import os
import time

import pytest

from tests.e2e.test_booking_goes_on_after_a_question import Booking

pytestmark = pytest.mark.skipif(os.environ.get("NULLION_RUN_E2E") != "1", reason="Docker E2E")

HANDLERS = """<script>
window.sent = [];
for (const name of ['click', 'pointerdown', 'mousedown', 'submit', 'keydown'])
  document.addEventListener(name, event => {
    if (name === 'keydown' && event.key !== 'Enter') return;
    if (name === 'submit') event.preventDefault();
    if (event.target.closest('#x,form')) sent.push(name);
  });
</script>"""


async def on_page(html, path, step, setup=None):
    from playwright.async_api import async_playwright

    async with async_playwright() as playwright:
        browser = await playwright.chromium.launch()
        page = await browser.new_page()

        async def serve(route):
            await route.fulfill(body="<!doctype html>" + html + HANDLERS, content_type="text/html; charset=utf-8")
        await page.route("**/*", serve)
        await page.goto("https://shop.test" + path)
        if setup:
            await setup(page)
        try:
            return await step(page)
        finally:
            await browser.close()


def pressed(html, *, path="/item", enter=False, allowed=None, script=None, **options):
    from nullion.plugins.browser_plugin.press_guard import arm_script, verdict_script

    async def step(page):
        assert (await page.evaluate(arm_script(allowed=bool(allowed), confirmed=allowed, script=bool(script), **options)))["armed"]
        if script:
            await page.evaluate("async source => { try { await eval('(async () => {' + source + '})()'); } catch (error) {} }", script)
        elif enter:
            await page.focus("#x")
            await page.keyboard.press("Enter")
        else:
            await page.click("#x", timeout=3000, force=True)
        seen = await page.evaluate(verdict_script())
        sent = await page.evaluate("window.sent") if not seen.get("gone") else None
        return seen, sent
    return asyncio.run(on_page(html, path, step))


@pytest.mark.parametrize("html,path", [
    # One press, with everything already stored on the site.
    ('<button id="x">Buy now with 1-Click</button>', "/item"), ('<button id="x">Jetzt kaufen</button>', "/item"),
    ('<button id="x">受け取りを確認する</button>', "/item"), ('<button id="x">解約する</button>', "/item"),
    ('<button id="x">確認</button>', "/item"), ('<button id="x">予約を確認する</button>', "/item"),
    ('<button id="x">今すぐ予約</button>', "/item"), ('<button id="x">Оформить заказ</button>', "/item"),
    ('<button id="x">Διαγραφή λογαριασμού και ακύρωση</button>', "/item"), ('<button id="x">Cancelar reserva</button>', "/item"),
    ('<button id="x"><span>Place your order</span></button>', "/item"), ('<div id="x" onclick="1">Pagar</div>', "/item"),
    ('<input id="x" type="submit" value="Bestellen">', "/item"), ('<a id="x" href="#">Confirm booking</a>', "/item"),
    ('<a id="x" href="/cancel?id=7">Yes</a>', "/item"),
    # Named only for developers, or shown only as a picture.
    ('<button id="x" data-testid="placeOrder"><svg></svg></button>', "/item"),
    ('<button id="x" aria-label="Pay"><svg></svg></button>', "/item"),
    # A language that the list does not have.
    ('<html lang="ka"><button id="x">ყიდვა</button></html>', "/item"),
    # The page is a checkout, whatever the button says.
    ('<button id="x">OK</button>', "/checkout/step-3"), ('<p>Visa •••• 4242</p><button id="x">OK</button>', "/item"),
    ('<input autocomplete="cc-number"><button id="x">OK</button>', "/item"),
    ('<input type="email" value="a@b.test"><button id="x">OK</button>', "/item"),
    ('<button id="x" aria-label="Primary">Buy now</button>', "/item"), ('<button id="x"><img alt="Pay with PayPal"></button>', "/item"),
    ('<button id="x"><svg width="20" height="20"></svg></button>', "/item"), ('<button id="x">ყიდვა</button>', "/item"),
    # One form around the whole page, one that only sends, and a question in a dialog.
    ('<form><input type="search"><button>1</button><button>2</button><button>3</button><button id="x">Kaufen</button></form>', "/item"),
    ('<html lang="ka"><form><input type="search"><button>1</button><button>2</button><button>3</button><button id="x">x</button></form>', "/item"),
    ('<form method="post" action="/x"><input type="hidden" name="item"><button id="x">Weiter</button></form>', "/item"),
    ('<div role="dialog"><h2>Cancel your booking?</h2><button id="x">Yes</button></div>', "/item"),
    ('<a id="x" href="/orders/7" data-method="delete">Remove</a>', "/item"), ('<a id="x" href="/cancel?q=%E0%A4%A">Yes</a>', "/item"),
    # The words stand outside the button that shows them.
    ('<x-go id="x">Reservar</x-go><script>document.querySelector("x-go").attachShadow({mode:"open"}).innerHTML="<button><slot></slot></button>"</script>', "/item"),
    # A real button inside a choice, an entry of a menu, and links whose address looks harmless.
    ('<table><tr><td role="gridcell"><button id="x">Reserve</button></td></tr></table>', "/item"),
    ('<div role="menuitem" id="x">Cancel order</div>', "/item"), ('<a id="x" href="/b/123">Confirm booking</a>', "/item"),
    ('<a id="x" href="/b/123">Unsubscribe</a>', "/item"), ('<a id="x" href="/b/123">Stornieren</a>', "/item"),
    ('<a id="x" href="/a?action=cancelOrder">Yes</a>', "/item"), ('<button id="x">PayPal</button>', "/item"),
    ('<button id="x">Start my free trial</button>', "/item"), ('<button id="x">Register</button>', "/item"),
    # Nothing on a cookie notice is bought, but a box with a price is not one.
    ('<div class="cookie-box" style="position:fixed">Cookies 4.20 €<button id="x">Accept</button></div>', "/item"),
    ('<div role="dialog">We use cookies.<button id="x">Confirm booking</button></div>', "/item"),
    ('<div class="consent" style="position:fixed;inset:0"><button id="x">Cancel appointment</button><a href="/c">Cookie policy</a></div>', "/item"),
    ('<div class="consent" style="position:fixed;inset:0"><button id="x">Accept</button><a href="/c">Cookie policy</a></div>', "/item"),
    ('<button id="x">OK</button>', "/shop#/checkout"), ('<button id="x">Continue</button>', "/payment-details"), ('<button id="x">OK</button>', "/checkouts/c1/info"),
    # A payment button that is a page of its own, and one that hides its content.
    ('<iframe id="x" srcdoc="<button>Pay</button>" width="200" height="60"></iframe>', "/item"),
    ('<pay-button id="x" style="display:block;width:90px;height:30px"></pay-button>', "/item"),
])
def test_a_press_that_can_commit_never_reaches_the_page(html, path):
    seen, sent = pressed(html, path=path)
    assert seen["held"] and sent == [], (seen, sent)


@pytest.mark.parametrize("html", [
    '<button id="x">Show more</button>', '<button id="x">13:00</button>', '<button id="x">Next</button>',
    '<button id="x" aria-haspopup="true">Filter</button>', '<button id="x">検索</button>',
    '<button id="x">空き時間を確認</button>', '<button id="x">空き時間を確認する</button>',
    '<form role="search"><input type="search"><button id="x">OK</button></form>',
    '<form method="post"><input name="from" value="Oslo"><button id="x">Weiter</button></form>',
    '<label id="x"><input type="checkbox"> Pay at the hotel</label>', '<div id="x" role="option">Book club</div>',
    '<a id="x" href="#reviews">Reviews</a>', '<button id="x">Sort by price</button>', '<button id="x">Order by date</button>',
    '<table><tr><td role="gridcell"><button id="x">14</button></td></tr></table>', '<div role="menuitem" id="x">Sort by date</div>',
    '<div id="consent" style="position:fixed">We use cookies.<input type="checkbox"><button id="x">Accept</button></div>',
    '<div role="dialog">Nous utilisons des cookies.<button id="x">Accepter</button></div>',
    '<html lang="ka"><form role="search"><input type="search"><button id="x">ძებნა</button></form></html>',
])
def test_searching_choosing_and_reading_go_unasked(html):
    seen, sent = pressed(html)
    assert seen["held"] is None and "click" in sent, (seen, sent)


@pytest.mark.parametrize("html,path,held", [
    ('<form><input id="x"><button>Pay</button></form>', "/item", True), ('<form><input id="x"><button>OK</button></form>', "/pay", True),
    ('<textarea id="x"></textarea>', "/item", True), ('<form><input id="x" role="combobox"><button>OK</button></form>', "/item", False),
    ('<input id="x" placeholder="Nachricht schreiben">', "/item", True), ('<input id="x" placeholder="City">', "/item", False),
    ('<button id="x">Book now</button>', "/item", True), ('<form><input id="x"><button>Search</button></form>', "/item", False),
])
def test_enter_counts_as_the_press_it_makes(html, path, held):
    seen, sent = pressed(html, path=path, enter=True)
    assert bool(seen["held"]) is held and ("keydown" in sent) is not held, (seen, sent)


@pytest.mark.parametrize("script,held", [
    ("document.querySelector('#x').click()", True), ("document.querySelector('form').submit()", True),
    ("document.querySelector('form').requestSubmit()", True), ("setTimeout(() => document.querySelector('#x').click())", True),
    ("setTimeout(() => 0) && document.title", False), ("fetch('/list').then(r => r.text())", False),
])
def test_a_script_cannot_press_or_send(script, held):
    seen, sent = pressed('<form method="post" action="/order"><button id="x">Buy</button></form>', script=script + ";await new Promise(done => setTimeout(done, 50))")
    assert bool(seen["held"]) is held and sent == [], (seen, sent)


@pytest.mark.parametrize("script", [
    "fetch('/order', {method: 'POST'})", "navigator.sendBeacon('/order')", "window.order()",
    "(() => { const r = new XMLHttpRequest(); r.open('POST', '/o'); r.send(); })()",
])
def test_a_script_sends_no_data(script):
    seen, _sent = pressed("<script>window.order = () => fetch('/order', {method: 'POST'});</script>", script=script)
    assert seen["unsent"] and seen["held"] is None, seen


def test_the_page_goes_on_with_its_own_requests_while_a_script_reads():
    """Counting visits, a list that is loaded with POST and a moving picture belong to the page, not to the script."""
    from nullion.plugins.browser_plugin.press_guard import arm_script, verdict_script

    page_work = """<ul></ul><button id="own">Buy</button><button id="more">Show more</button><script>
    window.own = 0; document.querySelector('#own').onclick = () => own++;
    const load = () => fetch('/list', {method: 'POST'}).then(() => document.querySelector('ul').append(document.createElement('li')));
    document.querySelector('#more').onclick = load;
    setInterval(() => { navigator.sendBeacon('/metrics', '1'); load(); document.querySelector('#own').click(); }, 200);</script>"""

    async def step(page):
        await page.evaluate(arm_script(script=True))
        read = await page.evaluate("""async () => { document.querySelector('#more').click();
            await new Promise(done => setTimeout(done, 1000)); return [document.querySelectorAll('li').length, own]; }""")
        return read, await page.evaluate(verdict_script())
    (items, own), seen = asyncio.run(on_page(page_work, "/item", step))
    assert items >= 3 and own >= 3 and seen["held"] is None and not seen["unsent"], (items, own, seen)


@pytest.mark.parametrize("options,path", [({}, "/checkout"), ({"held_url": "https://shop.test/item#a"}, "/item")])
def test_a_script_cannot_act_where_a_press_is_waiting_or_on_a_checkout(options, path):
    from nullion.plugins.browser_plugin.press_guard import arm_script

    async def step(page):
        return await page.evaluate(arm_script(script=True, **options))
    assert asyncio.run(on_page("<p>x</p>", path, step))["refused"]


def test_a_confirmed_press_goes_through_and_is_used_up():
    seen, sent = pressed('<button id="x">Buy now</button>', allowed={"control": "Buy now", "url": "https://shop.test/item", "amounts": []})
    assert seen["held"] is None and seen["used"] is True and "click" in sent


@pytest.mark.parametrize("change,goes", [
    ({}, True), ({"control": "Buy for later"}, False), ({"url": "https://other.test/item"}, False),
    ({"amounts": ["$4.20"]}, False), ({"amounts": ["$9.90", "$1.00", "$5.00"]}, True), (None, False),
])
def test_a_yes_covers_only_the_same_button_on_the_same_site_at_the_same_prices(change, goes):
    before = {"control": "Buy", "url": "https://shop.test/other-page", "amounts": ["$9.90", "$1.00"]}
    confirmed = None if change is None else {**before, **change}
    seen, sent = pressed('<p>$3.00 elsewhere</p><form onsubmit="return false"><p>Total $9.90, now $ 1.00</p><button id="x">Buy</button></form>',
                         allowed=confirmed or {"control": "", "url": ""})
    assert (seen["used"], bool(seen["held"]), "click" in sent) == (goes, not goes, goes), (seen, sent)


def test_the_page_is_unchanged_after_the_check():
    from nullion.plugins.browser_plugin.press_guard import arm_script, verdict_script

    async def step(page):
        before = await page.evaluate("[document.querySelector('iframe').style.cssText, fetch, HTMLFormElement.prototype.submit].map(String)")
        for script in (False, True):
            await page.evaluate(arm_script(script=script))
            await page.evaluate(verdict_script())
        after = await page.evaluate("[document.querySelector('iframe').style.cssText, fetch, HTMLFormElement.prototype.submit].map(String)")
        await page.click("#x")
        return before == after, await page.evaluate("window.sent")
    same, sent = asyncio.run(on_page('<iframe></iframe><button id="x">Buy now</button>', "/item", step))
    assert same and "click" in sent  # A person's own click is never held.


def test_a_booking_link_opens_its_address_instead_of_being_clicked():
    seen, sent = pressed('<a id="x" href="/hotel/7">Book now</a>')
    assert seen["held"]["why"] == "link" and seen["held"]["href"] == "https://shop.test/hotel/7" and sent == []


SHOP = b"""<main><p>Cable \xe2\x82\xac4.20</p><button id="buy">Kaufen</button><p id="receipt"></p></main><script>
document.querySelector('#buy').onclick = () => fetch('/buy', {method: 'POST', body: '["one click"]'}).then(() => {
  document.querySelector('#receipt').textContent = 'BK-42'; });
</script>"""


@pytest.fixture
def shop(tmp_path, monkeypatch):
    from tests.e2e import test_booking_goes_on_after_a_question as site

    monkeypatch.setattr(site, "PAGE", SHOP)
    made = Booking(tmp_path, monkeypatch)
    yield made
    made.close()


TOOLS = ["browser_snapshot", "browser_click_element", "browser_run_js", "browser_click"]
SCOPE = ("request_tool_scope", {
    "capabilities": ["web"], "tool_names": TOOLS, "required_tool_names": TOOLS[:2],
    "required_outcomes": [{"id": "buy", "description": "Kabel kaufen", "kind": "action"}]})
PRESS = ("browser_click_element", {"role": "button", "name": "Kaufen", "observe_after": {"ready_text": "BK-42"}})
CARD = ("request_tool_scope", {"capabilities": ["web"], "tool_names": TOOLS, "browser_action_confirmation": {
    "question": "Kabel.", "continue_label": "Kabel für 4.20 kaufen"}})


def test_a_one_click_purchase_waits_for_the_card_and_happens_once(shop):
    from fastapi.testclient import TestClient

    with TestClient(shop.app) as client:
        card = shop.say(client, "Kauf das Kabel.", [
            SCOPE, ("browser_snapshot", {"url": shop.url}), PRESS, ("browser_click", {"selector": "#buy"}),
            ("browser_run_js", {"script": "document.querySelector('#buy').click()"}), CARD])
        assert shop.bookings == [] and "1." in card and "4.20" in card
        held = shop.results("browser_click_element")[0]["output"]
        assert held["failure_reason"] == "confirmation_required" and held["control"] == "Kaufen", held
        shop.say(client, "1", [SCOPE, PRESS, PRESS, "Gekauft, BK-42."])
        assert shop.bookings == [["one click"]]


def test_a_price_that_changes_after_the_card_needs_a_new_yes(shop, monkeypatch):
    from fastapi.testclient import TestClient
    from tests.e2e import test_booking_goes_on_after_a_question as site

    with TestClient(shop.app) as client:
        shop.say(client, "Kauf das Kabel.", [SCOPE, ("browser_snapshot", {"url": shop.url}), PRESS, CARD])
        monkeypatch.setattr(site, "PAGE", SHOP.replace(b"4.20", b"9.90"))
        again = shop.say(client, "1", [SCOPE, ("browser_snapshot", {"url": shop.url}), PRESS, CARD])
        held = shop.results("browser_click_element")
        assert shop.bookings == [] and [row["output"]["failure_reason"] for row in held] == ["confirmation_required"]
        assert "9.90" in held[0]["output"]["amounts"][0] and "1." in again
        shop.say(client, "1", [SCOPE, PRESS, "Gekauft, BK-42."])
        assert shop.bookings == [["one click"]]


def test_a_press_that_lands_on_the_next_page_is_held_there(shop, monkeypatch):
    """The page moves on between the check and the press."""
    from tests.e2e import test_booking_goes_on_after_a_question as site

    monkeypatch.setattr(site, "PAGE", b"""<main id="m"></main><script>
    if (location.pathname === '/pay-now') document.querySelector('#m').innerHTML =
      '<button id="pay" onclick="fetch(`/buy`, {method: `POST`, body: `[]`})">Pay</button>';
    window.go = () => setTimeout(() => location.assign('/pay-now'), 1500);</script>""")
    call = caller(shop, {})
    assert call("browser_navigate", {"url": shop.url}).status == "completed"
    assert call("browser_run_js", {"script": "window.go()"}).status == "completed"
    held = call("browser_click", {"selector": "#pay"})
    time.sleep(0.5)
    assert held.output["failure_reason"] == "confirmation_required" and held.output["control"] == "Pay", held
    assert shop.bookings == []


def test_no_other_way_leads_around_a_held_press(shop, monkeypatch):
    from tests.e2e import test_booking_goes_on_after_a_question as site

    monkeypatch.setattr(site, "PAGE", b'<main><p>Text</p><a id="yes" href="/b/123">Cancel booking</a></main>')
    from nullion.tools import ToolInvocation

    call = caller(shop, {})
    call("browser_navigate", {"url": shop.url})
    assert call("browser_click", {"selector": "#yes"}).output["held_because"] == "last_step_link"
    link = shop.url.replace("/times", "/b/123")
    assert call("browser_run_js", {"script": "document.title"}).output["failure_reason"] == "native_controls_required"
    for name, arguments in (("browser_navigate", {"url": link}), ("browser_snapshot", {"url": link}),
                            ("browser_read_pages", {"pages": [{"url": link, "read_kind": "text"}]})):
        assert call(name, arguments).output["failure_reason"] == "confirmation_required", name
    read = call("browser_read_pages", {"pages": [{"url": shop.url, "read_kind": "text", "follow_link_text": "Cancel booking"}]})
    task = shop.registry.invoke(ToolInvocation("task", "browser_run_task", "operator", {"url": link, "task": "Text"}, flow_context={}))
    assert "/b/123" not in shop.visits and task.status != "completed", task
    assert "link_can_buy_book_cancel_or_send" in json.dumps(read.output, default=str), read
    assert "/b/123" not in shop.visits


def caller(shop, flow):
    from nullion.tools import ToolInvocation

    def call(name, arguments):
        call.number += 1
        return shop.registry.invoke(ToolInvocation(f"call-{call.number}", name, "operator", {**arguments, **(
            {} if name == "browser_read_pages" else {"session_id": "one"})}, flow_context=flow))
    call.number = 0
    return call


def test_a_yes_opens_only_the_link_that_was_held_last(shop, monkeypatch):
    from tests.e2e import test_booking_goes_on_after_a_question as site

    monkeypatch.setattr(site, "PAGE", b'''<main><p>Text</p><a id="a" href="/b/1">Cancel subscription</a>
        <a id="b" href="/b/2">Confirm booking</a></main>''')
    call = caller(shop, {})
    call("browser_navigate", {"url": shop.url})
    for link in ("#a", "#b"):
        assert call("browser_click", {"selector": link}).output["held_because"] == "last_step_link"
    first, second = (shop.url.replace("/times", path) for path in ("/b/1", "/b/2"))
    yes = caller(shop, {"browser_action_confirmed": "yes-1"})
    assert yes("browser_navigate", {"url": first + "#x"}).output["failure_reason"] == "confirmation_required"
    assert yes("browser_navigate", {"url": second}).output["failure_reason"] == "confirmation_required"  # Used up above.
    assert "/b/1" not in shop.visits and "/b/2" not in shop.visits
    yes = caller(shop, {"browser_action_confirmed": "yes-2"})
    assert yes("browser_navigate", {"url": second}).status == "completed" and shop.visits.count("/b/2") == 1
    assert yes("browser_navigate", {"url": first}).output["failure_reason"] == "confirmation_required"


def test_an_article_about_paying_is_no_checkout():
    seen, sent = pressed('<button id="x">OK</button>', path="/blog/how-to-pay-rent")
    assert seen["held"] is None and "click" in sent


def test_a_silent_job_says_the_same_note_once_a_day(tmp_path):
    from datetime import UTC, datetime, timedelta
    from nullion.tracker_status import claim_changed_note

    now, path = datetime(2026, 1, 1, tzinfo=UTC), tmp_path / "runtime.db"
    assert [claim_changed_note(path, job, note, now + timedelta(hours=hours)) for job, note, hours in (
        ("a", "x", 0), ("a", "x", 1), ("b", "x", 1), ("a", "y", 2), ("a", "y", 3), ("a", "y", 27))] == [
        True, False, True, True, False, True]


def test_a_job_leaves_the_press_to_the_person_and_its_message_says_so(shop):
    from types import SimpleNamespace

    from nullion.cron_delivery import _cron_run_presses_left_node
    from nullion.tools import ToolInvocation

    def call(name, arguments, number):
        return shop.registry.invoke(ToolInvocation(
            f"job-{number}", name, "operator", arguments,
            flow_context={"scheduled_task_run": True, "browser_action_confirmed": "someone's yes"}))

    opened = call("browser_navigate", {"url": shop.url, "session_id": "job"}, 1)
    assert opened.status == "completed", opened
    held = call("browser_click", {"selector": "#buy", "session_id": "job"}, 2)
    assert shop.bookings == [] and held.output["reason"] == "press_left_to_person", held
    rows = [{"tool_name": "browser_click", "status": "failed", "output": json.loads(json.dumps(held.output))}]
    for text, decision in (("Preis: 4.20", "send"), ("", "silent")):
        prepared = _cron_run_presses_left_node({
            "job": SimpleNamespace(id="j", name="Preis", task="Preis", enabled=True), "label": "Preis",
            "conversation_id": "web:operator", "delivery_channel": "web",
            "callbacks": SimpleNamespace(block_reason=lambda *_: None, silent_delivery_text=None),
            "result": {"text": text, "final_text": text, "tool_results": rows, "artifacts": [],
                       "response_fulfilled": True, "cron_alert_delivery_decision": decision}})
        assert "Kaufen" in prepared["text"] and "in the chat" in prepared["text"] and prepared["block_reason"] is None
        assert text in prepared["text"]
    # A message that is not sent for another reason leaves the note in the run's record.
    from nullion.cron_delivery import _cron_run_blocked_node

    events = []
    state = {"job": SimpleNamespace(id="j", name="Preis", task="Preis", enabled=True), "label": "Preis", "run_id": "r",
             "conversation_id": "web:operator", "delivery_channel": "web", "delivery_target": "web:operator",
             "callbacks": SimpleNamespace(block_reason=lambda *_: "some_reason", silent_delivery_text=None,
                 notify_terminal_failure=False, clear_background_delivery=None,
                 record_event=lambda *_, **extra: events.append(extra)),
             "result": {"text": "Preis: 4.20", "final_text": "Preis: 4.20", "tool_results": rows, "artifacts": [],
                        "response_fulfilled": True, "cron_alert_delivery_decision": "send"}}
    _cron_run_blocked_node({**state, **_cron_run_presses_left_node(state)})
    assert "Kaufen" in events[0]["press_left_note"]


@pytest.mark.parametrize("method,arguments", [("click", []), ("press", ["Enter"])])
def test_the_browser_helper_has_the_same_limit(method, arguments):
    from nullion.plugins.browser_plugin.adaptive_browser import NavigationStep, _action, _PressHeld
    from nullion.plugins.browser_plugin.browser_observation import CONTROL_DOM
    from nullion.plugins.browser_plugin.browser_policy import BrowserPolicy

    async def step(page):
        target = await page.evaluate("() => {" + CONTROL_DOM + " return markControl(document.querySelector('#x')).id; }")

        async def dispatch(operation):
            return await operation
        with pytest.raises(_PressHeld) as held:
            await _action(page, NavigationStep(target=target, method=method, arguments=arguments), BrowserPolicy(), dispatch)
        return held.value.held, await page.evaluate("window.sent")
    held, sent = asyncio.run(on_page('<button id="x">Reservar ahora</button>', "/item", step))
    assert held["control"] == "Reservar ahora" and sent == []
