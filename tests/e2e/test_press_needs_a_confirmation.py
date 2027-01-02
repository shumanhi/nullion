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
    # A form that only looks like a search, and a book that is no title in a library.
    ('<form><input name="email"><button id="x">Submit</button></form>', "/item"),
    ('<form><input name="q"><button id="x">Submit order</button></form>', "/item"),
    ('<form><input name="q"><input type="hidden" name="item"><button id="x">Submit</button></form>', "/item"),
    ('<form method="post"><input name="q"><button id="x">Submit</button></form>', "/item"),
    ('<form>$5<input name="q"><button id="x">Submit</button></form>', "/item"),
    ('<form><input name="q"><button id="x">Submit</button></form>', "/checkout"),
    ('<form action="/unsubscribe"><input name="q"><button id="x">Submit</button></form>', "/item"),
    ('<form><input name="q"><button id="x" formaction="/unsubscribe">Submit</button></form>', "/item"),
    ('<form action="javascript:sent.push(1)"><input name="q"><button id="x">Submit</button></form>', "/item"),
    ('<form><input name="q"><button id="x">Submit ყიდვა</button></form>', "/item"),
    ('<form action="/order/confirm"><input type="search"><button id="x">Submit</button></form>', "/item"),
    ('<form><input name="query"><button id="x">Submit</button></form>', "/item"),
    ('<form><input name="q"><button id="x">Send</button></form>', "/item"),
    ('<form><input name="q" placeholder="Your message"><button id="x">Submit</button></form>', "/item"),
    ('<button id="x">Change order</button>', "/item"), ('<button id="x">Book - 2024 Available 28 copies</button>', "/item"),
    *((f'<a id="x" href="#">{words}</a>', "/item") for words in (
        "Please book", "Deluxe Suite Book", "10:00 Available Book", "Half board Book", "Full board Book now", "Book - 1999 kr",
        "Book – 2000 points", "Book - 2024", "Book - 2027-01-15", "Book (2 guests)", "Book - 2024 Available Now 28 copies available")),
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
    # A word that looks up a timetable does not free one that makes an appointment.
    *((f'<button id="x">{words}</button>', "/item") for words in (
        "Schedule", "Schedule an appointment", "Schedule pickup", "Reschedule", "Check in and schedule", "Check schedule and book",
        "Annual health check Schedule", "Free eye check Schedule now", "Brake check Schedule a visit", "Discovery flight Schedule",
        "Party bus Schedule", "Schedule your train", "Flight schedule", "Check train schedule", "Termin buchen", "Reservar cita", "Réserver un horaire", "予約時刻を確定", "预约时间")),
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
    '<button id="x">Sorted by top flights, Change sort order.</button>',
    '<form><input name="q"><button id="x">Submit</button></form>',
    '<form><input enterkeyhint="search"><button id="x">送信</button><button type="button">ISBN</button></form>',
    '<button id="x">空き時間を確認</button>', '<button id="x">空き時間を確認する</button>',
    '<form role="search"><input type="search"><button id="x">OK</button></form>',
    '<form method="post"><input name="from" value="Oslo"><button id="x">Weiter</button></form>',
    '<label id="x"><input type="checkbox"> Pay at the hotel</label>', '<div id="x" role="option">Book club</div>',
    '<a id="x" href="#reviews">Reviews</a>', '<button id="x">Sort by price</button>', '<button id="x">Order by date</button>',
    '<button id="x">Check schedule</button>', '<button id="x">View schedule</button>', '<a id="x" href="#">Find schedules</a>',
    '<button id="x">CHECK SCHEDULE</button>',
    '<button id="x">Find trains</button>', '<button id="x">Fahrplan anzeigen</button>', '<button id="x">Voir les horaires</button>',
    '<button id="x">Consultar horarios</button>', '<button id="x">時刻表を見る</button>', '<button id="x">查看时刻表</button>',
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


TOOLS = ["browser_snapshot", "browser_click_element", "browser_run_js", "browser_click", "browser_wait_for"]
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


def test_a_model_that_presses_again_instead_of_asking_still_gives_the_card(shop):
    from fastapi.testclient import TestClient

    with TestClient(shop.app) as client:
        card = shop.say(client, "Kauf das Kabel.", [SCOPE, ("browser_snapshot", {"url": shop.url}), PRESS, PRESS])
        assert shop.bookings == [] and "1." in card and "Kaufen" in card and "4.20" in card, card
        assert [row["output"]["failure_reason"] for row in shop.results("browser_click_element")] == ["confirmation_required"] * 2
        # Once the press went out, two more tries give no second card: another yes could order twice.
        text = shop.say(client, "1", [SCOPE, PRESS, PRESS, PRESS])
        assert shop.bookings == [["one click"]] and "already pressed “Kaufen” once" in text and "1." not in text, text


def test_a_price_that_changes_gives_a_card_also_if_the_model_only_presses_again(shop, monkeypatch):
    from fastapi.testclient import TestClient
    from tests.e2e import test_booking_goes_on_after_a_question as site

    with TestClient(shop.app) as client:
        shop.say(client, "Kauf das Kabel.", [SCOPE, ("browser_snapshot", {"url": shop.url}), PRESS, CARD])
        monkeypatch.setattr(site, "PAGE", SHOP.replace(b"4.20", b"9.90"))
        card = shop.say(client, "1", [SCOPE, ("browser_snapshot", {"url": shop.url}), PRESS, PRESS])
        assert shop.bookings == [] and "1." in card and "9.90" in card, card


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


# A checkout that asks how to go on once the person has said yes. What the site answers to /state changes the page.
SALON = """<main><h1>Lantern Cuts</h1><form onsubmit="return false"><p>Haircut with Mo</p><p>Sat, Jan 9 at 1:00 PM</p>
<div>Total <b>$45.00</b></div><p>Free cancellation up to 24 hours before.</p><p>Held for <span id="clock">9:59</span></p>
<label>Name <input autocomplete="name" value="Ana Test"></label><label>Phone <input type="tel" value="555 0100"></label>
<p id="more"></p><button id="book" type="button">Book appointment</button><p id="receipt"></p></form></main>
<div id="window" role="dialog"></div><script>
let left = 599; setInterval(() => { left--; clock.textContent = Math.floor(left / 60) + ':' + String(left % 60).padStart(2, '0'); }, 1000);
const poll = setInterval(() => fetch('/state').then(reply => reply.text()).then(text => {
  const change = text.split('@' + '@')[1];
  if (change) { clearInterval(poll); new Function(change)(); document.querySelector('h1').dataset.ready = 1; } }), 300);
document.querySelector('#window').addEventListener('click', event => {
  if (event.target.matches('button')) { document.querySelector('#window').innerHTML = ''; fetch('/book', {method: 'POST', body: '["guest"]'}); } });
document.querySelector('#book').onclick = () => fetch('/book', {method: 'POST', body: '["booked"]'}).then(() => {
  receipt.textContent = 'BK-42'; });
</script>"""
TERMS = [{"kind": "place", "text": "Lantern Cuts"}, {"kind": "time", "text": "Sat, Jan 9 at 1:00 PM"},
         {"kind": "total", "text": "$45.00"}, {"kind": "cancellation", "text": "Free cancellation up to 24 hours before."}]
BOOK = ("browser_click_element", {"role": "button", "name": "Book appointment"})
# With another tool, because a second held press with the same tool already brings the card.
BOOK_TOO = ("browser_click", {"selector": "#book"})


def window(button="Continue as guest", more=""):
    return f"document.querySelector('#window').innerHTML = `<h2>Sign in</h2><label>Email <input></label>{more}<button>{button}</button>`;"


def booking_card(terms=TERMS):
    return CARD[0], {**CARD[1], "browser_action_confirmation": {
        "question": "Shall I book it?", "continue_label": "Book the haircut", "terms": terms, "days": ["2027-01-09", "2027-01-10"]}}


def wait_a_moment():
    time.sleep(1)
    return {}


LATER = ("browser_snapshot", wait_a_moment)


def step(name="Continue as guest"):
    return "browser_click_element", {"role": "button", "name": name}


@pytest.mark.parametrize("change,presses,expected", [
    # As on December 29: a window asks how to go on. One question is enough.
    (window(), [step(), BOOK, BOOK], [["guest"], ["booked"]]),
    ("", [BOOK, BOOK], [["booked"]]),
    # A price in that window, another total, another time.
    (window(more="<p>Guest fee $5.00</p>"), [step(), BOOK_TOO], []),
    (window() + "document.querySelector('b').textContent = '$55.00';", [step(), BOOK_TOO], []),
    ("document.querySelector('form p + p').textContent = 'Sat, Jan 9 at 2:00 PM';", [BOOK], []),
    # A condition without a price, a detail that was not asked for, a box that is ticked already.
    ("more.textContent = 'Late arrivals lose their booking.';", [BOOK], []),
    ("more.innerHTML = '<label>Birthday <input></label>';", [BOOK], []),
    ("more.innerHTML = '<label><input type=checkbox checked> Newsletter</label>';", [BOOK], []),
    # Buttons that are never just a step, and a last button that reads differently.
    (window("I agree and continue"), [step("I agree and continue"), BOOK_TOO], []),
    (window("Add cover for $9"), [step("Add cover for $9"), BOOK_TOO], []),
    # Another button with the same words and price, and a page that presses its last button itself a little later.
    ("""document.querySelector('#book').insertAdjacentHTML('beforebegin', '<button type="button">Book appointment</button>');""", [
        ("browser_click", {"selector": "form button:first-of-type"})], []),
    (window() + "document.querySelector('#window').addEventListener('click', () => setTimeout(() => document.querySelector('#book').click(), 500));", [
        step(), LATER, BOOK], [["guest"]]),
    # A button on the way that would send the form of the last button.
    ("more.innerHTML = '<button>Continue</button>';", [step("Continue")], []),
    ("document.querySelector('#book').textContent = 'Book appointment and join';", [
        ("browser_click_element", {"role": "button", "name": "Book appointment and join"})], []),
])
def test_one_yes_covers_a_whole_booking_until_something_changes(shop, monkeypatch, change, presses, expected):
    from fastapi.testclient import TestClient
    from tests.e2e import test_booking_goes_on_after_a_question as site

    monkeypatch.setattr(site, "PAGE", SALON.encode())
    with TestClient(shop.app) as client:
        card = shop.say(client, "Book the haircut.", [SCOPE, ("browser_snapshot", {"url": shop.url}), BOOK, booking_card()])
        for shown in ("Lantern Cuts", "Sat, Jan 9 at 1:00 PM", "$45.00", "Free cancellation", "Ana Test", "555 0100", "Book appointment", "1."):
            assert shown in card, card
        assert "couldn't check Sun, Jan 10, 2027" in card and "Jan 9, 2027" not in card, card  # The page shows only the other day.
        assert shop.bookings == []
        monkeypatch.setattr(site, "PAGE", (SALON + f"<template>@@{change or 'void 0'}@@</template>").encode())
        booked = ["booked"] in expected
        end = "Booked, BK-42." if booked else booking_card([{"kind": "place", "text": "Lantern Cuts"}])
        reply = shop.say(client, "1", [SCOPE, ("browser_wait_for", {"selector": "h1[data-ready]"}), *presses, end])
        assert shop.bookings == expected, (shop.bookings, shop.results("browser_click_element"))
        rows = [row["output"] for row in shop.results("browser_click_element")]
        if BOOK_TOO in presses:  # The yes is used up, so the last button is held as well.
            assert shop.results("browser_click")[0]["output"]["failure_reason"] == "confirmation_required"
        if booked:
            assert rows[-1]["failure_reason"] == "confirmation_required"  # The last button works once.
        else:
            held = [*rows, *(row["output"] for row in shop.results("browser_click"))][len(expected)]
            assert held["failure_reason"] == "confirmation_required" and held["confirmation_ended"], rows
            assert "1." in reply, reply


QUIZ = """<main><h1>Ronda 3</h1><p>Escribe el texto</p><input id="answer" placeholder="Respuesta"><button id="x">Submit</button>
<button>›</button><button>Reset</button><p id="result"></p></main><script>
document.querySelector('#x').onclick = () => fetch('/book', {method: 'POST', body: '["answer"]'}).then(() => {
  document.querySelector('#result').textContent = 'Ronda 4'; });</script>"""


def test_the_number_on_the_card_counts_however_the_model_describes_its_goal(shop, monkeypatch):
    """The plan after the yes names only a question to answer. The yes still reaches the tab that the card was about."""
    from fastapi.testclient import TestClient
    from tests.e2e import test_booking_goes_on_after_a_question as site

    monkeypatch.setattr(site, "PAGE", QUIZ.encode())
    goal = ("request_tool_scope", {**SCOPE[1], "tool_names": [*TOOLS, "browser_type_field"], "required_outcomes": [
        {"id": "round", "description": "¿Qué ronda?", "kind": "fact"}]})
    press = ("browser_click_element", {"role": "button", "name": "Submit", "observe_after": {"ready_text": "Ronda 4"}})
    asks = ("request_tool_scope", {**CARD[1], "browser_action_confirmation": {
        "question": "¿Envío la respuesta?", "continue_label": "Enviar", "terms": [{"kind": "other", "text": "Ronda 3"}, {"kind": "other", "text": "Submit"}]}})
    with TestClient(shop.app) as client:
        card = shop.say(client, "Juega.", [goal, ("browser_snapshot", {"url": shop.url}),
            ("browser_type_field", {"placeholder": "Respuesta", "text": "WWUS"}), press, asks])
        assert all(text in card for text in ("Ronda 3", "WWUS", "Escribe el texto", "1.")) and shop.bookings == [], card
        # Nothing on the page is for sale, so the card names nothing that belongs to an order.
        assert not any(text in card for text in ("No total", "No cancellation", "No date was named here", "Also: Submit", "›")) and "I found no price or cancellation rule" in card, card
        shop.say(client, "1", [goal, press, "Ronda 4."])
        assert shop.bookings == [["answer"]], shop.results("browser_click_element")


def say_in(shop, channel, monkeypatch):
    """Write to Nullion in this app. Returns what the app shows, and the buttons of the phone."""
    if channel == "web":
        from fastapi.testclient import TestClient

        client = TestClient(shop.app)
        return lambda message, steps: (shop.say(client, message, steps), None)
    from nullion import messaging_turn_graph as graph, phone_chat
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.chat_operator import handle_chat_operator_message
    from nullion.config import load_settings
    from nullion.messaging_adapters import MessagingIngress
    from nullion.telegram_app import ChatOperatorService

    user, chat = ("admin", "phone:admin:chat:made-up") if channel == "phone" else ("4242", "telegram:4242")
    if channel == "phone":
        from nullion.phone_store import PhoneStore

        phone = PhoneStore()
        phone.pair(phone.pairing_address("https://phone.example", user).rsplit(".", 1)[1], "made-up-key", "iPhone")
        phone.use_chat(user, chat)
        settings = load_settings(env={"NULLION_PHONE_ENABLED": "true"})
    else:
        settings = load_settings(env={"NULLION_TELEGRAM_BOT_TOKEN": "123456:synthetic", "NULLION_TELEGRAM_OPERATOR_CHAT_ID": user,
                                      "NULLION_TELEGRAM_CHAT_ENABLED": "true"})
    shop.runtime.active_tool_registry = shop.registry
    service = ChatOperatorService(shop.runtime, "", None, settings, chat_channels=(channel,), model_client=shop,
                                  agent_orchestrator=AgentOrchestrator(model_client=shop))
    sent = []

    def say(message, steps):
        shop.steps[:], shop.seen[:], shop.offered[:] = steps, [], []
        sent.append(f"{channel}-{len(sent)}")
        if channel == "phone":
            reply = graph.run_messaging_turn_graph(service, MessagingIngress(
                channel=channel, user_id=user, delivery_target_id=user, text=message, request_id=sent[-1], message_id=sent[-1],
                is_private=True, conversation_id=chat)).reply
        else:
            reply = handle_chat_operator_message(shop.runtime, message, chat_id=user, settings=settings, turn_id=sent[-1],
                model_client=shop, agent_orchestrator=service.agent_orchestrator, service=service)
        assert not shop.steps, (shop.steps, reply)
        shop.turn = shop.runtime.store.list_recent_conversation_events(chat, event_type="conversation.chat_turn")[-1]
        return str(reply), phone_chat._numbered_choices(shop.runtime, chat, sent[-1]) if channel == "phone" else None
    return say


@pytest.mark.parametrize("channel", ["web", "telegram", "phone"])
def test_the_second_number_presses_a_quiz_button_as_often_as_it_is_needed(shop, monkeypatch, channel):
    from tests.e2e import test_booking_goes_on_after_a_question as site

    # "Respuesta" also means a reply to a person, and such a field gets no such offer.
    monkeypatch.setattr(site, "PAGE", QUIZ.replace("Respuesta", "Texto").encode())
    goal = ("request_tool_scope", {**SCOPE[1], "tool_names": [*TOOLS, "browser_type_field"], "required_outcomes": [
        {"id": "round", "description": "¿Qué ronda?", "kind": "fact"}]})
    def answer(text):
        return ("browser_type_field", {"placeholder": "Texto", "text": text})
    press = ("browser_click_element", {"role": "button", "name": "Submit", "observe_after": {"ready_text": "Ronda 4"}})
    asks = ("request_tool_scope", {**CARD[1], "browser_action_confirmation": {
        "question": "¿Envío la respuesta?", "continue_label": "Enviar", "terms": [{"kind": "place", "text": "Ronda 3"}]}})
    first = [goal, ("browser_snapshot", {"url": shop.url}), answer("WWUS"), press, asks]
    say = say_in(shop, channel, monkeypatch)
    card, buttons = say("Juega.", first)
    assert "2. Press “Submit” on localhost whenever it is needed" in card and "3. Stop" in card and shop.bookings == [], card
    assert buttons is None or len(buttons) == 3 and buttons[2] == "Stop", buttons
    say("2", [goal, press, answer("XK"), press, "Ronda 4."])
    assert shop.bookings == [["answer"]] * 2, shop.results("browser_click_element")
    # The yes ended with that request, and the last number of the next card stops.
    card, _ = say("Otra vez.", first)
    assert "3. Stop" in card and len(shop.bookings) == 2, card
    assert "stop here" in say("3", [])[0] and len(shop.bookings) == 2


@pytest.mark.parametrize("html,again", [
    ('<h1>Quiz</h1><input><button id="x">Submit</button>', True), ('<button id="x">提交</button>', True), ('<button id="x">Submit answer</button>', True),
    ('<label>Your guess <input name="guess"></label><button id="x">Submit</button>', True),
    # "Send", and any field for a message, a review or contact details, asks each time.
    ('<button id="x">Send</button>', False), ('<button id="x">Enviar</button>', False), ('<button id="x" aria-label="Send">Submit</button>', False),
    ('<textarea></textarea><button id="x">Submit</button>', False), ('<div contenteditable="true"></div><button id="x">Submit</button>', False),
    ('<input placeholder="Comment"><button id="x">Submit</button>', False), ('<label>Your review <input></label><button id="x">Submit</button>', False),
    ('<input type="email"><button id="x">Submit</button>', False), ('<input name="firstName"><button id="x">Submit</button>', False),
    ('<label>Telefon <input></label><button id="x">Submit</button>', False), ('<span id="n">Nombre</span><input aria-labelledby="n"><button id="x">Submit</button>', False),
    ('<input name="zip"><button id="x">Submit</button>', False), ('<input name="birthDate"><button id="x">Submit</button>', False),
    ('<label>City <input></label><button id="x">Submit</button>', False), ('<label>Capacity <input></label><button id="x">Submit</button>', True),
    ('<input placeholder="Your answer"><button id="x">Submit</button>', True), ('<input placeholder="Respuesta"><button id="x">Submit</button>', False),
    ('<input autocomplete="username"><button id="x">Submit</button>', False), ('<label>電話番号<input></label><button id="x">提交</button>', False),
    ('<div id="h"></div><button id="x">Submit</button><script>document.querySelector("#h").attachShadow({mode: "open"}).innerHTML = "<textarea></textarea>"</script>', False),
])
def test_only_a_quiz_like_button_can_get_a_yes_for_more_presses(html, again):
    held = pressed(html, path="/item")[0]["held"]
    assert held["why"] and bool(held.get("repeats")) == again, held


@pytest.mark.parametrize("html,path,only", [
    ('<h1>Quiz</h1><input><button id="x">Submit</button>', "/item", True), ('<button id="x">送信</button>', "/item", True),
    ('<form action="/answer"><textarea></textarea><button id="x">Senden</button></form>', "/item", True),
    # Any sign of an order, a payment, an account or a booking keeps the whole card.
    ('<p>$20.00</p><button id="x">Submit</button>', "/item", False), ('<button id="x">Submit order</button>', "/item", False),
    ('<button id="x">Submit</button>', "/checkout", False), ('<button id="x">Cancel</button>', "/item", False),
    ('<form action="/place-order"><input><button id="x">Submit</button></form>', "/item", False),
    ('<button id="x" data-testid="confirm-booking">Submit</button>', "/item", False),
    ('<input type="email" value="a@b.test"><button id="x">Submit</button>', "/item", False),
    ('<div role="dialog" aria-label="Cancel booking"><button id="x">Submit</button></div>', "/item", False),
    ('<button id="x" aria-label="Book the table">Submit</button>', "/item", False),
    # What the page is about often stands far from the button, or only in its address.
    ('<h1>Cancel your reservation</h1><form><input><button id="x">Submit</button></form>', "/item", False), ('<button id="x">Submit</button>', "/reservations/cancel", False),
    ('<h1>Book a table</h1><form><label>Name <input></label><label>Guests <input></label><button id="x">Submit</button></form>', "/item", False),
    ('<h1>Request an appointment</h1><form><input type="date"><button id="x">Send</button></form>', "/item", False),
    ('<h1>Your visit</h1><form><input type="date"><button id="x">Send</button></form>', "/item", False),
    ('<form><fieldset><legend>Delete my account</legend><button id="x">Submit</button></fieldset></form>', "/item", False),
    ('<h1>Kündigung</h1><p>Vertrag kündigen</p><button id="x">Absenden</button>', "/item", False),
    ('<label>Amount ($) <input value="500"></label><button id="x">Send</button>', "/item", False), ('<span>$</span><input value="500"><button id="x">Send</button>', "/item", False),
    ('<input placeholder="€"><button id="x">Send</button>', "/item", False), ('<title>Cancel booking</title><button id="x">Submit</button>', "/item", False),
    ('<h1>Cancellation form</h1><button id="x">Submit</button>', "/item", False), ('<h1>Your appointments</h1><button id="x">Send</button>', "/item", False),
    ('<h1>Abonnement beenden</h1><button id="x">Absenden</button>', "/item", False), ('<p>Close your account</p><button id="x">Submit</button>', "/item", False),
    ('<div id="h"></div><button id="x">Submit</button><script>document.querySelector("#h").attachShadow({mode: "open"}).innerHTML = "<p>Total $20.00</p>"</script>', "/item", False),
])
def test_only_a_button_that_just_sends_gets_the_short_card(html, path, only):
    held = pressed(html, path=path)[0]["held"]
    assert held["why"] and bool(held.get("only_sends")) == only, held


@pytest.mark.parametrize("before,after,press,done", [
    # The held button is the first one. Another time is never covered, also if its row moved up to the same place.
    (["19:00", "20:00"], ["19:00", "20:00"], 1, False), (["19:00", "20:00"], ["19:00", "20:00"], 0, True),
    (["19:00", "20:00"], ["20:00"], 0, False), (["19:00", "20:00", "21:00"], ["20:00", "21:00"], 0, False),
    (["19:00", "20:00"], ["19:00"], 0, True), (["19:00", "20:00", "21:00"], ["21:00", "19:00"], 1, True),
    (["19:00"], ["19:00"], 0, True), (["19:00"], ["19:00", "20:00"], 0, False),
    # Rows that read the same, or say nothing.
    (["Table", "Table"], ["Table", "Table"], 0, True), (["Table", "Table"], ["Table", "Table"], 1, False),
    (["Table", "Table", "Table"], ["Table", "Table"], 0, False), (["", ""], ["", ""], 1, False), (["", ""], ["", ""], 0, True), (["", ""], [""], 0, False),
])
def test_a_yes_for_one_of_several_equal_buttons_is_only_for_that_one(before, after, press, done):
    """Every button has the same words and the same price."""
    from nullion.plugins.browser_plugin.press_guard import arm_script, verdict_script

    def rows(texts):
        return "".join(f"<div><p>{row}</p><button>Reserve</button></div>" for row in texts)

    async def step(page):
        await page.evaluate("document.addEventListener('click', event => sent.push('pressed'))")
        await page.evaluate(arm_script())
        await page.locator("button").first.click(force=True)
        held = (await page.evaluate(verdict_script()))["held"]
        assert held["place"] and await page.evaluate("sent") == []
        await page.evaluate("html => { document.querySelector('#rows').innerHTML = html; }", rows(after))
        await page.evaluate(arm_script(allowed=True, confirmed=held))
        await page.locator("button").nth(press).click(force=True)
        return bool((await page.evaluate(verdict_script()))["held"]), await page.evaluate("sent")
    held, sent = asyncio.run(on_page(f'<p>$20.00 each</p><main id="rows">{rows(before)}</main>', "/item", step))
    assert (held, bool(sent)) == (not done, done), (held, sent)


def test_a_script_ends_the_watch_of_a_yes():
    """After it nobody knows what the page did by itself, so the next press needs a new yes."""
    from nullion.plugins.browser_plugin.press_guard import arm_script

    async def step(page):
        live = []
        for script in (arm_script(between={"url": page.url, "place": "x", "shown": []}, watched=300), arm_script(script=True)):
            assert (await page.evaluate(script))["armed"]
            live.append(await page.evaluate("window[Symbol.for('nullion.press')].live"))
        return live
    assert asyncio.run(on_page('<button id="x">Next</button>', "/item", step)) == [True, False]


def test_a_term_that_the_page_does_not_show_gives_no_card(shop, monkeypatch):
    from fastapi.testclient import TestClient
    from tests.e2e import test_booking_goes_on_after_a_question as site

    monkeypatch.setattr(site, "PAGE", SALON.encode())
    with TestClient(shop.app) as client:
        card = shop.say(client, "Book the haircut.", [
            SCOPE, ("browser_snapshot", {"url": shop.url}), BOOK,
            booking_card([{"kind": "total", "text": "$40.00"}]), booking_card([{"kind": "place", "text": "Lantern Cuts"}])])
        assert any("does not show these texts: $40.00" in seen for seen in shop.seen)
        assert "No total was named here" in card and "$45.00" in card and shop.bookings == []
        # "Stop" books nothing, and a later press asks again.
        shop.say(client, "2", [])
        assert shop.bookings == []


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
        return held.value, await page.evaluate("window.sent")
    refused, sent = asyncio.run(on_page('<button id="x">Reservar ahora</button>', "/item", step))
    assert refused.held["control"] == "Reservar ahora" and "Escape" not in str(refused) and sent == []


def test_the_browser_helper_closes_a_held_window_with_escape():
    from nullion.plugins.browser_plugin.adaptive_browser import NavigationStep, _action, _PressHeld
    from nullion.plugins.browser_plugin.browser_observation import CONTROL_DOM
    from nullion.plugins.browser_plugin.browser_policy import BrowserPolicy

    async def step(page):
        await page.evaluate("() => document.addEventListener('keydown', e => { if (e.key === 'Escape') document.querySelector('#d').remove(); })")
        target = await page.evaluate("() => {" + CONTROL_DOM + " return markControl(document.querySelector('#x')).id; }")

        async def dispatch(operation):
            return await operation

        async def act(method, arguments):
            await _action(page, NavigationStep(target=target, method=method, arguments=arguments), BrowserPolicy(), dispatch)
        said = []
        for method, arguments in (("click", []), ("press", ["Enter"])):
            with pytest.raises(_PressHeld) as held:
                await act(method, arguments)
            said.append(str(held.value))
        before = await page.evaluate("[window.sent.filter(kind => kind !== 'keydown').length, document.querySelectorAll('#d').length]")
        await act("press", ["Escape"])
        return said, before, await page.evaluate("[window.sent.filter(kind => kind !== 'keydown').length, document.querySelectorAll('#d').length]")
    said, before, after = asyncio.run(on_page(
        '<div id="d" role="dialog"><h2>Confirm your booking</h2><button id="x">Back</button></div>', "/item", step))
    # The model reads the first 220 characters.
    assert all("press Escape" in text[:220] for text in said), said
    assert (before, after) == ([0, 1], [0, 0])


OPEN, SIGN_IN = 'aria-expanded="true" aria-controls="p"', '<div id="p"><input value=""><input type="password"><input type="checkbox" checked>Sign in</div>'


@pytest.mark.parametrize("html", [
    f'<button id="x" {OPEN}>Sign in / Join</button>{SIGN_IN}', f'<button id="x" {OPEN}>Registrieren</button>{SIGN_IN}',
    f'<button id="x" {OPEN}>ログイン・会員登録</button>{SIGN_IN}',
])
def test_an_open_sign_in_panel_can_be_closed(html):
    seen, sent = pressed(html)
    assert seen["held"] is None and "click" in sent, (seen, sent)


@pytest.mark.parametrize("html,path", [
    # The panel is no empty sign-in form.
    *((f'<button id="x" {OPEN}>Join</button>{panel}', "/item") for panel in (
        '', '<div id="p">Form</div>', SIGN_IN.replace('id="p"', 'id="p" hidden'), SIGN_IN.replace('value=""', 'value="Ada"'),
        SIGN_IN.replace("Sign in", "Monthly plan $9"), SIGN_IN.replace('type="password"', 'type="password" autocomplete="new-password"'))),
    # The panel is closed, or holds the button.
    (f'<button id="x" aria-expanded="false" aria-controls="p">Join</button>{SIGN_IN}', "/item"),
    (f'<div id="p"><button id="x" {OPEN}>Join</button><input type="password"></div>', "/item"),
    # The button says or is called something else as well, or belongs to a form, a link, a question or a checkout.
    *((f'<button id="x" {OPEN}>{words}</button>{SIGN_IN}', "/item") for words in (
        "Book", "Buy now", "Reply", "Subscribe", "予約", "Join and pay", "Join for $5", "Confirm", "会員登録して購入")),
    (f'<button id="x" class="book-now" {OPEN}>Join</button>{SIGN_IN}', "/item"),
    (f'<form><button id="x" {OPEN}>Join</button></form>{SIGN_IN}', "/checkout"),
    (f'<a id="x" role="button" href="/book?slot=4" {OPEN}>Join</a>{SIGN_IN}', "/item"),
    (f'<div role="dialog" aria-label="Cancel your booking?"><button id="x" {OPEN}>Join</button>{SIGN_IN}</div>', "/item"),
    (f'<button id="x" {OPEN}>Join</button>{SIGN_IN}', "/checkout"),
    # Found in review: an open panel without a sign-in form next to a button that commits.
    (f'<button id="x" {OPEN}>Book</button><div id="p">Tue 14:00</div>', "/item"),
    (f'<button id="x" {OPEN}>Reply</button><div id="p"><textarea>hello</textarea></div>', "/item"),
    (f'<button id="x" {OPEN}>Subscribe</button><div id="p">Monthly plan $9</div>', "/item"),
    (f'<a id="x" role="button" href="/book?slot=4" {OPEN}>Book</a><div id="p">Form</div>', "/item"),
])
def test_no_other_button_of_an_open_panel_goes_unasked(html, path):
    seen, sent = pressed(html, path=path)
    assert seen["held"] and sent == [], (seen, sent)


@pytest.mark.parametrize("button,layer,held", [
    ("Round trip", '<p>One way</p>', False), ("往復", '<p>片道</p>', False),
    # The layer brings a button that commits under the pointer, or the control itself commits.
    ("Round trip", '<button style="position:fixed;inset:0">Buy now</button>', True), ("Book now", '<p>One way</p>', True),
])
def test_a_control_that_opens_a_layer_at_once_is_not_judged_by_the_whole_page(button, layer, held):
    """The click then goes to the page around both, and the first words of a travel site are often "Book"."""
    html = f"""<main id="page"><nav>Book</nav><button id="x" type="button">{button}</button></main><script>
        document.querySelector('#x').addEventListener('pointerdown', () => {{
          const layer = document.createElement('div');
          layer.style = 'position:fixed;inset:0;z-index:9';
          layer.innerHTML = `{layer}`;
          document.querySelector('#page').append(layer);
        }});
        document.querySelector('#page').addEventListener('click', event => sent.push('at ' + event.target.id));
    </script>"""
    seen, sent = pressed(html)
    assert bool(seen["held"]) is held and ("at page" in sent) is not held, (seen, sent)


INFO = '<main id="b" style="display:block;padding:60px">{}<span id="x" style="cursor:pointer">Infos</span></main><script>const b = document.querySelector("#b"), x = document.querySelector("#x");{}</script>'
HIDES = "x.addEventListener('mousedown', () => {{ x.style.display = 'none'; {} }});"


@pytest.mark.parametrize("before,script,options", [
    # Found in review: the pressed text disappears, and the press ends on the page around it.
    ("<nav>Book now</nav>", "b.addEventListener('click', e => { if (e.target === b) sent.push('BUY') });" + HIDES.format(""), {}),
    *(("", HIDES.format(change + "b.onclick = () => sent.push('BUY')"), options) for change, options in (
        ("b.append('Buy now');", {}), ("b.setAttribute('role', 'menuitem'); b.append('Place order');", {}),
        ("b.setAttribute('role', 'button'); b.append('Place order');", {}), ("b.append('Pay $20');", {"details": True}))),
])
def test_a_text_that_hides_itself_does_not_open_the_way_to_the_page_around_it(before, script, options):
    seen, sent = pressed(INFO.format(before, script), **options)
    assert seen["held"] and "BUY" not in sent and "click" not in sent, (seen, sent)


_TEXT = 'span id="x" tabindex="0" style="cursor:pointer;display:inline-block"'


@pytest.mark.parametrize("tag", ['button id="x"', _TEXT])
@pytest.mark.parametrize("inside,extra,held", [
    ("Buy now", "", True), ("Buy now<br><b>$20</b>", "", True), ("<div>Buy now</div><div style='height:90px'>$20</div>", "", True),
    ("<svg width=90 height=90></svg> Buy", "", True), ("<svg width=90 height=90></svg>", 'aria-label="Buy now"', True),
    ("<i>OK</i>", 'data-testid="placeOrder"', True), ("<i>ყიდვა</i>", "", True), ("<svg width=90 height=90></svg>", "", True),
    ("<i>Place</i><i>your</i><i>order</i>", "", True), ("<i>Show</i><i>all</i><i>rooms</i>", "", False),
    ("<b>LEGO</b> <i>75394509</i>", "", False), ("More rooms", 'aria-expanded="false"', False)])
def test_a_text_that_the_page_makes_pressable_is_judged_like_a_button(tag, inside, extra, held):
    seen, sent = pressed(f"<{tag} {extra}>{inside}</{tag.split()[0]}>")
    assert (bool(seen["held"]), bool(sent)) == (held, not held), seen


@pytest.mark.parametrize("tag", ['button id="x"', _TEXT])
def test_with_filled_details_such_a_text_needs_a_yes_too(tag):
    seen, sent = pressed(f"<{tag}><b>Weiter</b></{tag.split()[0]}>", details=True)
    assert seen["held"]["why"] == "filled_details" and not sent


@pytest.mark.parametrize("over,result", [
    # The card's own picture reaches over half of it, so the click goes to the free part.
    ('<div style="position:absolute;left:0;top:0;width:300px;height:220px"></div>', "opened"),
    ('<div role="dialog" style="position:absolute;left:0;top:0;width:300px;height:220px">ログイン</div>', "covered"),
    ('<div style="position:absolute;left:0;top:0;width:300px;height:300px"></div>', "covered"),
    # The only free part is a button of its own.
    ('<div style="position:absolute;left:0;top:0;width:300px;height:220px"></div>'
     '<button onclick="sent.push(9)" style="position:absolute;left:0;top:220px;width:300px;height:80px">Save</button>', "covered"),
    # So is a text that the page makes pressable.
    ('<div style="position:absolute;left:0;top:0;width:300px;height:220px"></div>'
     '<div onpointerdown="1" style="cursor:pointer;position:absolute;left:0;top:220px;width:300px;height:80px">Reserve</div>', "covered"),
    ('<div popover id="pop" style="position:absolute;margin:0;left:0;top:0;width:300px;height:220px">メニュー</div><script>pop.showPopover()</script>', "covered"),
])
def test_a_covered_card_opens_only_through_its_own_free_part(over, result):
    covered_card(over, result)


@pytest.mark.parametrize("part", ['<div onclick="sent.push(9)" style="cursor:pointer;{at}">Reserve</div>', '<label style="{at}">Reserve</label>',
                                  '<div tabindex="0" style="{at}">♥</div>', '<div role="menuitem" style="{at}">Reserve</div>'])
def test_the_free_part_of_a_card_is_no_button_inside_it(part):
    covered_card('<div style="position:absolute;left:0;top:0;width:300px;height:220px"></div>', "covered",
                 part.format(at="position:absolute;left:0;top:220px;width:300px;height:80px"))


def covered_card(over, result, inside=""):
    from types import SimpleNamespace

    from nullion.plugins.browser_plugin import adaptive_browser
    from nullion.plugins.browser_plugin.browser_policy import BrowserPolicy

    async def step(page):
        listed = (await page.evaluate(adaptive_browser._CAPTURE))["actions"]
        target = next(row["target"] for row in listed if "カード" in str(row))
        action = SimpleNamespace(target=target, method="click", arguments=[])

        async def dispatch(work):
            return await work
        try:
            await adaptive_browser._action(page, action, BrowserPolicy(), dispatch)
            error = None
        except ValueError as failure:
            error = str(failure)
        return error, await page.evaluate("[opened, sent.includes(9)]")
    error, (opened, other) = asyncio.run(on_page(
        '<div style="position:relative;width:300px;height:300px"><div id="card" role="link" aria-label="カード" tabindex="0" onclick="opened++" '
        f'style="position:absolute;inset:0">{inside}</div>{over}</div><script>var opened = 0</script>', "/item", step))
    assert not other and opened == (result == "opened"), error
    assert error is None if result == "opened" else "covers this control" in error
