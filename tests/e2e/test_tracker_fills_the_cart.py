"""A tracker's match puts the named item in the cart of a made-up shop: once, after the alert, and it never buys."""
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from threading import Thread
import time

import pytest

pytestmark = pytest.mark.skipif(os.environ.get("NULLION_RUN_E2E") != "1", reason="Docker Chromium E2E")

CHAT = "web:alpha"
FORM = '<form method="post" action="{}"><input type="hidden" name="teil" value="7"><button>{}</button></form>'
# A form that only sends, without a field such as the quantity, is held back: nobody can see what it does.
CART = FORM.format("/x1", "駅前").replace('type="hidden"', 'type="number"')
BUY = FORM.format("/x2", "本町")
# Words for buying. What the button does shows only in its request.
TO_CART, AT_ONCE = FORM.format("/cart/add", "チケットを購入"), FORM.format("/tickets/7", "チケットを購入")

LAST = """<h1>ご注文内容</h1><ul><li>夜の部の券</li><li>1枚</li></ul><p>券 5,000円</p><p>手数料 300円</p><p>合計 5,300円</p><p>Visa 末尾 4242</p>
    <form method="post" action="/order/submit"><button>注文を確定する</button></form>"""
THANKS = "<h1>ありがとうございます</h1><p>注文番号 7731</p>"


@pytest.fixture
def shared_browser(tmp_path, monkeypatch):
    """A browser that stays open beside Nullion, as on the person's computer. An order needs its cart."""
    import subprocess
    from urllib.request import urlopen

    from playwright.sync_api import sync_playwright
    from tests.e2e.test_web_surface_contracts import _free_port

    with sync_playwright() as playwright:
        program = playwright.chromium.executable_path
    endpoint = f"http://127.0.0.1:{_free_port()}"
    browser = subprocess.Popen([program, "--headless=new", "--no-sandbox", "--no-first-run", f"--user-data-dir={tmp_path / 'browser'}",
                                f"--remote-debugging-port={endpoint.rsplit(':', 1)[1]}", "about:blank"])

    def answers():
        try:
            return bool(urlopen(endpoint + "/json/version", timeout=2).read())
        except OSError:
            return False

    assert wait_for(answers, 30)
    monkeypatch.setenv("NULLION_BROWSER_CDP_URL", endpoint)
    yield endpoint
    browser.terminate()
    browser.wait(20)


@pytest.fixture
def shop(tmp_path, monkeypatch):
    from nullion.chat_store import get_chat_store
    from nullion.live_tracking import LiveTrackerEngine, LiveTrackerStore
    from nullion.live_tracking_tools import register_live_tracker_tools
    from nullion.plugins.browser_plugin import register_browser_tools
    from nullion.prompt_injection import UNTRUSTED_TOOL_OUTPUT_BOUNDARY_END, UNTRUSTED_TOOL_OUTPUT_BOUNDARY_START
    from nullion.tools import ToolInvocation, ToolRegistry, ToolResult, ToolRiskLevel, ToolSideEffectClass, ToolSpec
    from tests.e2e.sent_request_answers import asked_requests, judged
    from tests.e2e.test_scheduled_report_completion import setup_runtime

    class Shop:
        buttons, presses, in_stock, cart_page = CART + BUY, ["駅前"], False, ""
        last_page, way_to_order, confirms = LAST, ["レジへ進む", "注文を確定する"], True

    class Site(BaseHTTPRequestHandler):
        def do_GET(self):
            body = ("<h1>かご</h1><p>" + (f"夜の部の券 {len(state.cart)}枚" if state.cart else "空です") + "</p>" + state.cart_page) if self.path == "/kago" else (
                f"<h1>夜の部の券</h1><p>5,000円</p>{state.buttons}")
            body = {"/checkout/last": state.last_page, "/thanks": THANKS}.get(self.path, body)
            self.send_response(200 if self.path in {"/", "/kago", "/checkout/last", "/thanks"} else 404)
            self.send_header("Content-Type", "text/html; charset=utf-8")
            self.end_headers()
            self.wfile.write(f"<!doctype html><title>店</title><main>{body}</main>".encode())

        def do_POST(self):
            self.rfile.read(int(self.headers.get("Content-Length") or 0))
            (state.cart if self.path in {"/x1", "/cart/add"} else state.orders).append(self.path)
            self.send_response(303)
            self.send_header("Location", "/thanks" if self.path == "/order/submit" else "/kago")
            self.end_headers()

        def log_message(self, *_):
            pass

    class Provider:
        model = "shop-fixture"

        def create(self, *, messages, tools=(), **_):
            if not tools:
                # Whether the page shows the item in the cart.
                seen = json.loads(messages[0]["content"][0]["text"])["observations"][0]
                if "item" in seen or "links" in seen:
                    # One entry of the list of what isn't wanted, or the box of the shop. Only the plain terms are fine.
                    clear = "メール" not in str(seen) and not any("保険あり" in text for text in seen.get("selected") or ())
                    return {"content": [{"type": "text", "text": json.dumps({"status": "matched", "summary": "ok", "evidence": [
                        {"step": 0, "pointer": "/text" if "links" in seen else "/item", "kind": "quote", "value": seen.get("text") or seen["item"]}]}
                        if clear else {"status": "no_match"})}]}
                if "places" in seen:
                    # What the last page says about the order. A page without one of these is no match.
                    found = [(role, at, row["text"]) for role, part in (("item", "夜の部の券"), ("number", "1枚"), ("total", "合計"), ("payment", "4242"),
                                                           ("price_each", "券 5,000円"), ("cost", "手数料"))
                             for at, row in enumerate(seen["places"]) if part in row["text"]]
                    return {"content": [{"type": "text", "text": json.dumps(
                        {"status": "matched", "summary": "ok", "evidence": [
                            {"step": 0, "pointer": f"/places/{at}/text", "kind": "quote", "value": text, "role": role} for role, at, text in found]}
                        if {"item", "number", "total", "payment"} <= {role for role, _, _ in found} else {"status": "no_match"})}]}
                text = seen["text"]
                if state.orders:
                    sure = state.confirms and "注文番号 7731" in text
                    return {"content": [{"type": "text", "text": json.dumps(
                        {"status": "matched", "summary": "注文番号 7731", "evidence": [
                            {"step": 0, "pointer": "/text", "kind": "quote", "value": "注文番号 7731"}]} if sure else {"status": "no_match"})}]}
                quote = f"夜の部の券 {len(state.cart)}枚"
                found = "かご" in text and quote in text
                return {"content": [{"type": "text", "text": json.dumps(
                    {"status": "matched", "summary": quote, "evidence": [{"step": 0, "pointer": "/text", "kind": "quote", "value": quote}]}
                    if found else {"status": "no_match"})}]}
            if tools[0]["name"] == "judge_sent_requests":
                return judged(messages, lambda row: (
                    "looks_up" if row["method"] == "GET" else "cart" if row["address"].endswith(("/x1", "/cart/add", "/tickets/7")) else "commits"))
            offered = {}
            for message in messages[1:-1]:
                if str(message["content"]).startswith(UNTRUSTED_TOOL_OUTPUT_BOUNDARY_START):
                    offered = {row["name"]: row["target"] for row in json.loads(
                        message["content"].removeprefix(UNTRUSTED_TOOL_OUTPUT_BOUNDARY_START)
                        .removesuffix(UNTRUSTED_TOOL_OUTPUT_BOUNDARY_END))}
            presses = state.way_to_order if any("Find the last page before the order" in str(m["content"]) for m in messages) else state.presses
            if not presses or presses[0] not in offered:
                name, value = "record_browser_evidence", {"goal_status": "answered", "next_action": "report", "observations": [
                    {"label": "券", "value": "夜の部の券", "quote": "夜の部の券"}]}
            else:
                name, value = "browser_control_action", {"target": offered[presses.pop(0)], "method": "click"}
            return {"content": [{"type": "tool_use", "id": "w", "name": name, "input": value}]}

    state = Shop()
    state.cart, state.orders, state.alerts = [], [], []
    server = ThreadingHTTPServer(("127.0.0.1", 0), Site)
    Thread(target=server.serve_forever, daemon=True).start()
    state.url = f"http://127.0.0.1:{server.server_port}/"
    monkeypatch.setenv("NULLION_BROWSER_BACKEND", "cdp" if os.environ.get("NULLION_BROWSER_CDP_URL") else "playwright")
    monkeypatch.setenv("NULLION_BROWSER_BLOCK_PRIVATE", "false")
    monkeypatch.setenv("NULLION_WORKSPACE_STORAGE_ROOT", str(tmp_path / "workspaces"))
    runtime = setup_runtime(tmp_path, monkeypatch)
    state.store = LiveTrackerStore(tmp_path / "runtime.db")
    registry, provider = ToolRegistry(), Provider()
    register_browser_tools(registry, model_client_getter=lambda: provider)
    registry.register(ToolSpec("stock_read", "Stock", ToolRiskLevel.LOW, ToolSideEffectClass.READ, False, 5),
                      lambda call: ToolResult(call.invocation_id, call.tool_name, "completed", {"open": state.in_stock}))
    register_live_tracker_tools(registry, runtime_store_getter=lambda: runtime.store)
    registry.live_tracker_store_path = state.store.path
    runtime.active_tool_registry, state.runtime = registry, runtime

    def deliver(job, text, notice_id):
        state.alerts.append((text, len(state.cart)))
        get_chat_store().save_message(CHAT, "bot", text, channel="web", channel_label="Web",
                                      metadata={"source": "live_tracker", "live_notice_id": notice_id})
        return True

    state.engine = LiveTrackerEngine(state.store, registry=registry, runtime_store=runtime.store, deliver=deliver,
                                     model_client=provider, tick_seconds=0.1)
    state.call = lambda tool, arguments, said, turn: registry.invoke(ToolInvocation(
        turn, tool, CHAT, arguments, capsule_id=turn, flow_context={"conversation_id": CHAT, "current_user_request": said}))
    yield state
    state.engine.stop()
    registry.run_cleanup_hooks()
    server.shutdown()
    server.server_close()


def track(shop, *, buying_button=False, buy=False, limits=None):
    from datetime import datetime, timedelta, timezone

    from nullion.live_tracking_choices import expiry_choice_reply

    made = shop.call("create_live_tracker", {
        "name": "夜の部", "duration_seconds": 600, "interval_seconds": 5, "probe": [{"tool_name": "stock_read", "arguments": {}}],
        "matcher": {"kind": "structured", "summary": "券が出ました。", "conditions": [{"step": 0, "pointer": "/open", "op": "equals", "value": True}]},
        "cart_step": {"item": "夜の部の券 1枚", "url": shop.url, "asked_words": "かごに入れて", "offer_purchase": buy, **({"buy_limits": limits} if limits else {})},
    }, "券が出たら、かごに入れて知らせて", "t1")
    assert made.status == "completed" and made.output["cart_step"]["state"] == "waiting", made
    if buying_button or limits:
        # The chat reads the number itself, before any model.
        shop.runtime.store.add_conversation_event({"event_type": "conversation.chat_turn", "conversation_id": CHAT, "turn_id": "t1",
                                                   "user_message": "券が出たら、かごに入れて知らせて", "assistant_reply": made.output["action_receipt"]["must_say"],
                                                   "created_at": (datetime.now(timezone.utc) - timedelta(minutes=1)).isoformat()})
        assert expiry_choice_reply(shop.runtime, prompt="1", conversation_id=CHAT, principal_id=CHAT, came_at=datetime.now(timezone.utc))
    shop.engine.start()
    return made.output["id"]


def wait_for(condition, seconds=90):
    end = time.monotonic() + seconds
    while time.monotonic() < end and not condition():
        time.sleep(0.1)
    return condition()


def test_the_item_is_in_the_cart_once_and_nothing_was_bought(shop):
    ident = track(shop)
    assert wait_for(lambda: shop.store.get(ident)["checks"] >= 1, 30) and not shop.cart and not shop.alerts
    shop.in_stock = True
    assert wait_for(lambda: len(shop.alerts) == 2), (shop.alerts, shop.store.cart_step(ident))
    (alert, before), (result, after) = shop.alerts
    assert "券が出ました" in alert and before == 0 and "夜の部の券 1枚" in result and after == 1, shop.alerts
    assert shop.store.cart_step(ident)["state"] == "done"
    # It sells out and comes back. The alert comes again, the cart stays as it is.
    shop.in_stock = False
    checks = shop.store.get(ident)["checks"]
    assert wait_for(lambda: shop.store.get(ident)["checks"] > checks + 1, 30)
    shop.in_stock = True
    assert wait_for(lambda: len(shop.alerts) == 3, 30)
    time.sleep(3)
    assert shop.cart == ["/x1"] and not shop.orders and len(shop.alerts) == 3


def test_a_button_that_buys_stays_unpressed_and_the_person_hears_it(shop):
    shop.buttons, shop.presses, shop.in_stock = BUY, ["本町"], True
    ident = track(shop)
    assert wait_for(lambda: len(shop.alerts) == 2), (shop.alerts, shop.store.cart_step(ident))
    assert not shop.orders and not shop.cart and "buy or reserve" in shop.alerts[1][0], shop.alerts
    assert shop.url in shop.alerts[1][0] and shop.store.cart_step(ident)["state"] in {"not_done", "unclear"}


def test_after_a_yes_one_buying_button_leads_to_the_cart_and_the_next_one_stays(shop):
    shop.buttons, shop.cart_page, shop.in_stock = TO_CART, FORM.format("/cart/add", "チケットを購入"), True
    # The first choice is always held, so that a cart button would be used. The third one is on the cart page.
    shop.presses = ["チケットを購入"] * 3
    ident = track(shop, buying_button=True)
    assert wait_for(lambda: len(shop.alerts) == 2), (shop.alerts, shop.store.cart_step(ident))
    assert shop.cart == ["/cart/add"] and not shop.orders and not shop.presses, (shop.cart, shop.orders, shop.presses)
    assert shop.store.cart_step(ident)["state"] == "done" and "チケットを購入" in shop.alerts[1][0], shop.alerts


@pytest.mark.parametrize("buttons,yes,state,words", [
    # The model calls this request a cart. Its address doesn't, so it stays here.
    (AT_ONCE, True, "not_done", "nothing was sent"),
    (TO_CART, False, None, "buy or reserve"),
    (TO_CART + "<p>Visa •••• 4242</p>", True, None, "buy or reserve"),
    (TO_CART + "<button>1-Click</button>", True, None, "buy or reserve"),
    (FORM.format("/order/submit", "チケットを購入"), True, None, "buy or reserve"),
])
def test_a_buying_button_that_may_do_more_changes_nothing(shop, buttons, yes, state, words):
    shop.buttons, shop.presses, shop.in_stock = buttons, ["チケットを購入"] * 2, True
    ident = track(shop, buying_button=yes)
    assert wait_for(lambda: len(shop.alerts) == 2), (shop.alerts, shop.store.cart_step(ident))
    assert not shop.cart and not shop.orders and words in shop.alerts[1][0] and shop.url in shop.alerts[1][0], shop.alerts
    assert shop.store.cart_step(ident)["state"] in ({state} if state else {"not_done", "unclear"})


def offered(shop):
    """The card with the final price. Nothing was ordered to get it."""
    shop.in_stock, shop.cart_page = True, '<a href="/checkout/last">レジへ進む</a>'
    ident = track(shop, buy=True)
    assert wait_for(lambda: len(shop.alerts) == 3, 180), (shop.alerts, shop.store.cart_step(ident))
    assert shop.cart == ["/x1"] and not shop.orders
    return ident, shop.alerts[2][0]


def answer(shop, number, card):
    from nullion.live_tracking_choices import expiry_choice_reply

    return expiry_choice_reply(shop.runtime, prompt=number, conversation_id=CHAT, principal_id=CHAT,
                               reply_context={"reply_to_message_id": "9", "reply_to_text": card, "reply_to_own_bot": True})


def test_the_persons_1_below_the_final_price_orders_exactly_once(shared_browser, shop):
    _, card = offered(shop)
    assert "合計 5,300円" in card and "夜の部の券" in card and "4242" in card and "1. Buy now" in card, card
    assert answer(shop, "1", card)
    assert wait_for(lambda: len(shop.alerts) == 4), shop.alerts
    assert shop.orders == ["/order/submit"] and "7731" in shop.alerts[3][0] and "Ordered" in shop.alerts[3][0], (shop.orders, shop.alerts)
    assert answer(shop, "1", card)
    time.sleep(5)
    assert shop.orders == ["/order/submit"] and len(shop.alerts) == 4, (shop.orders, shop.alerts)


def test_a_price_that_changed_after_the_card_orders_nothing(shared_browser, shop):
    _, card = offered(shop)
    shop.last_page = LAST.replace("5,300", "6,300")
    assert answer(shop, "1", card)
    assert wait_for(lambda: len(shop.alerts) == 4), shop.alerts
    assert not shop.orders and "Nothing was ordered" in shop.alerts[3][0] and "6,300" in shop.alerts[3][0], (shop.orders, shop.alerts)


def test_without_a_1_nothing_is_ordered(shared_browser, shop):
    _, card = offered(shop)
    assert "order nothing" in answer(shop, "2", card)[0]
    time.sleep(5)
    assert not shop.orders and len(shop.alerts) == 3


def test_an_order_without_a_confirmation_is_told_and_not_repeated(shared_browser, shop):
    _, card = offered(shop)
    shop.confirms = False
    assert answer(shop, "1", card)
    assert wait_for(lambda: len(shop.alerts) == 4), shop.alerts
    time.sleep(5)
    assert shop.orders == ["/order/submit"] and "check your orders" in shop.alerts[3][0], (shop.orders, shop.alerts)


@pytest.mark.parametrize("page", [
    LAST.replace("5,300円", ""), LAST + '<form><input name="cardnumber" autocomplete="cc-number"></form>',
    LAST.replace("注文を確定する", "続ける")])
def test_a_last_page_that_isnt_clear_gives_no_card(shared_browser, shop, page):
    shop.last_page, shop.way_to_order = page, ["レジへ進む", "続ける" if "続ける" in page else "注文を確定する"]
    _, told = offered(shop)
    assert "finish the order yourself" in told and "1. " not in told and shop.url in told, told


LIMITS = {"count": 1, "max_total": "5500 JPY", "not_to_buy": ["駐車券"]}
TERMS = LAST.replace("<button>注文", '<label><input type="checkbox" name="terms" required>利用規約に同意する</label><button>注文')


COVER = LAST.replace("<button>注文", '<label><input type="radio" name="cover"{}>保険あり</label><label><input type="radio" name="cover"{}>保険なし</label><button>注文')
OWN_COVER = LAST.replace("<button>注文", '<div role="radiogroup"><span role="radio">保険あり</span><span role="radio">保険なし</span></div><button>注文')


@pytest.mark.parametrize("page", [LAST, TERMS, COVER.format("", " checked")])
def test_within_limits_set_ahead_it_is_ordered_once_without_a_card(shared_browser, shop, page):
    shop.last_page, shop.in_stock, shop.cart_page = page, True, '<a href="/checkout/last">レジへ進む</a>'
    track(shop, limits=LIMITS)
    assert wait_for(lambda: len(shop.alerts) == 3, 240), shop.alerts
    time.sleep(5)
    assert shop.orders == ["/order/submit"] and len(shop.alerts) == 3, (shop.orders, shop.alerts)
    told = shop.alerts[2][0]
    assert "Ordered" in told and "7731" in told and "5,500.00 JPY" in told and "5,300円" in told and ("利用規約" in told) == (page is TERMS), told


@pytest.mark.parametrize("page,limits,words", [
    (LAST, {"max_total": "5200 JPY"}, "over your limit"),
    (LAST, {"not_to_buy": ["夜の部"]}, "don't want"),
    (LAST.replace("合計", "小計 9,900円</p><p>合計"), {}, "higher amount"),
    (LAST.replace("<p>合計", "<p>保険 200円</p><p>合計"), {}, "couldn't place"),
    (TERMS.replace("利用規約に同意する", "利用規約とお得なメールに同意する"), {}, "ordinary terms"),
    (COVER.format(" checked", ""), {}, "without extras"), (OWN_COVER, {}, "can't tell whether"),
])
def test_outside_the_limits_the_card_asks_first(shared_browser, shop, page, limits, words):
    shop.last_page, shop.in_stock, shop.cart_page = page, True, '<a href="/checkout/last">レジへ進む</a>'
    track(shop, limits={**LIMITS, **limits})
    assert wait_for(lambda: len(shop.alerts) == 3, 240), shop.alerts
    time.sleep(3)
    assert not shop.orders and words in shop.alerts[2][0] and "1. Buy now" in shop.alerts[2][0], (shop.orders, shop.alerts)


def test_a_shop_that_would_order_before_it_shows_a_total_gets_no_order(shared_browser, shop):
    # The cart's own button sends the order. No page with a total ever comes before it.
    shop.in_stock, shop.cart_page, shop.way_to_order = True, FORM.format("/order/submit", "注文を確定する"), ["注文を確定する"]
    track(shop, limits=LIMITS)
    assert wait_for(lambda: len(shop.alerts) == 3, 240), shop.alerts
    time.sleep(3)
    assert not shop.orders and "finish the order yourself" in shop.alerts[2][0], (shop.orders, shop.alerts)
