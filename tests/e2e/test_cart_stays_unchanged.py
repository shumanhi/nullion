"""A visit that only looks something up changes no cart, whatever the button says. Seen on a real shop on 2026-12-28."""
import asyncio
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from threading import Thread
import time

import pytest

pytestmark = pytest.mark.skipif(os.environ.get("NULLION_RUN_E2E") != "1", reason="Docker Chromium E2E")

# No button, address or field names a cart. The page also sends something while it loads, which is no press.
LOADS = "<script>fetch('/loads', {method: 'POST'})</script>"
SEND = "fetch('/x1', {method: 'POST', body: JSON.stringify({teil: 7})})"
PAGES = {
    "request": f"""<button onclick="{SEND}.catch(() => 0)">駅前店</button>""",
    "form": '<form method="post" action="/x1"><input aria-label="数" name="teil" value="1"><button>駅前店</button></form>',
    # The page shows the result at once and sends afterwards, without a new document.
    "view": f"""<button onclick="history.pushState(0, '', '/v'); out.textContent = '在庫 3点'; {SEND}.catch(() => 0)">駅前店</button>""",
    # The request leaves long after the press. The next press shows something of its own.
    "late": f"""<button onclick="setTimeout(() => {SEND}.catch(() => 0), 2500)">駅前店</button>
        <button onclick="out.textContent = '在庫 3点'">在庫</button>""",
    "both": f"""<form method="post" action="/book"><input aria-label="数" name="teil" value="1">
        <button onclick="{SEND}.catch(() => 0)">駅前店</button></form>""",
}
ADD = ("fetch('/cart/add', {method: 'POST', body: new URLSearchParams({id: 7})}).then(() => { out.textContent = 'Cart: 1'; })"
       ".catch(() => 0)")
BUY = {
    "button": f'<button onclick="{ADD}">Buy <span>tickets</span></button>',
    "link": f'<a href="#" onclick="{ADD}; return false">Buy tickets</a>',
    "sends_form": '<form method="post" action="/cart/add"><input type="hidden" name="id" value="7"><button>Buy tickets</button></form>',
    "other_request": f'<button onclick="{SEND}.catch(() => 0)">Buy tickets</button>',
    "pay": f'<button onclick="{ADD}">Buy tickets and pay</button>',
    "wallet": f'<button class="apple-pay-button" onclick="{ADD}">Buy tickets</button>',
    "order_form": '<form method="post" action="/order/submit"><button>Buy tickets</button></form>',
    "card_in_frame": f"""<button onclick="{ADD}">Buy tickets</button><iframe srcdoc='<input autocomplete="cc-number">'></iframe>""",
    "one_click": f'<button onclick="{ADD}">Buy tickets</button><button>1-Click</button>',
    "two": f'<button onclick="{SEND}.catch(() => 0)">Buy tickets</button><button onclick="{ADD}">Add to cart</button>',
}
PAGES.update(BUY)


def visit(tmp_path, monkeypatch, kind, effect, *, asked=False, wait=0.0, presses=("駅前店",), one=False):
    from nullion.plugins.browser_plugin.adaptive_browser import run_adaptive_browser_task
    from nullion.plugins.browser_plugin.browser_policy import BrowserPolicy
    from nullion.plugins.browser_plugin.browser_use_adapter import BrowserTask
    from nullion.prompt_injection import UNTRUSTED_TOOL_OUTPUT_BOUNDARY_END, UNTRUSTED_TOOL_OUTPUT_BOUNDARY_START
    from tests.e2e.sent_request_answers import asked_requests, judged

    visits, told, questions = [], [], []

    class Shop(BaseHTTPRequestHandler):
        def answer(self):
            if not self.path.startswith(("/api/session", "/favicon")):  # The worker asks whether this is one of its own pages.
                visits.append(f"{self.command} {self.path}")
            self.rfile.read(int(self.headers.get("Content-Length") or 0))
            self.send_response(200)
            self.send_header("Content-Type", "text/html; charset=utf-8")
            self.end_headers()
            self.wfile.write(f"<!doctype html><title>店</title><main><h1>鍋</h1><p>2,980円</p>{PAGES[kind]}<p id='out'></p></main>{LOADS}".encode())

        do_GET = do_POST = answer

        def log_message(self, *_):
            pass

    class Provider:
        model = "cart-fixture"

        def create(self, *, messages, tools, **_):
            if tools[0]["name"] == "judge_sent_requests":
                questions.append(asked_requests(messages))
                time.sleep(wait)
                if effect == "fails_once" and len(questions) == 1:
                    raise OSError("no provider")
                return judged(messages, "looks_up" if effect == "fails_once" else effect)
            context = messages[-1]["content"]
            state, _ = json.JSONDecoder().raw_decode(context[context.index('{"page"'):])
            told.append(state.get("prior") or {})
            offered = {}
            for message in messages[1:-1]:
                if message["content"].startswith(UNTRUSTED_TOOL_OUTPUT_BOUNDARY_START):
                    offered = {row["name"]: row["target"] for row in json.loads(
                        message["content"].removeprefix(UNTRUSTED_TOOL_OUTPUT_BOUNDARY_START)
                        .removesuffix(UNTRUSTED_TOOL_OUTPUT_BOUNDARY_END))}
            if len(told) <= len(presses):
                name, value = "browser_control_action", {"target": offered[presses[len(told) - 1]], "method": "click"}
            else:
                name, value = "record_browser_evidence", {"goal_status": "answered", "next_action": "report", "observations": [
                    {"label": "値段", "value": "2,980円", "quote": "2,980円"}]}
            return {"content": [{"type": "tool_use", "id": str(len(told)), "name": name, "input": value}]}

    monkeypatch.setenv("NULLION_HOME", str(tmp_path / "state"))
    monkeypatch.setenv("NULLION_WORKSPACE_STORAGE_ROOT", str(tmp_path / "workspaces"))
    monkeypatch.delenv("NULLION_BROWSER_NAVIGATION_ENGINE", raising=False)
    with ThreadingHTTPServer(("127.0.0.1", 0), Shop) as server:
        Thread(target=server.serve_forever, daemon=True).start()
        try:
            policy = BrowserPolicy()
            policy.block_private = False
            shop = f"http://127.0.0.1:{server.server_port}/"
            out = asyncio.run(run_adaptive_browser_task(
                BrowserTask(task="在庫を調べる", url=shop, max_steps=4, fills_cart=asked, one_cart_press=shop if one else None),
                client=Provider(), principal_id="fixture", policy=policy, browser_mode="headless", timeout=60))
        finally:
            server.shutdown()
    assert [row["value"] for row in out["observations"]] == ["2,980円"], out
    assert "POST /loads" in visits, visits
    return [row for row in visits if row not in {"GET /", "POST /loads"}], told, questions, out


@pytest.mark.parametrize("kind", ["request", "form"])
@pytest.mark.parametrize("effect,asked,leaves", [("cart", False, False), ("cart", True, True), ("looks_up", False, True),
                                                 ("commits", True, False), ("cannot_tell", False, False)])
def test_a_press_sends_only_what_looks_something_up_or_was_asked_for(tmp_path, monkeypatch, kind, effect, asked, leaves):
    sent, told, questions, out = visit(tmp_path, monkeypatch, kind, effect, asked=asked)
    assert sent == (["POST /x1"] if leaves else []) and len(questions) == 1, (sent, questions, out)
    assert questions[0]["control"]["name"] == "駅前店"
    assert ("Not done" in told[1].get("error", "")) is not leaves, told
    assert ("cart_left_unchanged" in out) is (effect == "cart" and not leaves), out
    assert bool(out.get("press_left_to_person")) is (effect in {"commits", "cannot_tell"}), out
    assert bool(out.get("may_have_submitted")) is (kind == "form" and leaves), out


def test_a_slow_answer_harms_neither_the_press_nor_the_page(tmp_path, monkeypatch):
    sent, told, _, _ = visit(tmp_path, monkeypatch, "form", "looks_up", wait=6)
    assert sent == ["POST /x1"] and "error" not in told[1], (sent, told)


def test_a_view_that_changed_counts_although_its_request_stayed_here(tmp_path, monkeypatch):
    sent, told, _, out = visit(tmp_path, monkeypatch, "view", "cart")
    assert sent == [] and told[1]["state_changed"] is True and "change a cart" in told[1]["not_sent"], told
    assert "cart_left_unchanged" in out


def test_a_late_request_does_not_fail_the_next_step(tmp_path, monkeypatch):
    sent, told, _, out = visit(tmp_path, monkeypatch, "late", "cart", presses=("駅前店", "在庫"))
    assert sent == [] and told[2]["state_changed"] is True and "error" not in told[2], told


def test_a_form_that_left_is_never_forgotten_for_a_request_that_did_not(tmp_path, monkeypatch):
    sent, _, _, out = visit(tmp_path, monkeypatch, "both", lambda row: "cart" if row["address"].endswith("/x1") else "looks_up")
    assert sent == ["POST /book"] and out["may_have_submitted"] is True, (sent, out)


def test_a_failed_check_sends_nothing_and_the_press_can_be_tried_once_more(tmp_path, monkeypatch):
    sent, told, questions, out = visit(tmp_path, monkeypatch, "form", "fails_once", presses=("駅前店", "駅前店"))
    assert sent == ["POST /x1"] and len(questions) == 2, (sent, told)
    assert "tried once more" in told[1]["error"] and "press_left_to_person" not in out, (told, out)


@pytest.mark.parametrize("kind", ["button", "link", "sends_form"])
def test_one_buy_button_may_lead_to_the_cart_after_a_yes(tmp_path, monkeypatch, kind):
    sent, told, _, out = visit(tmp_path, monkeypatch, kind, "cart", asked=True, one=True, presses=("Buy tickets", "Buy tickets"))
    assert "only puts the item in the cart" in told[1]["error"], told
    assert sent == ["POST /cart/add"] and "press_left_to_person" not in out, (sent, told, out)
    assert out["cart_press"] == {"control": "Buy tickets", "used": True, "reason": "cart_changed"}


def test_a_page_after_the_one_press_cannot_order_while_it_loads(tmp_path, monkeypatch):
    monkeypatch.setitem(PAGES, "sends_form", BUY["sends_form"] + """<script>if (location.pathname !== '/')
        fetch('/orders/submit', {method: 'POST'}).catch(() => 0)</script>""")
    sent, _, _, out = visit(tmp_path, monkeypatch, "sends_form", "cart", asked=True, one=True, presses=("Buy tickets", "Buy tickets"))
    assert sent == ["POST /cart/add"] and out["cart_press"]["reason"] == "cart_changed", (sent, out)
    assert "press_left_to_person" not in out, out


def test_a_plain_cart_button_is_used_instead(tmp_path, monkeypatch):
    sent, _, _, out = visit(tmp_path, monkeypatch, "two", "cart", asked=True, one=True, presses=("Buy tickets", "Add to cart"))
    assert sent == ["POST /cart/add"] and out["cart_press"]["used"] is False, (sent, out)


def test_the_one_press_sends_nothing_that_does_not_name_a_cart(tmp_path, monkeypatch):
    sent, _, questions, out = visit(tmp_path, monkeypatch, "other_request", "cart", asked=True, one=True, presses=("Buy tickets", "Buy tickets"))
    assert sent == [] and not questions and out["cart_press"]["reason"] == "nothing_sent" and out["press_left_to_person"], (sent, out)


@pytest.mark.parametrize("kind,one,reason", [("button", False, None), ("pay", True, "unclear_button"), ("wallet", True, "unclear_button"),
                                             ("order_form", True, "unclear_button"), ("card_in_frame", True, "payment_on_page"),
                                             ("one_click", True, "payment_on_page")])
def test_every_other_buy_button_stays_held(tmp_path, monkeypatch, kind, one, reason):
    name = "Buy tickets and pay" if kind == "pay" else "Buy tickets"
    sent, _, _, out = visit(tmp_path, monkeypatch, kind, "cart", asked=True, one=one, presses=(name,))
    assert sent == [] and out["press_left_to_person"], (sent, out)
    assert (out.get("cart_press") or {}).get("reason") == reason and not (out.get("cart_press") or {}).get("used"), out
