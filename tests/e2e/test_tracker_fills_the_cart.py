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


@pytest.fixture
def shop(tmp_path, monkeypatch):
    from nullion.live_tracking import LiveTrackerEngine, LiveTrackerStore
    from nullion.live_tracking_tools import register_live_tracker_tools
    from nullion.plugins.browser_plugin import register_browser_tools
    from nullion.prompt_injection import UNTRUSTED_TOOL_OUTPUT_BOUNDARY_END, UNTRUSTED_TOOL_OUTPUT_BOUNDARY_START
    from nullion.tools import ToolInvocation, ToolRegistry, ToolResult, ToolRiskLevel, ToolSideEffectClass, ToolSpec
    from tests.e2e.sent_request_answers import asked_requests, judged
    from tests.e2e.test_scheduled_report_completion import setup_runtime

    class Shop:
        buttons, press, in_stock = CART + BUY, "駅前", False

    class Site(BaseHTTPRequestHandler):
        def do_GET(self):
            body = ("<h1>かご</h1><p>" + (f"夜の部の券 {len(state.cart)}枚" if state.cart else "空です") + "</p>") if self.path == "/kago" else (
                f"<h1>夜の部の券</h1><p>5,000円</p>{state.buttons}")
            self.send_response(200 if self.path in {"/", "/kago"} else 404)
            self.send_header("Content-Type", "text/html; charset=utf-8")
            self.end_headers()
            self.wfile.write(f"<!doctype html><title>店</title><main>{body}</main>".encode())

        def do_POST(self):
            self.rfile.read(int(self.headers.get("Content-Length") or 0))
            (state.cart if self.path == "/x1" else state.orders).append(self.path)
            self.send_response(303)
            self.send_header("Location", "/kago")
            self.end_headers()

        def log_message(self, *_):
            pass

    class Provider:
        model = "shop-fixture"

        def create(self, *, messages, tools=(), **_):
            if not tools:
                # Whether the page shows the item in the cart.
                text = json.loads(messages[0]["content"][0]["text"])["observations"][0]["text"]
                quote = f"夜の部の券 {len(state.cart)}枚"
                found = "かご" in text and quote in text
                return {"content": [{"type": "text", "text": json.dumps(
                    {"status": "matched", "summary": quote, "evidence": [{"step": 0, "pointer": "/text", "kind": "quote", "value": quote}]}
                    if found else {"status": "no_match"})}]}
            if tools[0]["name"] == "judge_sent_requests":
                return judged(messages, lambda row: "cart" if row["address"].endswith("/x1") else "commits")
            offered = {}
            for message in messages[1:-1]:
                if str(message["content"]).startswith(UNTRUSTED_TOOL_OUTPUT_BOUNDARY_START):
                    offered = {row["name"]: row["target"] for row in json.loads(
                        message["content"].removeprefix(UNTRUSTED_TOOL_OUTPUT_BOUNDARY_START)
                        .removesuffix(UNTRUSTED_TOOL_OUTPUT_BOUNDARY_END))}
            if state.pressed:
                name, value = "record_browser_evidence", {"goal_status": "answered", "next_action": "report", "observations": [
                    {"label": "券", "value": "夜の部の券", "quote": "夜の部の券"}]}
            else:
                state.pressed = True
                name, value = "browser_control_action", {"target": offered[state.press], "method": "click"}
            return {"content": [{"type": "tool_use", "id": "w", "name": name, "input": value}]}

    state = Shop()
    state.cart, state.orders, state.alerts, state.pressed = [], [], [], False
    server = ThreadingHTTPServer(("127.0.0.1", 0), Site)
    Thread(target=server.serve_forever, daemon=True).start()
    state.url = f"http://127.0.0.1:{server.server_port}/"
    monkeypatch.setenv("NULLION_BROWSER_BACKEND", "playwright")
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

    def deliver(job, text, notice_id):
        state.alerts.append((text, len(state.cart)))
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


def track(shop):
    made = shop.call("create_live_tracker", {
        "name": "夜の部", "duration_seconds": 600, "interval_seconds": 5, "probe": [{"tool_name": "stock_read", "arguments": {}}],
        "matcher": {"kind": "structured", "summary": "券が出ました。", "conditions": [{"step": 0, "pointer": "/open", "op": "equals", "value": True}]},
        "cart_step": {"item": "夜の部の券 1枚", "url": shop.url, "asked_words": "かごに入れて"},
    }, "券が出たら、かごに入れて知らせて", "t1")
    assert made.status == "completed" and made.output["cart_step"]["state"] == "waiting", made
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
    shop.buttons, shop.press, shop.in_stock = BUY, "本町", True
    ident = track(shop)
    assert wait_for(lambda: len(shop.alerts) == 2), (shop.alerts, shop.store.cart_step(ident))
    assert not shop.orders and not shop.cart and "buy or reserve" in shop.alerts[1][0], shop.alerts
    assert shop.url in shop.alerts[1][0] and shop.store.cart_step(ident)["state"] in {"not_done", "unclear"}
