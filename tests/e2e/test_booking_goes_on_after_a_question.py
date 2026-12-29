"""A booking asks for a missing detail, goes on in the same tab and waits for a confirmation before the last press."""

import json
import os
import re
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import pytest

from tests.e2e.test_quoted_reply_review_and_cleanup import isolate, text
from tests.workflow_provider_protocol import is_tool_scope_request, workflow_provider_reply

pytestmark = pytest.mark.skipif(os.environ.get("NULLION_RUN_E2E") != "1", reason="Docker E2E")

# The address changes at once. The form follows later, inside a component, as on many booking sites.
PAGE = b"""<main><button id="slot">13:00</button><p id="more"></p></main><script>
document.querySelector('#slot').onclick = () => {
  history.pushState({}, '', '/checkout');
  document.querySelector('main').innerHTML = '<booking-form></booking-form>';
  setTimeout(() => {
    const root = document.querySelector('booking-form').attachShadow({mode: 'open'});
    root.innerHTML = `<p>Reservado 10 minutos. Total 43.20</p>
      <label>Tel <input type="tel" id="tel" required></label>
      <label>Nombre <input id="first" required></label>
      <label>Apellido <input id="last" style="opacity:0" onfocus="this.style.opacity=1" required></label>
      <label>Personas <select id="people"><option>1 persona</option><option>2 personas</option></select></label>
      <button type="button" id="book">Reservar</button><p id="receipt"></p>`;
    const value = id => root.querySelector(id).value;
    root.querySelector('#book').onclick = () => fetch('/book', {method: 'POST', body:
      JSON.stringify([value('#tel'), value('#first'), value('#last')])}).then(() => {
        root.querySelector('#receipt').textContent = 'Confirmado BK-42'; });
  }, 1200);
};
</script>"""


class Booking:
    """The site, the app and a scripted model. Only the provider's answers are made up."""

    def __init__(self, tmp_path, monkeypatch):
        from nullion.agent_orchestrator import AgentOrchestrator
        from nullion.plugins.browser_plugin import register_browser_tools
        from nullion.preferences import save_preferences
        from nullion.tools import ToolRegistry
        from nullion.web_app import create_app

        self.runtime = isolate(tmp_path, monkeypatch)
        save_preferences({"outbound_request_mode": "allow_all"})
        for name, value in {
            "NULLION_CODE_MODE": "off", "NULLION_BROWSER_BACKEND": "playwright", "NULLION_BROWSER_HEADLESS": "true",
            "NULLION_BROWSER_BLOCK_PRIVATE": "false", "NULLION_TASK_DECOMPOSITION_ENABLED": "0",
            "NULLION_MULTI_AGENT_ENABLED": "0", "NULLION_SKILL_LEARNING_ENABLED": "0",
        }.items():
            monkeypatch.setenv(name, value)
        visits, bookings = self.visits, self.bookings = [], []
        self.steps, self.seen = [], []
        self.link, self.scope_decision, self.scope_calls, self.offered = {}, None, 0, []

        class Site(BaseHTTPRequestHandler):
            def do_GET(self):
                if "favicon" not in self.path and self.path != "/api/session":  # The check for Nullion's own server.
                    visits.append(self.path)
                self.send_response(200)
                self.send_header("Content-Type", "text/html; charset=utf-8")
                self.end_headers()
                self.wfile.write(PAGE)

            def do_POST(self):
                bookings.append(json.loads(self.rfile.read(int(self.headers["Content-Length"]))))
                self.send_response(200)
                self.end_headers()

            def log_message(self, *_args):
                pass

        self.site = ThreadingHTTPServer(("127.0.0.1", 0), Site)
        threading.Thread(target=self.site.serve_forever, daemon=True).start()
        self.url = f"http://localhost:{self.site.server_port}/times"
        self.registry = ToolRegistry()
        register_browser_tools(self.registry, model_client_getter=lambda: self)
        self.app = create_app(self.runtime, AgentOrchestrator(model_client=self), self.registry)

    def create(self, **kwargs):
        if self.scope_decision is not None and is_tool_scope_request(kwargs):
            self.scope_calls += 1
            return text(json.dumps(self.scope_decision))
        if (auxiliary := workflow_provider_reply(kwargs, completion=True, action=True)) is not None:
            return auxiliary
        if not kwargs.get("tools"):
            return text("{}")
        if str(kwargs.get("system")).startswith("Classify whether the current user message should link"):
            return {"stop_reason": "tool_use", "content": [{
                "type": "tool_use", "id": "link", "name": kwargs["tools"][0]["name"], "input": {
                    "relationship": "follow_up", "effect": self.effect, "confidence": 1.0,
                    "target_index": 0, "target_is_explicit": True,
                    "background_reference": None, "plausible_target_indexes": [0], **self.link}}]}
        self.offered.append(json.dumps(kwargs["tools"], ensure_ascii=False, default=str))
        self.seen.append(json.dumps([kwargs.get("system"), kwargs["messages"]], ensure_ascii=False, default=str))
        if not self.steps:
            return text("Sin más pasos.")
        step = self.steps.pop(0)
        if isinstance(step, str):
            return text(step)
        name, arguments = step
        return {"stop_reason": "tool_use", "content": [{
            "type": "tool_use", "id": f"{name}-{len(self.seen)}", "name": name,
            "input": arguments() if callable(arguments) else arguments}]}

    def say(self, client, message, steps, effect="continue"):
        self.effect = effect
        self.steps[:], self.seen[:], self.offered[:] = steps, [], []
        body = client.post("/api/chat", json={"conversation_id": "web:booking", "text": message}).json()
        self.turn = self.runtime.store.list_recent_conversation_events(
            "web:booking", event_type="conversation.chat_turn")[-1]
        assert not self.steps, (self.steps, body, self.results()[-3:])
        return body["text"]

    def results(self, name=None):
        return [row for row in self.turn["tool_results"] if name in (None, row["tool_name"])]

    def close(self):
        self.registry.run_cleanup_hooks()
        self.site.shutdown()
        self.site.server_close()


@pytest.fixture
def booking(tmp_path, monkeypatch):
    made = Booking(tmp_path, monkeypatch)
    yield made
    made.close()


TOOLS = ["browser_snapshot", "browser_click_element", "browser_type_field"]
SCOPE = ("request_tool_scope", {
    "capabilities": ["web"], "tool_names": TOOLS, "required_tool_names": TOOLS,
    "required_outcomes": [{"id": "booking", "description": "Reservar a las 13:00", "kind": "action"}]})
PRESS = ("browser_click_element", {"role": "button", "name": "Reservar", "observe_after": {"ready_text": "BK-42"}})
CARD = ("request_tool_scope", {"capabilities": ["web"], "tool_names": TOOLS, "browser_action_confirmation": {
    "question": "Formulario listo.", "continue_label": "Reservar a las 13:00 por 43.20"}})


def field(label, value):
    return "browser_type_field", {"label": label, "text": value}


def start(booking, client):
    """The first message: open the page, choose the time, fill in what is known and ask for the rest."""
    question = "¿Qué apellido pongo?"
    answer = booking.say(client, "Reserva a las 13:00.", [
        SCOPE, ("browser_snapshot", {"url": booking.url}),
        ("browser_click_element", {"role": "button", "name": "13:00", "observe_after": {}}),
        field("Tel", "555 0100"), field("Nombre", "Ana"),
        ("request_tool_scope", {"capabilities": ["web"], "tool_names": TOOLS, "browser_details_question": question})])
    assert question in answer
    # One look after the press shows the form that is drawn later, with what is required.
    form = booking.results("browser_click_element")[0]["output"]["snapshot"]["elements"]
    assert [row["label"] for row in form if row.get("required")] == ["Tel", "Nombre", "Apellido"]
    assert "work in one tab with the native browser tools" in booking.seen[-1]
    return booking.results("browser_type_field")[-1]["output"]["session_id"]


def test_the_answer_continues_in_the_same_tab_and_the_last_press_waits_for_a_confirmation(booking):
    from fastapi.testclient import TestClient

    with TestClient(booking.app) as client:
        tab = start(booking, client)
        card = booking.say(client, "Vega", [SCOPE, ("browser_snapshot", {}), field("Apellido", "Vega"), PRESS, CARD])
        assert "still open in the same tab" in booking.seen[0]
        assert "1." in card and "43.20" in card, card
        assert {row["output"]["session_id"] for row in booking.results() if row["output"].get("session_id")} == {tab}
        # The press was asked for without a confirmation. Nothing was sent.
        held = booking.results("browser_click_element")[0]
        assert held["output"]["failure_reason"] == "confirmation_required" and held["output"]["filled_fields"] == ["Tel"]
        assert booking.bookings == [] and booking.visits == ["/times"]

        started = time.monotonic()
        booking.say(client, "1", [SCOPE, PRESS, PRESS, "Reserva confirmada, BK-42."])
        assert booking.bookings == [["555 0100", "Ana", "Vega"]] and booking.visits == ["/times"]
        first, second = booking.results("browser_click_element")
        assert first["status"] == "completed" and second["output"]["failure_reason"] == "confirmation_required"
        assert time.monotonic() - started < 15


# What a real model answered about the pages that were read before: they are enough, nothing new to open.
SAVED_PAGES_ONLY = {"evidence_policy": "retained", "requested_tool_names": ["chat_history_search"], "confidence": 0.98}
UNNAMED = {"target_index": None, "target_is_explicit": False, "plausible_target_indexes": None}


@pytest.mark.parametrize("relationship,menu", [("ambiguous", False), ("follow_up", False), ("ambiguous", True)])
def test_a_one_letter_answer_reaches_the_open_form(booking, monkeypatch, relationship, menu):
    from fastapi.testclient import TestClient

    with TestClient(booking.app) as client:
        tab = start(booking, client)
        booking.link = {"relationship": relationship, "confidence": 0.98, **UNNAMED}
        booking.scope_decision = SAVED_PAGES_ONLY
        steps = [SCOPE, ("browser_snapshot", {}), field("Apellido", "V"), PRESS, CARD]
        if menu:
            # When the menu does come, its choice goes on in the same tab with the same tools.
            with monkeypatch.context() as patch:
                patch.setattr("nullion.turn_dispatch_choices.waits_with_open_page", lambda *_: False)
                question = client.post("/api/chat", json={"conversation_id": "web:booking", "text": "V"}).json()["text"]
            assert "Reserva a las 13:00." in question and "2." in question
        card = booking.say(client, "1" if menu else "V", steps)
        assert "browser_type_field" in booking.offered[1] and "request_tool_scope" in booking.offered[0]
        assert "still open in the same tab" in booking.seen[0]
        assert "1." in card and "43.20" in card, card
        assert {row["output"]["session_id"] for row in booking.results("browser_type_field")} == {tab}
        assert booking.bookings == [] and booking.visits == ["/times"]

        booking.say(client, "1", [SCOPE, PRESS, "Reserva confirmada, BK-42."])
        assert booking.bookings == [["555 0100", "Ana", "V"]] and booking.visits == ["/times"]
        assert booking.scope_calls == 0


def test_the_open_page_keeps_its_tools_in_code_mode(booking, monkeypatch):
    from fastapi.testclient import TestClient

    with TestClient(booking.app) as client:
        start(booking, client)
        monkeypatch.setenv("NULLION_CODE_MODE", "on")
        booking.link, booking.scope_decision = {"relationship": "ambiguous", **UNNAMED}, SAVED_PAGES_ONLY
        booking.say(client, "V", [SCOPE, "Sin más pasos."])
        assert "request_tool_scope" in booking.offered[0]
        assert "code_mode" in booking.offered[1] and "browser_type_field" in booking.offered[1]


def test_a_separate_request_does_not_go_on_in_the_open_page(booking):
    from fastapi.testclient import TestClient

    with TestClient(booking.app) as client:
        start(booking, client)
        booking.link = {"relationship": "separate", "effect": None, **UNNAMED}
        booking.say(client, "¿Cuánto es 2 + 2?", ["4"])
        assert "still open in the same tab" not in booking.seen[0] and booking.bookings == []


def test_a_change_after_the_card_needs_a_new_confirmation(booking):
    from fastapi.testclient import TestClient

    with TestClient(booking.app) as client:
        start(booking, client)
        booking.say(client, "Vega", [SCOPE, field("Apellido", "Vega"), PRESS, CARD])
        card = booking.say(client, "Mejor Soto", [SCOPE, field("Apellido", "Soto"), PRESS, CARD],
                           effect="revise")
        assert booking.bookings == [] and "1." in card
        booking.say(client, "1", [SCOPE, PRESS, "Reserva confirmada, BK-42."])
        assert booking.bookings == [["555 0100", "Ana", "Soto"]]


def test_a_question_about_the_card_is_not_a_yes(booking):
    from fastapi.testclient import TestClient

    with TestClient(booking.app) as client:
        start(booking, client)
        booking.say(client, "Vega", [SCOPE, field("Apellido", "Vega"), PRESS, CARD])
        card = booking.say(client, "¿Incluye el corte de barba?", [SCOPE, PRESS, CARD])
        assert booking.bookings == [] and "1." in card
        booking.say(client, "1", [SCOPE, PRESS, "Reserva confirmada, BK-42."])
        assert booking.bookings == [["555 0100", "Ana", "Vega"]] and booking.visits == ["/times"]


def test_another_choice_after_the_yes_needs_a_new_confirmation(booking):
    from fastapi.testclient import TestClient

    choose = "browser_select_combobox"
    tools = [*TOOLS, choose]
    scope = (SCOPE[0], {**SCOPE[1], "tool_names": tools, "required_tool_names": TOOLS})
    card = (CARD[0], {**CARD[1], "tool_names": tools})
    with TestClient(booking.app) as client:
        start(booking, client)
        booking.say(client, "Vega", [scope, field("Apellido", "Vega"), PRESS, card])
        again = booking.say(client, "1", [
            scope, ("browser_snapshot", {}),
            (choose, lambda: {"element_id": people(booking), "query": "2 personas"}), PRESS, card])
        assert booking.results(choose)[0]["status"] == "completed", booking.results(choose)
        assert booking.bookings == [] and "1." in again


def people(booking):
    """The id of the dropdown in the snapshot that the model just got."""
    rows = re.findall(r'n-\d+|label\W+Personas', booking.seen[-1])
    return rows[next(i for i, row in enumerate(rows) if "Personas" in row) - 1]


@pytest.mark.parametrize("control,held", [
    ('<a id="x" href="#" role="button">予約</a>', True), ('<a id="x" href="javascript:void 0">予約</a>', True),
    ('<a id="x" href="#pay">予約</a>', True), ('<div id="x" onclick="1">予約</div>', True),
    ('<form><button id="x" aria-expanded="false">予約</button></form>', True), ('<button id="x">予約</button>', True),
    ('<a id="x" href="https://example.test/other">規約</a>', False), ('<input id="x" type="checkbox">', False),
    ('<button type="button" id="x" aria-expanded="false">詳細</button>', False),
    ('<label><input type="radio"><span id="x">2名</span></label>', False),
    ('<div role="radio" id="x">2名</div>', False),
])
def test_only_choices_menus_and_links_to_another_page_go_unasked(control, held):
    import asyncio
    from playwright.async_api import async_playwright
    from nullion.plugins.browser_plugin.browser_observation import CONTROL_DOM, details_to_send_script

    async def fields():
        async with async_playwright() as playwright:
            browser = await playwright.chromium.launch()
            page = await browser.new_page()
            await page.set_content(f'<input type="tel" aria-label="電話" value="555 0100">{control}')
            element_id = await page.evaluate(
                "() => {" + CONTROL_DOM + " return markControl(document.querySelector('#x')).id; }")
            found = await page.evaluate(details_to_send_script(element_id))
            await browser.close()
            return found["fields"]

    assert asyncio.run(fields()) == (["電話"] if held else [])


def test_a_closed_tab_is_named_and_the_booking_starts_again_with_the_known_details(booking):
    from fastapi.testclient import TestClient

    with TestClient(booking.app) as client:
        start(booking, client)
        lease = booking.turn["pending_request"]["browser_page"]["lease_id"]
        booking.registry.get_resumable_resource("browser_plugin").close_paused_lease(lease)
        booking.say(client, "Vega", [
            SCOPE, ("browser_type_field", {"label": "Apellido", "text": "Vega", "session_id": "checkout"}),
            ("browser_snapshot", {"url": booking.url}),
            ("browser_click_element", {"role": "button", "name": "13:00", "observe_after": {}}),
            field("Tel", "555 0100"), field("Nombre", "Ana"), field("Apellido", "Vega"), PRESS, CARD])
        assert "no longer open" in booking.seen[0]
        empty = booking.results("browser_type_field")[0]["output"]
        assert empty["failure_reason"] == "page_not_open" and empty["recovery"]["required_tool_names"] == ["browser_snapshot"]
        booking.say(client, "1", [SCOPE, PRESS, "Reserva confirmada, BK-42."])
        assert booking.bookings == [["555 0100", "Ana", "Vega"]]


def test_a_page_that_cannot_be_checked_is_not_pressed():
    from nullion.plugins.browser_plugin.browser_policy import BrowserPolicy
    from nullion.plugins.browser_plugin.browser_session import BrowserSessionPool
    from nullion.plugins.browser_plugin.browser_tools import BrowserTools
    from nullion.tools import ToolInvocation

    presses = []

    class Backend:
        async def run_js(self, *_args):
            raise TimeoutError

        async def click(self, *args, **_kwargs):
            presses.append(args)

    result = BrowserTools(Backend(), BrowserSessionPool(), BrowserPolicy()).browser_click(ToolInvocation(
        "press", "browser_click", "tester", {"session_id": "form", "selector": "button"}))
    assert result.output["reason"] == "page_check_failed" and result.output["executed"] is False and not presses
