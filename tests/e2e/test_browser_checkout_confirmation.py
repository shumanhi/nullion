"""Verify that an owned, prepared checkout survives a numbered confirmation."""

import json
import os
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import pytest

from tests.e2e.test_quoted_reply_review_and_cleanup import call, isolate, text
from tests.workflow_provider_protocol import workflow_provider_reply

pytestmark = pytest.mark.skipif(os.environ.get("NULLION_RUN_E2E") != "1", reason="Docker E2E")


@pytest.mark.parametrize("choice", ("1", "2", "１", "２", "replaced"))
def test_prepared_checkout_resumes_on_same_tab_or_stops(tmp_path, monkeypatch, choice):
    """replaced: another text with its own list was delivered, so a "1" is not a yes to the booking."""
    from nullion import chat_operator
    from fastapi.testclient import TestClient

    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.plugins.browser_plugin import register_browser_tools
    from nullion.preferences import save_preferences
    from nullion.tools import ToolRegistry
    from nullion.web_app import create_app

    runtime = isolate(tmp_path, monkeypatch)
    save_preferences({"outbound_request_mode": "allow_all"})
    for name, value in {
        "NULLION_CODE_MODE": "off",
        "NULLION_BROWSER_BACKEND": "playwright",
        "NULLION_BROWSER_HEADLESS": "true",
        "NULLION_BROWSER_BLOCK_PRIVATE": "false",
        "NULLION_TASK_DECOMPOSITION_ENABLED": "0",
        "NULLION_MULTI_AGENT_ENABLED": "0",
        "NULLION_SKILL_LEARNING_ENABLED": "0",
    }.items():
        monkeypatch.setenv(name, value)
    visits, submissions = [], []

    class Site(BaseHTTPRequestHandler):
        def do_GET(self):
            if self.path == "/checkout":
                visits.append(self.path)
            self.send_response(200)
            self.send_header("Content-Type", "text/html; charset=utf-8")
            self.end_headers()
            self.wfile.write(b"""
                <main><p>17:00 - 43.20</p>
                <label>Apellido<input id="surname" required></label>
                <checkout-control id="checkout"></checkout-control>
                <div id="receipt"></div></main>
                <script>
                const root = document.querySelector('#checkout').attachShadow({mode:'open'});
                root.innerHTML = '<button type="button">Reservar</button>';
                root.querySelector('button').onclick = () => {
                    if (document.querySelector('#surname').value === 'Vega')
                        fetch('/book', {method:'POST'}).then(() =>
                            document.querySelector('#receipt').textContent = 'Confirmado BK-42');
                };
                </script>""")

        def do_POST(self):
            submissions.append(self.path)
            self.send_response(200)
            self.end_headers()

        def log_message(self, *_args):
            pass

    site = ThreadingHTTPServer(("127.0.0.1", 0), Site)
    threading.Thread(target=site.serve_forever, daemon=True).start()
    url = f"http://localhost:{site.server_port}/checkout"
    prepare_tools = ["browser_navigate", "browser_type_field", "browser_click_element"]
    finish_tools = ["browser_snapshot", "browser_click_element"]
    outcome_id = "booking"

    class Model:
        step = 0
        finishing = False

        def create(self, **kwargs):
            if (auxiliary := workflow_provider_reply(kwargs, completion=True, action=True)) is not None:
                return auxiliary
            if not kwargs.get("tools"):
                return text("{}")
            self.step += 1
            if not self.finishing:
                if self.step == 1:
                    return call("request_tool_scope", {"capabilities": ["web"], "tool_names": prepare_tools,
                                                       "required_tool_names": prepare_tools})
                if self.step == 2:
                    return call("browser_navigate", {"url": url})
                if self.step == 3:
                    return call("browser_type_field", {"selector": "#surname", "text": "Vega"})
                if self.step == 4:
                    # Held. It names the button that the card is about.
                    return call("browser_click_element", {"role": "button", "name": "Reservar"})
                assert self.step == 5
                return call("request_tool_scope", {
                    "capabilities": ["web"], "tool_names": prepare_tools,
                    "browser_action_confirmation": {"question": "Formulario listo.",
                                                    "continue_label": "Reservar a las 17:00 por 43.20"},
                })
            if self.step == 1:
                return call("request_tool_scope", {
                    "capabilities": ["web"], "tool_names": finish_tools, "required_tool_names": finish_tools,
                    "required_outcomes": [{"id": outcome_id, "description": "Reservar a las 17:00 por 43.20",
                                           "kind": "action"}],
                })
            if self.step == 2:
                return call("browser_snapshot", {})
            if self.step == 3:
                return call("browser_click_element", {
                    "role": "button", "name": "Reservar",
                    "observe_after": {"ready_text": "Confirmado BK-42"},
                })
            if self.step == 4 and choice == "replaced":
                return text("Trattoria.")
            if self.step == 4:
                for message in reversed(kwargs["messages"]):
                    for part in message.get("content", ()):
                        if part.get("tool_use_id") != "browser_click_element-id":
                            continue
                        result = json.JSONDecoder().raw_decode(part["content"][0]["text"])[0]
                        readiness = result["output"]["observation_readiness"]
                        assert readiness["verified"] is True
                        confirmation = readiness["matched_condition"]["ready_text"]
                        assert confirmation == "Confirmado BK-42"
                        return call("request_tool_scope", {"capabilities": [], "outcome_updates": [{
                            "id": outcome_id, "status": "verified", "evidence": [{
                                "invocation_id": result["invocation_id"],
                                "json_pointer": "/observation_readiness/matched_condition/ready_text",
                                "value": confirmation,
                            }],
                        }]})
                raise AssertionError("Missing booking receipt")
            assert self.step == 5
            return text("Reserva confirmada, BK-42.")

    model = Model()
    registry = ToolRegistry()
    register_browser_tools(registry, model_client_getter=lambda: model)
    conversation = "web:prepared-checkout"
    try:
        with TestClient(create_app(runtime, AgentOrchestrator(model_client=model), registry)) as client:
            started = time.monotonic()
            if choice == "replaced":
                deliver = chat_operator._sanitize_chat_reply
                monkeypatch.setattr(chat_operator, "_sanitize_chat_reply", lambda **options: (
                    "1. Trattoria\n2. Osteria" if "Formulario listo." in str(options["reply"]) else deliver(**options)))
            first = client.post("/api/chat", json={
                "conversation_id": conversation, "text": "Corrige el apellido a Vega para la reserva."
            }).json()
            assert "1." in first["text"] and ("17:00" in first["text"] or choice == "replaced"), first
            turn = runtime.store.list_recent_conversation_events(conversation, event_type="conversation.chat_turn")[-1]
            prepared = next(r["output"]["session_id"] for r in turn["tool_results"] if r["tool_name"] == "browser_type_field")
            if choice == "replaced":
                assert turn["assistant_reply"] == "1. Trattoria\n2. Osteria"
                model.step, model.finishing = 0, True
                client.post("/api/chat", json={"conversation_id": conversation, "text": "1"})
                assert not submissions
                assert "browser_confirmation" not in turn["pending_request"] and "numbered_choices" not in turn
                return
            assert turn["pending_request"]["browser_confirmation"]["session_id"] == prepared
            assert turn["numbered_choices"] == ["Reservar a las 17:00 por 43.20", "Stop"]
            assert not submissions
            model.step = 0
            model.finishing = True
            second = client.post("/api/chat", json={"conversation_id": conversation, "text": choice}).json()
            assert visits == ["/checkout"], visits
            if int(choice) == 1:
                assert submissions == ["/book"] and "BK-42" in second["text"], (second, model.step)
                turn = runtime.store.list_recent_conversation_events(conversation, event_type="conversation.chat_turn")[-1]
                assert turn["response_fulfilled"] is True
                assert all(r["output"]["session_id"] == prepared for r in turn["tool_results"]
                           if r["tool_name"] in {"browser_snapshot", "browser_click_element"})
            else:
                assert not submissions and model.step == 0, second
            assert time.monotonic() - started < 15
    finally:
        registry.run_cleanup_hooks()
        site.shutdown()
        site.server_close()
