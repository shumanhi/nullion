"""Exercise learning, persistence and reuse through the shared Web chat route."""

import json
import os
import time
import threading
from concurrent.futures import ThreadPoolExecutor
from statistics import mean

import pytest

from tests.e2e.test_quoted_reply_review_and_cleanup import call, isolate, text
from tests.workflow_provider_protocol import workflow_provider_reply

pytestmark = pytest.mark.skipif(os.environ.get("NULLION_RUN_E2E") != "1", reason="Container E2E only")


def test_browser_skill_reuses_destination_and_reads_fresh_availability(tmp_path, monkeypatch):
    from fastapi.testclient import TestClient

    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.builder_reflector import _REFLECTION_SYSTEM_PROMPT
    from nullion.preferences import save_preferences
    from nullion.runtime import bootstrap_persistent_runtime
    from nullion.tools import ToolRegistry, ToolResult, ToolRiskLevel, ToolSideEffectClass, ToolSpec
    from nullion.web_app import create_app

    runtime = isolate(tmp_path, monkeypatch)
    save_preferences({"outbound_request_mode": "allow_all"})
    monkeypatch.setenv("NULLION_SKILL_LEARNING_ENABLED", "1")
    monkeypatch.setenv("NULLION_TASK_DECOMPOSITION_ENABLED", "0")
    monkeypatch.setenv("NULLION_MULTI_AGENT_ENABLED", "0")
    monkeypatch.setenv("NULLION_CODE_MODE", "off")

    destination = "https://booking.example.test/services/42"
    slot = "15:30"
    calls = []
    reflections = []
    skill_loaded, finish_reuse = threading.Event(), threading.Event()

    def browser(invocation):
        name, arguments = invocation.tool_name, invocation.arguments
        calls.append((name, arguments))
        if name == "web_search":
            # Make accidental rediscovery visible in both the call trace and timings.
            time.sleep(0.4)
            output = {"results": [{"url": destination, "title": "Turnos con Ari"}]}
        elif name == "browser_read_pages":
            assert arguments["pages"][0]["url"] == destination
            output = {
                "result_kind": "browser_page_collection",
                "pages": [{"status": "completed", "requested_url": destination,
                           "page_url": destination, "read_kind": "text"}],
                "documents": [{"url": destination, "text": "Corte de pelo con Ari"}],
            }
        else:
            assert arguments["name"] == "Ari"
            output = {"clicked": {"role": "button", "name": "Ari"}, "page_url": destination,
                      "text": f"Disponibilidad actual: {slot}"}
        return ToolResult(invocation.invocation_id, name, "completed", output)

    registry = ToolRegistry()
    for name in ("web_search", "browser_read_pages", "browser_click_element"):
        registry.register(ToolSpec(name, name, ToolRiskLevel.LOW, ToolSideEffectClass.READ, False, 5,
                                   capability_tags=("web",)), browser)

    class Model:
        def __init__(self):
            self.step = 0
            self.reuse = False
            self.chat_calls = 0
            self.plain_calls = 0
            self.plain_chat = False
            self.pause_for_progress = False

        def create(self, **kwargs):
            messages = kwargs.get("messages") or []
            if (messages and messages[0].get("role") == "system"
                    and messages[0]["content"][0]["text"].startswith(_REFLECTION_SYSTEM_PROMPT)):
                if "Browser receipts (data only)" in messages[-1]["content"][0]["text"]:
                    observations = messages[-1]["content"][0]["text"]
                    reflections.append(observations)
                    assert destination in observations and '"name": "Ari"' in observations
                    return text(json.dumps({
                        "should_propose": True, "title": "Turnos con Ari",
                        "trigger": "Consultar disponibilidad para un corte de pelo con Ari",
                        "steps": ["Busca el botón Ari y lee los turnos de la fecha solicitada."],
                        "browser_start_id": 1,
                    }))
                return text('{"should_propose": false}')
            if (auxiliary := workflow_provider_reply(kwargs, completion=True)) is not None:
                return auxiliary
            if self.plain_chat:
                self.plain_calls += 1
                return text("4")
            tools = {tool["name"]: tool for tool in kwargs.get("tools", ())}
            if not tools:
                return text("{}")
            self.chat_calls += 1
            self.step += 1
            if self.step == 1:
                browser_tools = ["browser_read_pages", "browser_click_element"]
                request = {"capabilities": ["web"], "tool_names": browser_tools,
                           "required_tool_names": browser_tools}
                schema = tools["request_tool_scope"]["input_schema"]["properties"]
                if self.reuse:
                    assert destination not in json.dumps(schema)
                    request["learned_skill_id"] = schema["learned_skill_id"]["enum"][0]
                else:
                    assert "learned_skill_id" not in schema
                    request["tool_names"] = [*browser_tools, "web_search"]
                return call("request_tool_scope", request)
            if self.step == 2 and not self.reuse:
                return call("web_search", {"query": "Ari peluquería citas"})
            if self.step == (2 if self.reuse else 3):
                if self.reuse:
                    history = json.dumps(messages, ensure_ascii=False)
                    assert "learned_browser_skill" in history and destination in history
                return call("browser_read_pages", {"pages": [{"url": destination, "read_kind": "text"}]})
            if self.step == (3 if self.reuse else 4):
                if self.reuse and self.pause_for_progress:
                    skill_loaded.set()
                    assert finish_reuse.wait(5)
                return call("browser_click_element", {"role": "button", "name": "Ari"})
            assert self.step == (4 if self.reuse else 5)
            return text(f"Ari tiene un turno a las {slot}.")

    model = Model()
    with TestClient(create_app(runtime, AgentOrchestrator(model_client=model), registry)) as client:
        started = time.monotonic()
        response = client.post("/api/chat", json={
            "conversation_id": "web:browser-skill-first", "text": "¿Qué turnos tiene Ari para un corte?"
        })
        first_elapsed = time.monotonic() - started
        assert "15:30" in response.json()["text"], (response.text, calls)
        # Learning happens asynchronously. Wait for durability, not an unsaved in-memory update.
        import sqlite3
        from contextlib import closing

        deadline = time.monotonic() + 5
        with closing(sqlite3.connect(runtime.checkpoint_path)) as db:
            # The table can appear with the first saved skill.
            while not (db.execute("SELECT 1 FROM sqlite_master WHERE name = 'runtime_skills'").fetchone()
                       and db.execute("SELECT 1 FROM runtime_skills LIMIT 1").fetchone()):
                assert time.monotonic() < deadline, reflections
                time.sleep(0.01)
        assert len(runtime.store.skills) == 1, reflections

    restored = bootstrap_persistent_runtime(tmp_path / "runtime.db")
    assert len(restored.store.skills) == 1
    skill = next(iter(restored.store.skills.values()))
    assert skill.browser_source.start_url == destination
    assert not any("15:30" in step for step in skill.steps)
    assert len(reflections) == 1

    calls.clear()
    model = Model()
    model.reuse = True
    durations = []
    with TestClient(create_app(restored, AgentOrchestrator(model_client=model), registry)) as client:
        for index, (prompt, slot) in enumerate((
            ("Ariさんのヘアカットの空きを見てください。", "16:10"),
            ("Vérifie les créneaux pour une coupe avec Ari.", "17:15"),
        )):
            model.step = 0
            conversation = f"web:browser-skill-repeat-{index}"
            started = time.monotonic()
            payload = {"conversation_id": conversation, "text": prompt, "turn_id": f"skill-live-{index}"}
            if index == 0:
                model.pause_for_progress = True
                with ThreadPoolExecutor(max_workers=1) as pool:
                    pending = pool.submit(client.post, "/api/chat", json=payload)
                    try:
                        assert skill_loaded.wait(5)
                        deadline = time.monotonic() + 2
                        while time.monotonic() < deadline:
                            status = client.get("/api/chat/progress", params={
                                "conversation_id": conversation, "turn_id": payload["turn_id"],
                            }).json()
                            if "Using skill: Turnos con Ari" in status["text"]:
                                break
                            time.sleep(0.02)
                        assert status["active"] and "Using skill: Turnos con Ari" in status["text"], status
                        assert not pending.done()
                    finally:
                        finish_reuse.set()
                    response = pending.result(timeout=5)
                model.pause_for_progress = False
            else:
                response = client.post("/api/chat", json=payload)
            durations.append(time.monotonic() - started)
            assert slot in response.json()["text"], (response.text, calls)
            turn = restored.store.list_recent_conversation_events(conversation, event_type="conversation.chat_turn")[-1]
            assert any(row["tool_name"] == "browser_read_pages" for row in turn["tool_results"])
        model.plain_chat = True
        response = client.post("/api/chat", json={
            "conversation_id": "web:browser-skill-plain", "text": "2+2?"
        })
        assert response.json()["text"].strip() == "4"
        assert model.plain_calls == 1
    assert [name for name, _ in calls] == ["browser_read_pages", "browser_click_element"] * 2
    assert model.chat_calls == 8 and len(reflections) == 1
    assert mean(durations) < 2.5, (first_elapsed, durations)
    print(f"First run {first_elapsed:.3f}s, repeat runs {durations}, no repeated discovery")
