"""An unclear follow-up to one finished chain gets an answer, not a question about which request it is for."""
import json
import os

import pytest

from tests.e2e.test_scheduled_report_completion import setup_runtime, text_response, tool_response
from tests.workflow_provider_protocol import workflow_provider_reply

pytestmark = pytest.mark.skipif(os.environ.get("NULLION_RUN_E2E") != "1", reason="Docker product boundary")

URL = "https://planets.example.test/list"


@pytest.mark.parametrize("prompts", [
    ("Schreib eine Notiz über die Planeten auf " + URL, "¿Cuál es el más grande?", "Und welcher hat den kürzesten Tag?"),
    (URL + " の惑星をメモにまとめて", "一番大きいのは？", "では一日が一番短いのは？"),
])
@pytest.mark.parametrize("effect, second_is_linked, asks", [
    ("continue", True, False),
    (None, True, False),  # The model names no effect.
    ("background_follow_up", True, False),
    ("revise", True, True),  # It could change earlier work.
    ("continue", False, True),  # Two unrelated requests.
    (None, False, True),
])
def test_unclear_followup_goes_to_the_newest_step_of_one_finished_chain(
        tmp_path, monkeypatch, prompts, effect, second_is_linked, asks):
    from fastapi.testclient import TestClient
    from nullion import web_app
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.tools import ToolRegistry, ToolResult, ToolRiskLevel, ToolSideEffectClass, ToolSpec

    runtime = setup_runtime(tmp_path, monkeypatch)
    monkeypatch.setenv("NULLION_CHAT_STARTUP_WARMUP", "0")
    monkeypatch.setenv("NULLION_TASK_PLANNER_FEED_MODE", "off")
    written = []

    def run(invocation):
        if invocation.tool_name == "note_save":
            written.append(invocation)
        return ToolResult(invocation.invocation_id, invocation.tool_name, "completed", {
            "page_url": URL, "text": "Jupiter is the largest planet.", "length": 30, "selector": "#list"})

    registry = ToolRegistry()
    for name, side_effect in (("browser_extract_text", ToolSideEffectClass.READ), ("note_save", ToolSideEffectClass.WRITE)):
        registry.register(ToolSpec(name, name, ToolRiskLevel.LOW, side_effect, False, 5, capability_tags=("web",),
                                   input_schema={"type": "object", "properties": {"url": {"type": "string"}}}), run)
    state = {"question": 0, "step": 0}

    class Provider:
        def create(self, **kwargs):
            if "keys relationship, effect" in kwargs.get("system", ""):
                asked = json.loads(kwargs["messages"][0]["content"][0]["text"])
                if state["question"] == 1:
                    choice = ({"relationship": "follow_up", "effect": "background_follow_up", "target_index": 0,
                               "target_is_explicit": True, "background_reference": asked["current_message"][:4]}
                              if second_is_linked else {"relationship": "separate"})
                else:
                    state["candidates"] = len(asked["active_requests"])
                    choice = {"relationship": "ambiguous", "effect": effect, "plausible_target_indexes": [0, 1]}
                return {"content": [{"type": "tool_use", "name": kwargs["tools"][0]["name"],
                                     "input": {"confidence": 0.9, **choice}}]}
            if '"evidence_policy"' in kwargs.get("system", ""):
                return text_response(json.dumps({"evidence_policy": "fresh", "web_action": "none", "confidence": 1}))
            if (protocol := workflow_provider_reply(kwargs, completion=True)) is not None:
                return protocol
            state["step"] += 1
            if state["question"] < 2:
                step = (("request_tool_scope", {"capabilities": ["web"], "tool_names": ["browser_extract_text"]}),
                        ("browser_extract_text", {"url": URL}))
                if state["step"] <= 2:
                    return tool_response(*step[state["step"] - 1])
            return text_response(("Notiert.", "Jupiter.", "Jupiter: 9 h 56 min.")[state["question"]])

    cid, answers = "web:planets", []
    with TestClient(web_app.create_app(
            runtime, orchestrator=AgentOrchestrator(model_client=Provider()), registry=registry)) as api:
        for number, prompt in enumerate(prompts):
            state.update(question=number, step=0)
            answers.append(api.post("/api/chat", json={"text": prompt, "conversation_id": cid}).json()["text"])
            if number == 0:
                # The first request also wrote something. The later question must not take that up again.
                [first] = runtime.store.list_recent_conversation_events(
                    cid, event_type="conversation.chat_turn", limit=1)
                runtime.store.add_conversation_event({**first, "tool_results": [*first["tool_results"], {
                    "invocation_id": "note", "tool_name": "note_save", "status": "completed", "output": {"saved": True}}]})

    events = {event["turn_id"]: event for event in runtime.store.list_conversation_events(cid)
              if event.get("event_type") == "conversation.chat_turn"}
    turns = list(events.values())
    assert any(row["tool_name"] == "note_save" for row in turns[0]["tool_results"])
    assert [turn["response_fulfilled"] for turn in turns[:2]] == [True, True], answers
    assert state["candidates"] == 2 and not written
    menus = runtime.store.list_recent_conversation_events(cid, event_type="conversation.dispatch_choice", limit=5)
    assert len(menus) == asks
    last = runtime.store.get_conversation_turn(turns[-1]["turn_id"])
    if asks:
        assert last.parent_turn_id is None and "9 h 56" not in answers[-1]
    else:
        assert "9 h 56" in answers[-1]
        assert last.parent_turn_id == turns[1]["turn_id"]
        assert last.disposition.value == "background_follow_up"
