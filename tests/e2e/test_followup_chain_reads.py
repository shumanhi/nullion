"""Earlier pages stay selectable through a chain of follow-up questions."""
import json
import os

import pytest

from tests.e2e.test_scheduled_report_completion import setup_runtime, text_response, tool_response
from tests.workflow_provider_protocol import workflow_provider_reply

pytestmark = pytest.mark.skipif(os.environ.get("NULLION_RUN_E2E") != "1", reason="Docker product boundary")

URL = "https://records.example.test/record"
PAGE = ("This page describes one observed record. Its measurement is 53. "
        "Its archive shelf is QUARTZ-乙-88. No other records are published here.")


@pytest.mark.parametrize("prompts", [
    ("Resume la medida de " + URL, "Explícalo con menos palabras.", "¿En qué estante está archivado?"),
    (URL + " の測定値を教えてください。", "もっと短く説明してください。", "保管棚はどこですか？"),
])
@pytest.mark.parametrize("questions_between", [0, 1])
@pytest.mark.parametrize("effect", ["revise", "background_follow_up"])
def test_a_later_question_takes_a_new_fact_from_the_first_page_without_opening_it_again(
        tmp_path, monkeypatch, prompts, questions_between, effect):
    state, answer, opened, turns = _ask_in_a_row(tmp_path, monkeypatch, prompts, questions_between, effect)

    assert state["offered"], "the page of the first question was not offered"
    assert state["saw_page"] and "QUARTZ-乙-88" in answer
    assert opened == [URL]
    first_read = next(row for row in turns[0]["tool_results"] if row["tool_name"] == "browser_extract_text")
    [kept] = [row for row in turns[-1]["tool_results"] if row["tool_name"] == "browser_extract_text"]
    origin = kept["response_requirements"]["_retained_observation"]
    assert origin["parent_turn_id"] == turns[0]["turn_id"]
    assert origin["original_invocation_id"] == first_read["invocation_id"]


@pytest.mark.parametrize("inside_a_program", [False, True])
@pytest.mark.parametrize("effect", ["revise", "background_follow_up"])
def test_mail_read_two_questions_ago_is_not_offered_and_neither_is_the_page_beside_it(
        tmp_path, monkeypatch, effect, inside_a_program):
    name = "code_mode" if inside_a_program else "email_search"
    mail = {"invocation_id": "mail", "tool_name": name, "status": "completed", "error": None,
            "output": {"messages": [{"subject": "PRIVATE-SUBJECT"}]}}
    if inside_a_program:
        mail["response_requirements"] = {"_native_completed_reads": {
            "version": 1, "invocation_id": "mail", "parent_tool": name, "read_only": True,
            "tool_names": ["email_search"]}}
    state, _, opened, turns = _ask_in_a_row(tmp_path, monkeypatch, (
        "Resume la medida de " + URL, "Explícalo con menos palabras.", "¿En qué estante está archivado?"),
        1, effect, extra_read=mail)

    assert opened == [URL]
    assert any(row["invocation_id"] == "mail" for turn in turns for row in turn["tool_results"]
               if turn["turn_id"] == turns[0]["turn_id"])
    assert turns[-1]["parent_turn_id"] not in {None, turns[0]["turn_id"]}
    assert state["offered"] == []
    assert not any(row["invocation_id"].startswith("continuation:") for row in turns[-1]["tool_results"])


def _ask_in_a_row(tmp_path, monkeypatch, prompts, questions_between, effect, extra_read=None):
    from fastapi.testclient import TestClient
    from nullion import web_app
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.tools import ToolRegistry, ToolResult, ToolRiskLevel, ToolSideEffectClass, ToolSpec

    runtime = setup_runtime(tmp_path, monkeypatch)
    monkeypatch.setenv("NULLION_CHAT_STARTUP_WARMUP", "0")
    monkeypatch.setenv("NULLION_TASK_PLANNER_FEED_MODE", "off")
    opened = []

    def read(invocation):
        opened.append(invocation.arguments["url"])
        return ToolResult(invocation.invocation_id, invocation.tool_name, "completed",
                          {"page_url": URL, "text": PAGE, "length": len(PAGE), "selector": "#record"})

    registry = ToolRegistry()
    registry.register(ToolSpec(
        "browser_extract_text", "Read selected source", ToolRiskLevel.LOW, ToolSideEffectClass.READ, False, 5,
        input_schema={"type": "object", "properties": {"url": {"type": "string"}}, "required": ["url"],
                      "additionalProperties": False}), read)
    if extra_read:
        for name in ("email_search", "code_mode"):
            registry.register(ToolSpec(name, "Not called here", ToolRiskLevel.LOW, ToolSideEffectClass.READ, False, 5), read)
    state = {"question": "first", "step": 0, "offered": [], "saw_page": False, "last_messages": ""}

    class Provider:
        def create(self, **kwargs):
            system = kwargs.get("system", "")
            if "keys relationship, effect" in system:
                current = json.loads(kwargs["messages"][0]["content"][0]["text"])["current_message"]
                return {"content": [{"type": "tool_use", "name": kwargs["tools"][0]["name"], "input": {
                    "relationship": "follow_up", "effect": effect, "confidence": 1, "target_index": 0,
                    "target_is_explicit": True, "background_reference": current[:6]}}]}
            if '"evidence_policy"' in system:
                return text_response(json.dumps({
                    "evidence_policy": "fresh", "web_action": "live_research", "confidence": 1,
                    "requested_tool_names": ["browser_extract_text"],
                    "required_tool_names": ["browser_extract_text"]}))
            protocol = workflow_provider_reply(kwargs)
            if protocol is not None:
                return protocol
            state["step"] += 1
            if state["question"] == "first":
                if state["step"] == 1:
                    return tool_response("request_tool_scope", {
                        "capabilities": ["web"], "tool_names": ["browser_extract_text"]})
                if state["step"] == 2:
                    return tool_response("browser_extract_text", {"url": URL})
                return text_response("53")
            if state["question"] == "between":
                return text_response("53.")
            messages = str(kwargs["messages"])
            state["last_messages"] += messages
            if state["step"] == 1:
                for message in kwargs["messages"]:
                    for block in message["content"] if message["role"] == "system" else ():
                        if "linked observation policy is undecided" in block.get("text", ""):
                            from nullion.prompt_injection import (
                                UNTRUSTED_TOOL_OUTPUT_BOUNDARY_END as END, UNTRUSTED_TOOL_OUTPUT_BOUNDARY_START as START)

                            rows = json.loads(block["text"].split(START, 1)[1].rsplit(END, 1)[0])
                            state["offered"] = [row["invocation_id"] for row in rows
                                                if row["tool_name"] == "browser_extract_text"]
                # The first answer did not hold this fact, so it can only come from the page itself.
                assert "QUARTZ" not in messages
                return tool_response("request_tool_scope", {
                    "capabilities": ["web"], "evidence_policy": "retained",
                    "retained_receipt_ids": state["offered"] or ["nothing-offered"]})
            state["saw_page"] = "QUARTZ-乙-88" in messages
            return text_response("QUARTZ-乙-88" if state["saw_page"] else "?")

    cid = "web:later-question"
    with TestClient(web_app.create_app(
            runtime, orchestrator=AgentOrchestrator(model_client=Provider()), registry=registry)) as api:
        def ask(question, prompt):
            state.update(question=question, step=0)
            answer = api.post("/api/chat", json={"text": prompt, "conversation_id": cid}).json()
            for role, text in (("user", prompt), ("bot", answer["text"])):
                api.post(f"/api/chat/history/{cid}/message", json={"role": role, "text": text})
            return answer["text"]

        assert "53" in ask("first", prompts[0]) and opened == [URL]
        for _ in range(questions_between):
            assert "53" in ask("between", prompts[1])
        if extra_read:
            first, *later = [event for event in runtime.store.list_conversation_events(cid)
                             if event.get("event_type") == "conversation.chat_turn"]
            # The question in between is saved again after it, so it stays the latest one.
            for event in ({**first, "tool_results": [*first["tool_results"], extra_read]}, *later):
                runtime.store.add_conversation_event(event)
        answer = ask("last", prompts[2])

    turns = [event for event in runtime.store.list_conversation_events(cid)
             if event.get("event_type") == "conversation.chat_turn"]
    return state, answer, opened, turns
