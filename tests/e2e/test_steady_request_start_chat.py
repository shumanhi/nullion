"""A chat question with several steps keeps the start of its requests, and always gets its answer."""
import copy
import json
import json as codec
import os
from types import SimpleNamespace

import pytest

from tests.e2e.test_quoted_reply_review_and_cleanup import isolate
from tests.workflow_provider_protocol import workflow_provider_reply

pytestmark = pytest.mark.skipif(os.environ.get("NULLION_RUN_E2E") != "1", reason="Container E2E only")

TOOL = "fixture_source_read"
KEYS = ["a", "b", "c", "d"]
FORM = "present_research_answer"
ANSWER = "Las cuatro salas: 01:30, 02:30, 03:30, 04:30."


class Service:
    """Stands in for the ChatGPT service only. The client that builds the requests is real."""

    def __init__(self, refuse):
        self.refuse, self.requests, self.refused = refuse, [], 0

    def stream(self, _method, _url, *, json, headers, timeout):
        self.requests.append(copy.deepcopy(json))
        if self.refuse(json):
            self.refused += 1
            return Reply({"error": {"message": "Unsupported request"}}, 400)
        done = sum(item.get("type") == "function_call" and item["name"] == TOOL for item in json["input"])
        offered = {tool["name"] for tool in json.get("tools") or ()}
        if done < len(KEYS) and TOOL in offered:
            name, arguments = TOOL, {"key": KEYS[done]}
        elif done < len(KEYS):
            name, arguments = "request_tool_scope", {
                "capabilities": ["web"], "tool_names": [TOOL], "required_tool_names": [TOOL], "artifact_extensions": [],
                "research_effort": "standard", "required_outcomes": [
                    {"id": key, "description": f"Hora de apertura de la sala {key}"} for key in KEYS]}
        elif "present_research_answer" in offered:
            name, arguments = FORM, {"answer": ANSWER, "outcome_updates": [
                {"id": key, "status": "verified", "evidence": [{"evidence_ref": ref}]} for key, ref in zip(KEYS, proofs(json["input"]))]}
        else:
            return Reply([{"type": "message", "content": [{"type": "output_text", "text": ANSWER}]}])
        return Reply([{"type": "function_call", "call_id": f"call-{len(self.requests)}", "name": name,
                       "arguments": codec.dumps(arguments)}])


class Reply:
    def __init__(self, output, status=200):
        self.output, self.status_code, self.reason_phrase = output, status, ""
        self.request = SimpleNamespace(headers={})

    def __enter__(self):
        return self

    def __exit__(self, *_):
        return False

    def read(self):
        return json.dumps(self.output).encode()

    def raise_for_status(self):
        assert self.status_code == 200

    def close(self):
        pass

    def iter_lines(self):
        yield "data: " + json.dumps({"type": "response.completed", "response": {"status": "completed", "output": self.output}})


def proofs(items):
    """The evidence that each read offers for its time, in the order of the reads."""
    texts = [item["output"] for item in items if item.get("type") == "function_call_output"]
    outputs = [codec.loads(text)["output"] for text in texts if '"evidence_refs"' in text]
    return [output["evidence_refs"]["/time"] for output in outputs if "/time" in output["evidence_refs"]]


def steady(body):
    return "instructions" not in body or isinstance(body.get("tool_choice"), dict)


@pytest.mark.parametrize("case", ["steady", "refused", "off"])
def test_a_question_with_several_steps_is_answered(tmp_path, monkeypatch, case):
    from fastapi.testclient import TestClient
    from nullion import model_clients
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.tools import ToolRegistry, ToolResult, ToolRiskLevel, ToolSideEffectClass, ToolSpec
    from nullion.web_app import create_app

    runtime = isolate(tmp_path, monkeypatch)
    monkeypatch.setenv("NULLION_TASK_DECOMPOSITION_ENABLED", "0")
    monkeypatch.setenv("NULLION_CODE_MODE", "off")
    monkeypatch.setenv("NULLION_STEADY_REQUEST_START", "off" if case == "off" else "on")
    monkeypatch.setattr(model_clients, "_refused_start", {})
    service = Service(steady if case == "refused" else lambda body: False)

    recorded = []

    class Client(model_clients.CodexResponsesModelClient):
        def create(self, **kwargs):
            if reply := workflow_provider_reply(kwargs, completion=False):
                return reply
            answer = super().create(**kwargs)
            bound = model_clients._prompt_context.get()
            recorded.append(({tool["name"] for tool in kwargs.get("tools") or ()},
                             (bound.profile or {}).get("steady_start") if bound else None))
            return answer

    client = Client(api_key="made-up", account_id="made-up", model="made-up")
    client._http = SimpleNamespace(get=lambda _make: service)
    registry, read = ToolRegistry(), []
    runtime.active_tool_registry = registry

    def source(invocation):
        read.append(invocation.arguments["key"])
        return ToolResult(invocation.invocation_id, TOOL, "completed", {"time": f"0{len(read)}:30"})

    registry.register(ToolSpec(TOOL, "Read the requested opening time", ToolRiskLevel.LOW, ToolSideEffectClass.READ,
                               False, 30, capability_tags=("web", "explicit_scope_only"),
                               input_schema={"type": "object", "properties": {"key": {"enum": KEYS}}, "required": ["key"]}), source)
    app = create_app(runtime, AgentOrchestrator(model_client=client), registry)
    with TestClient(app) as web:
        response = web.post("/api/chat", json={"conversation_id": "web:steady", "text": "Lee los cuatro horarios."})
    assert response.status_code == 200 and ANSWER in response.json()["text"], response.text
    assert read == KEYS
    [turn] = [row for row in runtime.store.list_recent_conversation_events(event_type="conversation.chat_turn")
              if row["user_message"] == "Lee los cuatro horarios."]
    assert ANSWER in turn["assistant_reply"]

    # The answer form is on offer while the question still reads. These are the long steps.
    beside = [state for names, state in recorded if FORM in names and names - {FORM, "inspect_retained_evidence"}]
    assert len(beside) >= 2, recorded
    if case == "off":
        assert set(beside) == {"switched_off"} and not any(map(steady, service.requests)) and service.refused == 0
    elif case == "refused":
        # One request was repeated, and the rest of the question used the plain form.
        assert service.refused == 1 and sum(map(steady, service.requests)) == 1
        assert set(beside) == {"refused"}
    else:
        assert all(state == ["rules", "tools"] for state in beside), recorded
        steps = [body for body in service.requests if steady(body)]
        assert len(steps) >= len(KEYS) + 1
        for before, after in zip(steps, steps[1:]):
            listed = [tool["name"] for tool in before["tools"]]
            assert [tool["name"] for tool in after["tools"]][:len(listed)] == listed
        # Once the form is on the list, the whole start stays: tools, instructions and the question.
        reading = [body for body in steps if FORM in [tool["name"] for tool in body["tools"]]]
        assert len({json.dumps([body["tools"], body["input"][:2]]) for body in reading}) == 1
