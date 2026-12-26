"""After several programs that only reread opened text, the result asks for the answer. Nothing is cut off."""
import json
import os

import pytest

from tests.workflow_provider_protocol import workflow_provider_reply

pytestmark = pytest.mark.skipif(os.environ.get("NULLION_RUN_E2E") != "1", reason="Container E2E")


@pytest.mark.parametrize("prompt", ["Quel est le total de mes reçus ?", "領収書の合計はいくらですか"])
def test_the_note_comes_with_the_third_reread_and_a_new_read_starts_over(tmp_path, monkeypatch, prompt):
    from fastapi.testclient import TestClient
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.tools import ToolRegistry, register_email_plugin
    from nullion.web_app import create_app
    from tests.e2e.test_code_mode_read_workflows import _configure_account_fixture
    from tests.e2e.test_quoted_reply_review_and_cleanup import call, isolate

    runtime = isolate(tmp_path, monkeypatch)
    monkeypatch.setenv("NULLION_CODE_MODE", "read_only")
    _configure_account_fixture(runtime, tmp_path, monkeypatch)
    facts = [f"Position {i} : {40 + i},50 €" for i in range(4)]
    registry = ToolRegistry()
    register_email_plugin(registry, email_searcher=lambda query, limit: [{"id": f"m{i}", "subject": "S"} for i in range(4)],
                          email_reader=lambda key: {"id": key, "subject": "S", "body": f"Bonjour\n{facts[int(key[1])]}"})
    read = "bodies = [call_tool('email_read', {'id': key})['output']['message']['body'] for key in KEYS]\nlen(bodies)"
    programs = ["hits = call_tool('email_search', {'query':'x', 'limit':4})\n" + read.replace("KEYS", "('m0', 'm1', 'm2')"),
                "bodies[0]", "undefined_name", "bodies[1]", "bodies[2]",
                read.replace("KEYS", "('m3',)"), "bodies[0]", "[len(body) for body in bodies]"]

    class Model:
        calls = 0
        notes = ()

        def create(self, **request):
            if reply := workflow_provider_reply(request, completion=True):
                return reply
            self.calls += 1
            if self.calls == 1:
                return call("request_tool_scope", {"capabilities": ["connector"], "tool_names": ["email_search", "email_read"],
                    "required_tool_names": ["email_search", "email_read"], "source_user_requested": True,
                    "connector_app_ids": ["google-mail"], "source_evidence": prompt,
                    "required_outcomes": [{"id": "total", "kind": "fact", "description": prompt}]})
            if self.calls > 2:
                text = next(part["text"] for message in reversed(request["messages"]) for block in message["content"]
                            if block.get("type") == "tool_result" for part in block["content"] if part.get("type") == "text")
                output = json.loads(text)["output"]
                self.notes = [*self.notes, output.get("next_step", "")]
                self.refs = [*getattr(self, "refs", ()), *output.get("native_evidence_refs", ())]
            if programs:
                reply = call("code_mode", {"tool_names": ["email_search", "email_read"], "code": programs.pop(0)})
                reply["content"][0]["id"] = f"program-{self.calls}"
                return reply
            return call("present_research_answer", {"answer": "\n".join(facts[:3]), "outcome_updates": [
                {"id": "total", "status": "verified", "evidence": [{"evidence_ref": row["evidence_ref"]} for row in self.refs]}]})

    model = Model()
    with TestClient(create_app(runtime, AgentOrchestrator(model_client=model), registry)) as client:
        reply = client.post("/api/chat", json={"text": prompt, "conversation_id": "web:note"}).json()
    # The failed program neither counts nor ends the series. The new read ends it.
    assert [bool(note) for note in model.notes] == [False, False, False, False, True, False, False, False], model.notes
    assert model.notes[4].startswith("3 programs")
    assert reply["type"] == "message" and all(fact in reply["text"] for fact in facts[:3]), reply
