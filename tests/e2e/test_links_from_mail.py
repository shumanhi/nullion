"""A pick asks for the links of mails. The finished answer arrives with them, although a mail has no web address."""
import json
import os

import pytest

from tests.workflow_provider_protocol import workflow_provider_reply

pytestmark = pytest.mark.skipif(os.environ.get("NULLION_RUN_E2E") != "1", reason="Container E2E")

WORDS = [("Gibt es neue Gutscheine in meiner Post?", ["Links der Gutscheine", "Erinnerung anlegen"], "Gutschein {} €"),
         ("メールにクーポンはありますか", ["クーポンのリンク", "リマインダーを作る"], "クーポン{}円の割引のご案内です")]


@pytest.mark.parametrize("prompt,options,line", WORDS)
@pytest.mark.parametrize("proof", ["passage", "none"])
def test_a_pick_for_the_links_of_mails_is_answered(tmp_path, monkeypatch, prompt, options, line, proof):
    from fastapi.testclient import TestClient
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.tools import ToolRegistry, register_email_plugin
    from nullion.web_app import create_app
    from tests.e2e.test_code_mode_read_workflows import _configure_account_fixture
    from tests.e2e.test_quoted_reply_review_and_cleanup import call, isolate

    runtime = isolate(tmp_path, monkeypatch)
    monkeypatch.setenv("NULLION_CODE_MODE", "read_only")
    _configure_account_fixture(runtime, tmp_path, monkeypatch)
    facts = {f"mail-{i}": line.format(5 + i) for i in range(2)}
    links = {key: f"https://shop.test/c?id={key}" for key in facts}
    registry = ToolRegistry()
    register_email_plugin(registry, email_searcher=lambda query, limit: [{"id": key, "subject": key} for key in facts],
                          email_reader=lambda key: {"id": key, "subject": key, "body": facts[key],
                                                    "links": [{"url": links[key], "text": "OK"}]})

    class Model:
        kind, step = "fact", 0

        def create(self, **request):
            if reply := workflow_provider_reply(request, completion=True):
                return reply
            self.step += 1
            if self.step == 1:
                return call("request_tool_scope", {"capabilities": ["connector"], "tool_names": ["email_search", "email_read"],
                    "required_tool_names": ["email_search", "email_read"], "source_user_requested": True,
                    "connector_app_ids": ["google-mail"], "source_evidence": prompt,
                    "required_outcomes": [{"id": "found", "kind": self.kind, "description": options[0]}]})
            if self.step == 2:
                reply = call("code_mode", {"tool_names": ["email_search", "email_read"], "code":
                    "hits = call_tool('email_search', {'query':'x', 'limit':10})['output']['results']\n"
                    "[call_tool('email_read', {'id':hit['id']})['output']['message']['body'] for hit in hits]"})
                reply["content"][0]["id"] = f"program-{self.kind}"
                return reply
            shown = [json.loads(part["text"]) for message in request["messages"] for block in message["content"]
                     if isinstance(block, dict) and block.get("type") == "tool_result" for part in block["content"]
                     if part.get("type") == "text" and part["text"].startswith("{")]
            refs = next(row["output"]["native_evidence_refs"] for row in reversed(shown)
                        if (row.get("output") or {}).get("native_evidence_refs"))
            asks_links = self.kind == "source_link"
            answer = "\n".join(f"- {facts[key]}" + (f": {links[key]}" if asks_links else "") for key in facts)
            update = ({"id": "found", "status": "pending"} if asks_links and proof == "none" else
                      {"id": "found", "status": "verified", "evidence": [{"evidence_ref": row["evidence_ref"]} for row in refs]})
            return call("present_research_answer", {"answer": answer, "outcome_updates": [update],
                **({} if asks_links else {"next_steps": {"question": "?", "options": options}})})

    model = Model()
    with TestClient(create_app(runtime, AgentOrchestrator(model_client=model), registry)) as client:
        def ask(text):
            return client.post("/api/chat", json={"text": text, "conversation_id": "web:links"}).json()["text"]

        first = ask(prompt)
        assert all(fact in first for fact in facts.values()) and options[0] in first, first
        model.kind, model.step = "source_link", 0
        reply = ask("1")
    assert all(fact in reply for fact in facts.values()), reply
    assert all(link in reply for link in links.values()), reply
    assert "enough information" not in reply
    turns = [row for row in runtime.store.list_conversation_events("web:links")
             if row.get("event_type") == "conversation.chat_turn"]
    assert len(turns) == 2 and turns[-1]["response_fulfilled"] is (proof == "passage")
