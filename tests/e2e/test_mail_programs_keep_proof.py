"""A program that reworks opened mails hands back the proof with the text, so nothing is looked up again."""
import json
import os

import pytest

from tests.workflow_provider_protocol import workflow_provider_reply

pytestmark = pytest.mark.skipif(os.environ.get("NULLION_RUN_E2E") != "1", reason="Container E2E")


@pytest.mark.parametrize("prompt,line,amount", [
    ("Quel est le total de mes reçus ?", "Reçu {} : montant réglé", "{} €"),
    ("領収書の合計はいくらですか", "領収書{}のお支払い合計金額はこちらです", "{}円"),
])
def test_a_later_program_returns_mail_passages_with_their_proof(tmp_path, monkeypatch, prompt, line, amount):
    from fastapi.testclient import TestClient
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.tools import ToolRegistry, register_email_plugin
    from nullion.web_app import create_app
    from tests.e2e.test_code_mode_read_workflows import _configure_account_fixture
    from tests.e2e.test_quoted_reply_review_and_cleanup import call, isolate

    runtime = isolate(tmp_path, monkeypatch)
    monkeypatch.setenv("NULLION_CODE_MODE", "read_only")
    _configure_account_fixture(runtime, tmp_path, monkeypatch)
    facts = [f"{line.format(i)} {amount.format(40 + i)}" for i in range(6)]
    same = "Merci pour votre confiance."
    mails = {f"mail-{i}": f"{'x ' * 4000}\n{fact}\n{same}\n{'z ' * 1500}" for i, fact in enumerate(facts)}
    registry = ToolRegistry()
    register_email_plugin(registry, email_searcher=lambda query, limit: [{"id": key, "subject": key} for key in mails],
                          email_reader=lambda key: {"id": key, "subject": key, "body": mails[key]})

    class Model:
        calls = 0
        refs = ()

        def create(self, **request):
            if reply := workflow_provider_reply(request, completion=True):
                return reply
            self.calls += 1
            if self.calls == 1:
                return call("request_tool_scope", {"capabilities": ["connector"], "tool_names": ["email_search", "email_read"],
                    "required_tool_names": ["email_search", "email_read"], "source_user_requested": True,
                    "connector_app_ids": ["google-mail"], "source_evidence": prompt,
                    "required_outcomes": [{"id": "total", "kind": "fact", "description": prompt}]})
            if self.calls == 2:
                reply = call("code_mode", {"tool_names": ["email_search", "email_read"], "code":
                    "hits = call_tool('email_search', {'query':'x', 'limit':10})['output']['results']\n"
                    "bodies = [call_tool('email_read', {'id':hit['id']})['output']['message']['body'] for hit in hits]\n"
                    "len(bodies)"})
            elif self.calls == 3:
                reply = call("code_mode", {"tool_names": [], "code":
                    "[[i, body.split('\\n')[1], body.split('\\n')[2], 'invented passage ' + str(i)]"
                    " for i, body in enumerate(bodies)]"})
            else:
                shown = [json.loads(part["text"]) for message in request["messages"] for block in message["content"]
                         if block.get("type") == "tool_result" for part in block["content"]
                         if part.get("type") == "text" and part["text"].startswith("{")]
                self.refs = next(row["output"]["native_evidence_refs"] for row in reversed(shown)
                                 if (row.get("output") or {}).get("native_evidence_refs"))
                return call("present_research_answer", {"answer": "\n".join(facts), "outcome_updates": [
                    {"id": "total", "status": "verified",
                     "evidence": [{"evidence_ref": row["evidence_ref"]} for row in self.refs]}]})
            reply["content"][0]["id"] = f"program-{self.calls}"
            return reply

    model = Model()
    with TestClient(create_app(runtime, AgentOrchestrator(model_client=model), registry)) as client:
        reply = client.post("/api/chat", json={"text": prompt, "conversation_id": "web:proof"}).json()
    assert [row["quote"] for row in model.refs] == facts, "Text in every mail, or in none, proves nothing"
    assert reply["type"] == "message" and all(fact in reply["text"] for fact in facts), reply
    turn = next(row for row in runtime.store.list_conversation_events("web:proof")
                if row.get("event_type") == "conversation.chat_turn")
    assert turn["response_fulfilled"] is True and model.calls == 4
    assert not [row for row in turn["tool_results"] if row["tool_name"] == "inspect_retained_evidence"]


def test_only_word_for_word_text_from_one_saved_place_gets_a_proof():
    from nullion.code_mode import _returned_text_references
    from nullion.tools import ToolResult

    def mail(key, body, status="completed"):
        return {"id": key, "status": status, "output": {
            "id": key, "evidence_scope": {"kind": "email_message"}, "message": {"id": key, "body": body}}}

    group = ToolResult("g", "email_read", "failed", {"result_kind": "email_message_batch", "complete": False, "messages": [
        mail("a", "Loyer payé : 700 €\nMerci beaucoup à vous"), mail("b", "Eau payée : 31 €\nMerci beaucoup à vous"),
        {"id": "c", "status": "failed", "error": "limit"}]}, error="email_batch_incomplete")
    again = ToolResult("r", "email_read", "completed", mail("a", "Loyer payé : 700 €\nMerci beaucoup à vous")["output"])
    file = ToolResult("f", "file_read", "completed", {"content": "Internet payé : 25 €"})
    lost = ToolResult("l", "file_read", "failed", {"content": "Assurance payée : 12 €"}, error="read_failed")
    value = {"rows": [["Loyer payé : 700 €"], ("Eau payée : 31 €", "Internet payé : 25 €")],
             "sum": "Total payé : 756 €", "thanks": "Merci beaucoup à vous", "bare": "31 €", "lost": "Assurance payée : 12 €"}
    found = _returned_text_references(value, [group, again, file, lost], known=set(), max_chars=2798)
    assert {row["quote"] for row in found} == {"Loyer payé : 700 €", "Eau payée : 31 €", "Internet payé : 25 €"}
    assert not _returned_text_references(value, [group, file], known={row["quote"] for row in found}, max_chars=2798)
    assert len(_returned_text_references(value, [group, file], known=set(), max_chars=80)) == 1
    twin = ToolResult("t", "email_read", "completed", mail("a", "Loyer payé : 700 €, autre compte")["output"])
    assert "Loyer payé : 700 €" not in {row["quote"] for row in _returned_text_references(
        value, [group, twin], known=set(), max_chars=2798)}, "One id in two accounts is two mails"


@pytest.mark.parametrize("prompt,fact", [("Quel est le total de mes reçus ?", "Montant payé : {} €"), ("領収書の合計はいくらですか", "合計金額 {}円")])
@pytest.mark.parametrize("ending", ["{'opened': len(ids)}", "while True: pass"])
def test_one_program_over_many_mails_is_enough_to_answer(tmp_path, monkeypatch, prompt, fact, ending):
    """Also when the program runs over its time limit after it opened them."""
    from fastapi.testclient import TestClient
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.tools import ToolRegistry, register_email_plugin
    from nullion.web_app import create_app
    from tests.e2e.test_code_mode_read_workflows import _configure_account_fixture
    from tests.e2e.test_quoted_reply_review_and_cleanup import call, isolate

    runtime = isolate(tmp_path, monkeypatch)
    monkeypatch.setenv("NULLION_CODE_MODE", "read_only")
    _configure_account_fixture(runtime, tmp_path, monkeypatch)
    filler = "\n".join(["Bonjour et merci"] * 300)
    facts = {f"mail-{i}": fact.format(4100 + i) for i in range(14)}
    endless, opened = ending.startswith("while"), []
    registry = ToolRegistry()

    def read(key):
        opened.append(key)
        return {"id": key, "subject": key, "body": f"{filler}\n{facts[key]}\n{filler}"}
    register_email_plugin(registry, email_searcher=lambda query, limit: [{"id": key, "subject": key} for key in facts],
                          email_reader=read)

    class Model:
        calls = 0
        shown = {}

        def create(self, **request):
            if reply := workflow_provider_reply(request, completion=True):
                return reply
            self.calls += 1
            if self.calls == 1:
                return call("request_tool_scope", {"capabilities": ["connector"], "tool_names": ["email_search", "email_read"],
                    "required_tool_names": ["email_search", "email_read"], "source_user_requested": True,
                    "connector_app_ids": ["google-mail"], "source_evidence": prompt,
                    "required_outcomes": [{"id": "total", "kind": "fact", "description": prompt}]})
            if self.calls == 2:
                return call("code_mode", {"tool_names": ["email_search", "email_read"], "code":
                    "hits = call_tool('email_search', {'query':'x', 'limit':14})['output']['results']\n"
                    "ids = [hit['id'] for hit in hits]\n"
                    "for key in ids:\n"
                    "    call_tool('email_read', {'id': key})\n"
                    + ending})
            text = next(part["text"] for message in reversed(request["messages"]) for block in message["content"]
                        if block.get("type") == "tool_result" for part in block["content"] if part.get("type") == "text")
            output = json.loads(text)["output"]
            names = {tool["name"] for tool in request["tools"]}
            if endless:
                assert output["reason"] == "code_mode_resource_limit" and "code_mode" not in names
                assert "inspect_retained_evidence" in names
            else:
                assert output["value"] == {"opened": 14}
            self.shown = {item["output"]["id"]: item["output"]["message"]["passages"]
                          for item in output["native_observations"] if item["tool_name"] == "email_read"}
            return call("present_research_answer", {"answer": "\n".join(facts.values()), "outcome_updates": [
                {"id": "total", "status": "verified",
                 "evidence": [{"evidence_ref": rows[0]["evidence_ref"]} for rows in self.shown.values()]}]})

    model = Model()
    with TestClient(create_app(runtime, AgentOrchestrator(model_client=model), registry)) as client:
        reply = client.post("/api/chat", json={"text": prompt, "conversation_id": "web:many"}).json()
    assert {key: facts[key] in rows[0]["text"] for key, rows in model.shown.items()} == dict.fromkeys(facts, True)
    assert reply["type"] == "message" and all(value in reply["text"] for value in facts.values()), reply
    turn = next(row for row in runtime.store.list_conversation_events("web:many")
                if row.get("event_type") == "conversation.chat_turn")
    assert turn["response_fulfilled"] is True and model.calls == 3
    assert sorted(opened) == sorted(facts), "No mail is opened twice"


@pytest.mark.parametrize("prompt,label", [("Combien a coûté la pièce du milieu ?", "Pièce du milieu : 5,25 €"), ("真ん中の部品はいくらですか", "真ん中の部品 5.25円")])
def test_an_amount_left_out_of_the_passages_is_found_by_a_look(tmp_path, monkeypatch, prompt, label):
    from fastapi.testclient import TestClient
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.tools import ToolRegistry, register_email_plugin
    from nullion.web_app import create_app
    from tests.e2e.test_code_mode_read_workflows import _configure_account_fixture
    from tests.e2e.test_quoted_reply_review_and_cleanup import call, isolate

    runtime = isolate(tmp_path, monkeypatch)
    monkeypatch.setenv("NULLION_CODE_MODE", "read_only")
    _configure_account_fixture(runtime, tmp_path, monkeypatch)
    gap = "\n" + "Bonjour et merci\n" * 60
    amounts = [f"Position {i} : {80 + i},10 €" for i in range(14)]
    body = gap * 6 + gap.join([*amounts[:7], label, *amounts[7:]]) + gap
    registry = ToolRegistry()
    register_email_plugin(registry, email_searcher=lambda query, limit: [{"id": f"mail-{i}", "subject": "S"} for i in range(10)],
                          email_reader=lambda key: {"id": key, "subject": "S", "body": body if key == "mail-4" else gap * 25})

    class Model:
        calls = 0
        left_out = None

        def create(self, **request):
            if reply := workflow_provider_reply(request, completion=True):
                return reply
            self.calls += 1
            if self.calls == 1:
                return call("request_tool_scope", {"capabilities": ["connector"], "tool_names": ["email_search", "email_read"],
                    "required_tool_names": ["email_search", "email_read"], "source_user_requested": True,
                    "connector_app_ids": ["google-mail"], "source_evidence": prompt,
                    "required_outcomes": [{"id": "price", "kind": "fact", "description": prompt}]})
            if self.calls == 2:
                return call("code_mode", {"tool_names": ["email_search", "email_read"], "code":
                    "hits = call_tool('email_search', {'query':'x', 'limit':10})['output']['results']\n"
                    "for hit in hits:\n    call_tool('email_read', {'id': hit['id']})\n{'opened': len(hits)}"})
            shown = [json.loads(part["text"])["output"] for message in request["messages"] for block in message["content"]
                     if block.get("type") == "tool_result" for part in block["content"]
                     if part.get("type") == "text" and part["text"].startswith("{")]
            if self.calls == 3:
                assert label not in json.dumps(request["messages"], ensure_ascii=False)
                row = next(row for row in shown[-1]["native_observations"] if row["output"].get("id") == "mail-4")
                self.left_out = row["output"]["message"]["passages_omitted"]
                reply = call("code_mode", {"tool_names": ["inspect_retained_evidence"], "code":
                    f"call_tool('inspect_retained_evidence', {{'requests': [{ {**row['inspection_request'], 'offset': body.index(label) - 50, 'length': 400}!r}]}})['output']"})
                reply["content"][0]["id"] = "look"
                return reply
            window = shown[-1]["value"]["windows"][0]
            proof = next(row for row in window["evidence_blocks"]
                         if label in window["content"][row["offset"]:row["offset"] + row["length"]])
            return call("present_research_answer", {"answer": label, "outcome_updates": [
                {"id": "price", "status": "verified", "evidence": [{"evidence_ref": proof["evidence_ref"], "quote": label}]}]})

    model = Model()
    with TestClient(create_app(runtime, AgentOrchestrator(model_client=model), registry)) as client:
        reply = client.post("/api/chat", json={"text": prompt, "conversation_id": "web:look"}).json()
    assert model.left_out and model.left_out > 0
    assert reply["type"] == "message" and label in reply["text"], reply
    turn = next(row for row in runtime.store.list_conversation_events("web:look")
                if row.get("event_type") == "conversation.chat_turn")
    assert turn["response_fulfilled"] is True and model.calls == 4
    look, = [row for row in turn["tool_results"] if row["tool_name"] == "inspect_retained_evidence"]
    assert look["status"] == "completed"


@pytest.mark.parametrize("prompt,words,side", [
    ("Wer ist jeweils die Kontaktperson?", "Kontakt: Frau Muster{}.", "Vielen Dank für Ihre Nachricht und bis bald."),
    ("それぞれの担当者は誰ですか", "担当者は{}さんです。", "ご連絡ありがとうございます。またよろしくお願いいたします。"),
])
def test_facts_in_words_are_not_looked_up_again_after_later_steps(tmp_path, monkeypatch, prompt, words, side):
    """Every mail that leaves the view costs the model one more request before it can answer."""
    from fastapi.testclient import TestClient
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.tools import ToolRegistry, register_email_plugin
    from nullion.web_app import create_app
    from tests.e2e.test_code_mode_read_workflows import _configure_account_fixture
    from tests.e2e.test_quoted_reply_review_and_cleanup import call, isolate

    runtime = isolate(tmp_path, monkeypatch)
    monkeypatch.setenv("NULLION_CODE_MODE", "read_only")
    _configure_account_fixture(runtime, tmp_path, monkeypatch)
    filler = "\n".join([side] * (1400 // len(side)))
    facts = {f"mail-{i}": words.format(chr(65 + i) * 3) for i in range(14)}
    registry = ToolRegistry()
    register_email_plugin(registry, email_searcher=lambda query, limit: [{"id": key, "subject": key} for key in facts],
                          email_reader=lambda key: {"id": key, "subject": key, "body": f"{filler}\n{facts[key]}\n{filler}"})

    class Model:
        calls = 0
        looked_up = ()

        def create(self, **request):
            if reply := workflow_provider_reply(request, completion=True):
                return reply
            self.calls += 1
            if self.calls == 1:
                return call("request_tool_scope", {"capabilities": ["connector"], "tool_names": ["email_search", "email_read"],
                    "required_tool_names": ["email_search", "email_read"], "source_user_requested": True,
                    "connector_app_ids": ["google-mail"], "source_evidence": prompt,
                    "required_outcomes": [{"id": "people", "kind": "fact", "description": prompt}]})
            if self.calls == 2:
                reply = call("code_mode", {"tool_names": ["email_search", "email_read"], "code":
                    "hits = call_tool('email_search', {'query':'x', 'limit':14})['output']['results']\n"
                    "for hit in hits:\n    call_tool('email_read', {'id': hit['id']})\n{'opened': len(hits)}"})
            elif self.calls < 5:
                reply = call("code_mode", {"tool_names": [], "code": f"[row['subject'] for row in hits][{self.calls}:]"})
            else:
                # Read what this request shows, as the provider gets it.
                blocks, refs = [], {}
                for message in request["messages"]:
                    for block in message["content"]:
                        if block.get("type") == "tool_result":
                            blocks += [json.loads(part["text"]) for part in block["content"] if part["text"].startswith("{")]

                def walk(value):
                    if isinstance(value, dict):
                        for part in value.get("evidence_blocks") or ():
                            text = value.get("body", "")[part["offset"]:part["offset"] + part["length"]]
                            refs.update({key: part["evidence_ref"] for key, fact in facts.items() if fact in text})
                        for part in (*(value.get("passages") or ()), *(value.get("facts") or ())):
                            refs.update({key: part["evidence_ref"] for key, fact in facts.items()
                                         if fact in part["text"] and part.get("evidence_ref")})
                        value = list(value.values())
                    if isinstance(value, list):
                        for item in value:
                            walk(item)

                walk(blocks)
                self.looked_up = [key for key in facts if key not in refs]
                assert not self.looked_up, f"{len(self.looked_up)} of {len(facts)} mails have to be looked up again"
                return call("present_research_answer", {"answer": "\n".join(facts.values()), "outcome_updates": [
                    {"id": "people", "status": "verified", "evidence": [{"evidence_ref": ref} for ref in refs.values()]}]})
            reply["content"][0]["id"] = f"program-{self.calls}"
            return reply

    model = Model()
    with TestClient(create_app(runtime, AgentOrchestrator(model_client=model), registry)) as client:
        reply = client.post("/api/chat", json={"text": prompt, "conversation_id": "web:words"}).json()
    assert model.looked_up == [], f"{len(model.looked_up)} mails left the view"
    assert reply["type"] == "message" and all(fact in reply["text"] for fact in facts.values()), reply
    assert model.calls == 5
