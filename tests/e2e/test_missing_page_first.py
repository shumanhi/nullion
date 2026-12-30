"""The writer asks for a linked page before it writes, and the answer is written once from everything, in the web chat."""
from datetime import UTC, datetime

import pytest

FIRST, LIST = "https://bahn.test/preise", "https://bahn.test/dokument/7"


@pytest.mark.parametrize("opens, stubborn", [(True, False), (False, False), (True, True)])
def test_a_missing_page_is_opened_before_the_answer_is_written(tmp_path, monkeypatch, opens, stubborn):
    from fastapi.testclient import TestClient
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.plugins.browser_plugin.browser_reads import page_read_batch_schema
    from nullion.policy import BoundaryKind, BoundaryPolicyRule, GLOBAL_PERMISSION_PRINCIPAL, PolicyMode
    from nullion.tools import ToolRegistry, ToolResult, ToolRiskLevel, ToolSideEffectClass, ToolSpec
    from nullion.web_app import create_app
    from tests.e2e.test_quoted_reply_review_and_cleanup import call, isolate
    from tests.workflow_provider_protocol import workflow_provider_reply

    runtime = isolate(tmp_path, monkeypatch)
    monkeypatch.setenv("NULLION_BROWSER_SEARCH_ENGINES", "https://suche.test/finden?q={searchTerms}")
    runtime.store.add_boundary_policy_rule(BoundaryPolicyRule("read", GLOBAL_PERMISSION_PRINCIPAL,
        BoundaryKind.OUTBOUND_NETWORK, PolicyMode.ALLOW, "*", "fixture", datetime.now(UTC)))
    texts = {FIRST: "Die Preise stehen in der Preisliste der Linie 7.", **({LIST: "Linie 7: 16,00 Euro"} if opens else {})}
    reads, forms = [], []

    def read(call_):
        asked = [page["url"] for page in call_.arguments["pages"]]
        reads.append(asked)
        links = [{"text": "Preisliste Linie 7", "url": LIST}, {"text": "Fahrplan Linie 7", "url": "https://bahn.test/plan/7"}]
        return ToolResult(call_.invocation_id, call_.tool_name, "completed", {
            "status": "completed", "result_kind": "browser_page_collection",
            "pages": [{"status": "completed", "requested_url": url, "page_url": url, "read_kind": "text"} if url in texts else
                      {"status": "failed", "requested_url": url, "read_kind": "text", "failure_reason": "source_error"} for url in asked],
            "documents": [{"url": url, "text": texts[url], "links": links if url == FIRST else []} for url in asked if url in texts]})

    registry = ToolRegistry()
    registry.register(ToolSpec("browser_read_pages", "Read pages", ToolRiskLevel.LOW, ToolSideEffectClass.READ, False, 5,
                               capability_tags=("web",), independent_batch=("pages", "independent_pages"),
                               input_schema=page_read_batch_schema()), read)

    class Model:
        def create(self, **kw):
            tools = {tool["name"]: tool["input_schema"]["properties"] for tool in kw.get("tools") or ()}
            if (form := tools.get("present_research_answer")) is not None:
                forms.append(list(form))
                # A stubborn writer asks for the same page again and again.
                if "open_first" in form and (stubborn or len(forms) == 1):
                    return call("present_research_answer", {"pages_answer": "part_missing", "asked_words": "Was kostet", "open_first": ["P1-1"], "search_first": [], "answer": "", "outcomes": []})
                known = "16,00" in str(kw["messages"])
                return call("present_research_answer", {"answer": "Die Fahrt kostet 16,00 Euro." if known else "Der Preis ist offen.",
                    "outcomes": [{"id": "preis", "complete": known, "evidence": [
                        {"page": f"P{number}", "quote": "Linie 7: 16,00 Euro"} for number in (1, 2)] if known else []}]})
            if (reply := workflow_provider_reply(kw, completion=True)) is not None:
                return reply
            return call("request_tool_scope", {"capabilities": ["web"], "tool_names": ["browser_read_pages"],
                "required_tool_names": ["browser_read_pages"], "evidence_policy": "fresh", "named_site_search_pages": [FIRST],
                "initial_public_search": ["Preis Linie 7"],
                "required_outcomes": [{"id": "preis", "kind": "fact", "description": "Preis der Linie 7"}]})

    with TestClient(create_app(runtime, AgentOrchestrator(model_client=Model()), registry)) as client:
        reply = client.post("/api/chat", json={"text": "Was kostet die Linie 7?", "conversation_id": "web:preis"}).json()["text"]
    assert ("16,00 Euro" if opens else "Der Preis ist offen.") in reply, (reply, forms, reads)
    assert forms[0][:3] == ["pages_answer", "asked_words", "open_first"] and sum(LIST in asked for asked in reads) == 1, (forms, reads)
    assert len(forms) == (3 if stubborn else 2) and ("open_first" in forms[-1]) is False or not stubborn, forms
