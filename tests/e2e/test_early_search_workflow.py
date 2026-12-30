"""The first search of a web question runs while its plan is still being written, and the finished plan decides, in the web chat."""
from datetime import UTC, datetime
import json
import threading

import pytest

PAGE = "https://haus.test/zeiten"


@pytest.mark.parametrize("told", ["same", "other", "nothing"])
def test_a_search_starts_during_the_plan_and_is_read_once(tmp_path, monkeypatch, told):
    from fastapi.testclient import TestClient
    from nullion import model_clients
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
    reads, begun, during = [], threading.Event(), []

    def read(call_):
        asked = [page["url"] for page in call_.arguments["pages"]]
        reads.append(asked)
        begun.set()
        return ToolResult(call_.invocation_id, call_.tool_name, "completed", {
            "status": "completed", "result_kind": "browser_page_collection",
            "pages": [{"status": "completed", "requested_url": url, "page_url": url, "read_kind": "text"} for url in asked],
            "documents": [{"url": url, "text": "Sonntag 10-17 Uhr." if url == PAGE else "検索", "links": []} for url in asked]})

    registry = ToolRegistry()
    registry.register(ToolSpec("browser_read_pages", "Read pages", ToolRiskLevel.LOW, ToolSideEffectClass.READ, False, 5,
                               capability_tags=("web",), independent_batch=("pages", "independent_pages"),
                               input_schema=page_read_batch_schema()), read)
    plan = {"capabilities": ["web"], "tool_names": ["browser_read_pages"], "required_tool_names": ["browser_read_pages"],
            "initial_public_search": ["Haus Zeiten"], "named_site_search_pages": [PAGE], "evidence_policy": "fresh",
            "required_outcomes": [{"id": "zeiten", "kind": "fact", "description": "Zeiten am Sonntag"}]}

    class Model:
        def create(self, **kw):
            if "present_research_answer" in {tool["name"] for tool in kw.get("tools") or ()}:
                return call("present_research_answer", {"answer": "Sonntag 10-17 Uhr.", "outcomes": [
                    {"id": "zeiten", "complete": True, "evidence": [
                        {"page": f"P{number}", "quote": "Sonntag 10-17 Uhr"} for number in (1, 2)]}]})
            if (reply := workflow_provider_reply(kw, completion=True)) is not None:
                return reply
            if told != "nothing" and not during:
                shown = json.dumps(plan if told == "same" else {**plan, "initial_public_search": ["Garten"]})
                model_clients._tell_argument_reader("start")
                model_clients._tell_argument_reader("feed", "request_tool_scope", shown[:shown.index('"required_outcomes"')])
                during.append(begun.wait(5))  # The goals are not written yet.
            return call("request_tool_scope", plan)

    with TestClient(create_app(runtime, AgentOrchestrator(model_client=Model()), registry)) as client:
        reply = client.post("/api/chat", json={"text": "Wann ist das Haus offen?", "conversation_id": "web:haus"}).json()["text"]
    assert "Sonntag 10-17 Uhr" in reply, (reply, reads)
    assert during == ([] if told == "nothing" else [True])
    # Only what the finished plan asks for counts, and it is not read a second time.
    assert sum(any("Haus" in url for url in asked) for asked in reads) == 1, reads
    assert len(reads) == (2 if told == "other" else 1), reads


def test_a_plan_without_a_page_read_ends_the_search_before_the_clean_up(tmp_path, monkeypatch):
    from fastapi.testclient import TestClient
    from nullion import model_clients
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.plugins.browser_plugin.browser_reads import page_read_batch_schema
    from nullion.policy import BoundaryKind, BoundaryPolicyRule, GLOBAL_PERMISSION_PRINCIPAL, PolicyMode
    from nullion.tools import ToolRegistry, ToolResult, ToolRiskLevel, ToolSideEffectClass, ToolSpec, tool_execution_cancelled
    from nullion.web_app import create_app
    from tests.e2e.test_quoted_reply_review_and_cleanup import isolate, text
    from tests.workflow_provider_protocol import workflow_provider_reply

    runtime = isolate(tmp_path, monkeypatch)
    monkeypatch.setenv("NULLION_BROWSER_SEARCH_ENGINES", "https://suche.test/finden?q={searchTerms}")
    runtime.store.add_boundary_policy_rule(BoundaryPolicyRule("read", GLOBAL_PERMISSION_PRINCIPAL,
        BoundaryKind.OUTBOUND_NETWORK, PolicyMode.ALLOW, "*", "fixture", datetime.now(UTC)))
    begun, ended, order = threading.Event(), threading.Event(), []

    def read(call_):
        begun.set()
        while not tool_execution_cancelled() and not ended.wait(.01):
            pass
        order.append("search ended" if tool_execution_cancelled() else "search left running")
        ended.set()
        return ToolResult(call_.invocation_id, call_.tool_name, "failed", {})

    registry = ToolRegistry()
    registry.register(ToolSpec("browser_read_pages", "Read pages", ToolRiskLevel.LOW, ToolSideEffectClass.READ, False, 5,
                               capability_tags=("web",), independent_batch=("pages", "independent_pages"),
                               input_schema=page_read_batch_schema()), read)
    # Only the turn's own clean-up comes after a search has begun.
    registry.register_cleanup_hook(lambda *_, **__: begun.is_set() and (ended.wait(3), order.append("clean-up")))

    class Model:
        def create(self, **kw):
            if (reply := workflow_provider_reply(kw, completion=True)) is not None:
                return reply
            if kw.get("tools") and not begun.is_set():
                model_clients._tell_argument_reader("start")
                model_clients._tell_argument_reader("feed", "request_tool_scope", json.dumps({
                    "capabilities": ["web"], "tool_names": ["browser_read_pages"], "required_tool_names": ["browser_read_pages"],
                    "initial_public_search": ["Haus Zeiten"], "named_site_search_pages": []}))
                assert begun.wait(5)
            return text("Welches Haus meinst du?")

    with TestClient(create_app(runtime, AgentOrchestrator(model_client=Model()), registry)) as client:
        reply = client.post("/api/chat", json={"text": "Wann ist das Haus offen?", "conversation_id": "web:haus"}).json()["text"]
    ended.set()
    assert "Welches Haus" in reply and order[0] == "search ended" and "clean-up" in order[1:], (reply, order)
