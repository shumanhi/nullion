"""Exercise native discovery through the chat route without network access."""
import os
import time
from statistics import mean
from datetime import UTC, datetime

import pytest

from tests.e2e.test_quoted_reply_review_and_cleanup import call, isolate, text
from tests.workflow_provider_protocol import is_tool_scope_request, quoted_item, workflow_provider_reply


@pytest.mark.skipif(os.environ.get("NULLION_RUN_E2E") != "1", reason="Docker E2E")
@pytest.mark.parametrize("question", ["休館日は？", "¿Qué día cierra el museo?"])
@pytest.mark.parametrize("citation", ["implicit", "brave-code", "brave-pending", "brave-permitted", "declared", "skipped", "nested", "direct", "links", "listing", "scoped", "supplied", "supplied-bare", "brief", "navigate"])
def test_required_page_after_search(tmp_path, monkeypatch, question, citation, record_property):
    from fastapi.testclient import TestClient
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.policy import BoundaryKind, BoundaryPolicyRule, GLOBAL_PERMISSION_PRINCIPAL, PolicyMode
    from nullion.tools import (ToolRegistry, ToolResult, ToolRiskLevel, ToolSideEffectClass, ToolSpec,
                               register_search_plugin)
    from nullion.web_app import create_app

    runtime = isolate(tmp_path, monkeypatch)
    via_program = citation == 'brave-code'
    monkeypatch.setenv('NULLION_CODE_MODE', 'on' if via_program else 'off')
    monkeypatch.setenv("NULLION_ENABLED_PLUGINS", "search_plugin")
    monkeypatch.setenv('NULLION_PROVIDER_BINDINGS', 'search_plugin=brave_search_provider')
    monkeypatch.setenv('NULLION_BRAVE_SEARCH_API_KEY', 'fixture-key')
    provider_case = citation.startswith("brave-")
    selector = '*'
    if provider_case:
        from nullion.providers import resolve_plugin_provider_kwargs
        permitted = citation == "brave-permitted"
        selector = "api.search.brave.com" if permitted else "bing.com"
        citation = "implicit"
    runtime.store.add_boundary_policy_rule(BoundaryPolicyRule(
        'preferred-link-fixture', GLOBAL_PERMISSION_PRINCIPAL, BoundaryKind.OUTBOUND_NETWORK,
        PolicyMode.ALLOW, selector, 'fixture', datetime.now(UTC)))
    registry = ToolRegistry()
    destination = "https://museum.test/visit"
    answer = "休館日 miércoles"
    menus = []
    if citation != "implicit":
        question += " 公式リンク / enlace oficial"
    scoped_entry = citation == "scoped"
    bare = citation == "supplied-bare"
    supplied = bare or citation == "supplied"
    navigate = citation == "navigate"
    brief = citation in {"brief", "navigate"}
    if scoped_entry or supplied or brief:
        citation = "listing"
    direct = citation in {"direct", "links", "listing"}
    if direct:
        question = ("公式リンク / enlace oficial" if citation == "links" else question) + " https://museum.test"
    if supplied or brief:
        question += "/visit"
    if navigate:
        destination = "https://www.museum.test/visit"
    reads = []

    def read(invocation):
        if invocation.tool_name == "browser_navigate":
            return ToolResult(invocation.invocation_id, invocation.tool_name, "completed",
                              {"result_kind": "browser_navigation", "page_url": destination})
        if supplied:
            assert invocation.flow_context.get("_supplied_page_content") is (True if bare else None)
        reads.append(invocation.tool_name)
        if brief and len(reads) == 2:
            url = destination + "/1/story"
            if navigate:
                assert invocation.flow_context["_linked_read_urls"] == [url]
                return _article_read(invocation, url)
            assert invocation.arguments["pages"] == [{"url": url, "read_kind": "text"}]
            return ToolResult(invocation.invocation_id, invocation.tool_name, "completed", {
                "result_kind": "browser_page_collection",
                "pages": [{"page_url": url, "requested_url": url, "status": "completed", "read_kind": "text"}],
                "documents": [{"url": url, "document_title": "Artículo", "publisher_article": True,
                               "text": "El museo cierra el miércoles a las 13:45."}]})
        if citation == "listing":
            return ToolResult(invocation.invocation_id, invocation.tool_name, "completed", {
                "result_kind": "browser_page_collection",
                **({"documents": [{"url": destination, "document_title": "Horario",
                                    "text": "El horario de entrada es 14:27.", "atomic_text_capture": True,
                                    "links": [], "truncated": False}]} if bare else {}),
                "source_record_collections": [*([{"path": ["documents"], "identity_fields": ["url"],
                                                 "context_fields": ["text", "url"], "cardinality": "many"}] if bare else []),
                                              {"path": ["items"], "identity_fields": ["source_page_url", "source_index"],
                    "context_fields": ["title", "price_text", "numeric_snippets", "date_time", "venue", "url"],
                    "cardinality": "many"}],
                "items": ([{"url": "https://guide.test/" + str(n), "title": f"Archive {n}",
                            "source_page_url": "https://guide.test/visit", "source_index": n}
                           for n in range(20)] if brief and not navigate else []) + [{"url": destination + f"/{n}/story", "title": answer if n == 1 else f"別館{n}",
                           "source_page_url": destination, "source_index": n, "compact_text": "本" * 1800}
                          for n in range(1, 21)],
                "pages": ([{"page_url": "https://guide.test/visit", "status": "completed", "read_kind": "items"}]
                          if brief and not navigate else []) + [{"page_url": destination, "status": "completed", "read_kind": "items"}]})
        return ToolResult(invocation.invocation_id, invocation.tool_name, "completed", {
            "result_kind": "browser_page_collection",
            "documents": [{"url": destination, "document_title": "Museum", "text": answer}],
            "pages": [{"page_url": destination, "requested_url": destination,
                       "status": "completed", "read_kind": "text"}],
        })

    def search(query, limit):
        return [{"url": "https://guide.test/visit", "title": "Guide", "snippet": "Hours"},
                {"url": destination, "title": "Museum", "snippet": "Visit"}]

    for name in ("browser_read_pages", "browser_navigate"):
        registry.register(ToolSpec(name, "Read public pages", ToolRiskLevel.LOW,
            ToolSideEffectClass.READ, False, 20, capability_tags=("web",),
            input_schema={"type": "object"}), read)
    contacts = []
    if provider_case:
        def transport(url, **kwargs):
            contacts.append(url)
            return {"web": {"results": [dict(row, description=row["snippet"]) for row in search(question, 5)]}}
        monkeypatch.setattr("nullion.providers._request_json", transport)
        register_search_plugin(registry, **resolve_plugin_provider_kwargs(
            plugin_name="search_plugin", provider_name="brave_search_provider"))
    else:
        monkeypatch.setattr("nullion.providers.resolve_plugin_provider_kwargs", lambda **_: {"web_searcher": search})
        register_search_plugin(registry, web_searcher=search)

    class Model:
        def create(self, **options):
            if reply := workflow_provider_reply(options, completion=True):
                return reply
            if is_tool_scope_request(options):
                return text('{"capabilities":[],"confidence":1}')
            menus.append({tool["name"] for tool in options["tools"]} - {"PresentUserChoices"})
            if via_program and len(menus) > 2:
                time.sleep(3)  # Simulate a slow, unnecessary model retry after suspension.
            if direct and len(menus) == 1:
                if navigate:
                    return call("browser_navigate", {"url": destination})
                if supplied:
                    assert "call browser_read_pages first" in options["system"]
                    assert "read_kind=text" in options["system"] and "read_kind=items" in options["system"]
                    if bare:
                        return call("browser_read_pages", {"pages": [{"url": destination}]})
                    return call("browser_read_pages", {"pages": [{"url": destination, "read_kind": "items"}], "independent_pages": True})
                assert "web_search" in menus[-1]
                return call("web_search", {"queries": [question]} if citation == "listing" else
                            {"queries": [question], "independent_queries": True})
            if direct and not supplied and len(menus) == 2:
                if navigate:
                    return call("browser_read_pages", {"pages": [{"url": destination, "read_kind": "items"}]})
                assert "Only search results" in options["system"]
                assert question in options["messages"][-1]["content"][-1]["text"]
                assert "browser_read_pages" in menus[-1]
                reader = next(tool for tool in options["tools"] if tool["name"] == "browser_read_pages")
                assert reader["input_schema"] == {"type": "object"}
                if brief:
                    assert destination in options["messages"][-1]["content"][-1]["text"]
                    return call("browser_read_pages", {"pages": [
                        {"url": "https://guide.test/visit", "read_kind": "items"},
                        {"url": destination, "read_kind": "items"}], "independent_pages": True})
                if citation == "links":
                    return text(f"[Museum]({destination})")
            if direct and reads:
                assert "cite each finding" in options["system"]
                if citation == "listing":
                    assert "group related coverage" in options["system"]
                    assert "Honor explicit requests" in options["system"]
                    if brief:
                        packet = options["messages"][-1]["content"][-1]["text"]
                        if len(reads) == 1:
                            assert "web_search" in menus[-1] and "browser_read_pages" in menus[-1]
                            assert len(options["messages"]) > 1
                            assert "read_kind=text" in options["system"] and "independent_pages=true" in options["system"]
                            assert "headlines or links alone" in options["system"]
                            assert packet.rstrip().endswith(question) and "call browser_read_pages" not in packet
                            if navigate:
                                assert destination + "/1/story" in packet and "Archive" not in packet
                            else:
                                assert packet.index(destination + "/1/story") < packet.index("Archive 0")
                                assert "https://guide.test/visit" in packet
                            return call("browser_read_pages", {"pages": [
                                {"url": destination + "/1/story", **({} if navigate else {"read_kind": "text"})}], "independent_pages": True})
                        assert "Opened articles" in packet and "Artículo" in packet and "/2/story" not in packet
                        assert "13:45" in packet
                        return text(f"[{answer}]({destination}/1/story) 13:45")
                    if bare:
                        assert "14:27" in str(options["messages"])
                    for n in (1, 2):
                        assert destination + f"/{n}/story" in str(options["messages"])
                    return text(f"[{answer}]({destination}/1/story)")
            if len(menus) == 1:
                scope = next(t for t in options["tools"] if t["name"] == "request_tool_scope")
                if "required_outcomes" in scope["input_schema"].get("properties", {}):
                    assert "articles_as_items=true" in options["system"]
                assert "initial_public_search" in scope["description"] and "source_link" in scope["description"]
                if citation == "nested":
                    return call("request_tool_scope", {
                        "capabilities": ["web"], "tool_names": ["web_search"], "artifact_extensions": [],
                        "initial_public_search": [{"outcome": "result", "fields": {
                            "outcome": "result", "query": question}}],
                        "required_outcomes": [{"id": "result", "description": "fact",
                            "itemized": {"answer": {"id": "result", "label": "Fact", "source_labels": []}}}],
                    })
                if citation != "implicit":
                    return call("request_tool_scope", {
                        "capabilities": ["web"], "tool_names": ["web_search", "browser_read_pages"],
                        "initial_public_search": [question], "artifact_extensions": [],
                        "required_outcomes": [{"id": "source", "kind": "source_link", "description": question}],
                    })
                return call("request_tool_scope", {"capabilities": ["web"], "tool_names": ["web_search"],
                    "artifact_extensions": [], "source_evidence": "", "source_user_requested": False})
            if citation == "skipped":
                return text(f"{answer} [出典]")
            if citation == "declared" and reads:
                from tests.e2e.test_focused_public_research import _captured_document
                ref = _captured_document(options, destination)["opened_source_evidence_ref"]
                return call("present_research_answer", {
                    "answer": f"{answer} [Museum]({destination})",
                    "outcome_updates": [{"id": "source", "status": "verified", "evidence": [{"evidence_ref": ref}]}],
                })
            if "present_research_answer" in menus[-1] and citation == "nested":
                return call("present_research_answer", {"items": [quoted_item(options, "result", "Museum", result=answer)]})
            if citation in {"implicit", "nested"} and len(menus) == 2:
                if via_program:
                    return call("code_mode", {"tool_names": ["web_search"],
                        "code": f"call_tool('web_search', {{'query': {question!r}}})"})
                assert "No search has run" in options["messages"][-1]["content"][0]["text"]
                return call("web_search", {"queries": [question], "independent_queries": True})
            if (citation == "declared" or (direct and not reads)
                    or (not reads and menus[-1] == {"browser_read_pages"})):
                return call("browser_read_pages", {"pages": [{"url": destination, "read_kind": "items" if citation == "listing" else "text"}],
                                                  "independent_pages": True})
            return text(f"{answer} [Museum]({destination})")

    if scoped_entry:
        from nullion.turn_context_policy import ScopedTurnToolRegistry, TurnToolEvidence, TurnToolScopeDecision

        scoped = ScopedTurnToolRegistry(registry, evidence=TurnToolEvidence(
            has_url_target=True, current_user_message=question),
            tool_scope_decision=TurnToolScopeDecision(requested_tool_names=("web_search",)))
        result = AgentOrchestrator(model_client=Model()).run_turn(
            conversation_id="web:scoped-listing", principal_id="user:admin", user_message=question,
            conversation_history=[], tool_registry=scoped, policy_store=runtime.store, approval_store=runtime.store)
        assert [r.tool_name for r in result.tool_results if r.status == "completed"] == [
            "web_search", "browser_read_pages"], (menus, result.final_text)
        assert answer in result.final_text and f"({destination}/1/story)" in result.final_text
        assert f"({destination}/2/story)" not in result.final_text
        return
    conversation = "web:compact-search"
    with TestClient(create_app(runtime, AgentOrchestrator(model_client=Model()), registry)) as client:
        durations = []
        for index in range(2 if via_program else 1):
            if index:
                menus.clear()
                conversation += "-next"
                question += " ②"
            start = time.monotonic()
            response = client.post("/api/chat", json={"conversation_id": conversation, "text": question})
            durations.append(time.monotonic() - start)
            if via_program:
                assert response.json()["type"] == "approval_required" and len(menus) == 2
        if via_program:
            record_property("mean_approval_seconds", mean(durations))
            assert mean(durations) < 3
    turn = next(row for row in runtime.store.list_conversation_events(conversation)
                if row["event_type"] == "conversation.chat_turn")
    visible = response.json()["text"]
    if provider_case:
        if not permitted:
            assert response.json()["type"] == "approval_required", visible
            assert "api.search.brave.com" in response.json()["tool_detail"]
            assert not contacts
            assert len(menus) == 2, menus
            if via_program:
                assert turn["tool_results"][-1]["output"]["reason"] == "code_mode_awaiting_approval"
            return
        assert len(contacts) == 1 and contacts[0].startswith("https://api.search.brave.com/"), visible
    if direct:
        expected = ["web_search"] if citation == "links" else ["web_search", "browser_read_pages"]
        if brief:
            if navigate:
                expected[0] = "browser_navigate"
            expected.append("browser_read_pages")
            assert "13:45" in visible, visible
        if supplied:
            expected = ["browser_read_pages"]
        assert [r["tool_name"] for r in turn["tool_results"]] == expected, (visible, menus)
        assert turn["response_fulfilled"] and destination in visible
        if citation == "listing":
            assert f"({destination}/1/story)" in visible and f"({destination}/2/story)" not in visible
        assert (not reads if citation == "links" else answer in visible)
        return
    if citation == "skipped":
        assert not reads and not turn["response_fulfilled"], (visible, menus)
        assert any(r["tool_name"] == "web_search" and r["status"] == "completed" for r in turn["tool_results"])
        return
    if citation == "nested":
        # A plan with its parts in the wrong place is read as meant, without another model call.
        assert "outcome_validation_error" not in turn["tool_results"][0]["output"]
        assert "web_search" in menus[1]
    if citation == "implicit":
        assert menus[1:3] == [{"web_search", "browser_read_pages", "request_tool_scope"},
                          {"browser_read_pages"}], (menus, visible)
    assert [r["tool_name"] for r in turn["tool_results"] if r["status"] == "completed"] == [
        "request_tool_scope", "web_search", "browser_read_pages"]
    assert turn["response_fulfilled"] and answer in visible and destination in visible, visible


@pytest.mark.skipif(os.environ.get("NULLION_LIVE_STAGE_E2E") != "1", reason="Authorized live Stage only")
def test_live_stage_public_lookup(record_property):
    from pathlib import Path
    from uuid import uuid4
    from scripts import live_stage_chat_contract_probe as probe

    base = os.environ.get("NULLION_LIVE_BASE_URL", "http://127.0.0.1:8753").rstrip("/")
    db = Path(os.environ.get("NULLION_LIVE_RUNTIME_DB", str(Path.home() / ".nullion-stage/runtime.db")))
    assert db.exists()
    assert probe.shared_live_baseline(["--base-url", base, "--runtime-db", str(db),
        "--scenario", "simple", "--scenario", "weather", "--repeat", "2"]) == 0
    question = "What day of the week is The Met Fifth Avenue in New York normally closed? Check the museum’s official website and link to it."
    conversation = f"web:public-check-{uuid4().hex}"
    reply, elapsed = probe._post_json(f"{base}/api/chat", {"text": question, "conversation_id": conversation},
                                      timeout=600)
    record_property("public_lookup_elapsed", elapsed)
    turn = probe._chat_turn_for_user_message_with_poll(db, conversation, question)
    assert turn and turn["response_fulfilled"], reply["text"]
    official = "https://www.metmuseum.org/plan-your-visit"
    assert "wednesday" in reply["text"].lower() and official in reply["text"]
    completed = [r for r in turn["tool_results"] if r["status"] == "completed"]
    assert any(r["tool_name"] == "web_search" for r in completed)
    assert any(page.get("page_url", "").rstrip("/") == official and page.get("status") == "completed"
               for r in completed if r["tool_name"] == "browser_read_pages" for page in r["output"]["pages"])


def _article_read(invocation, url, *, body="El museo cierra el miércoles a las 13:45.", article=True, foreign=False):
    from nullion.plugins.browser_plugin.browser_reads import read_pages
    from nullion.plugins.browser_plugin.browser_tools import BrowserTools
    from nullion.plugins.browser_plugin.browser_session import BrowserSessionPool
    from nullion.plugins.browser_plugin.browser_policy import BrowserPolicy

    class Browser:
        async def navigate(self, session, target):
            assert target == url

        async def run_js(self, session, script):
            if script == "() => location.href":
                return url
            result = {"url": url, "items": [{"title": "著者", "url": url + "/author", "source_index": 1}]}
            if "event_page:" in script:
                result["event_page"] = {
                    "url": url + "/other" if foreign else url, "document_title": "Artículo", "links": [],
                    "open_graph_markup": '<meta property="og:type" content="article">' if article else "",
                    "text": body if '"captureText": true' in script else "",
                }
            return result

        async def close_session(self, session):
            pass

    owner = BrowserTools(backend=Browser(), pool=BrowserSessionPool(), policy=BrowserPolicy())
    return read_pages(owner, invocation)
