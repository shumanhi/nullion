"""A plain question keeps the searches of its plan and is answered from their pages. No request leaves the container."""
from dataclasses import dataclass
from datetime import UTC, datetime
from urllib.parse import parse_qs, urlsplit

import pytest

from tests.e2e.test_quoted_reply_review_and_cleanup import call, isolate, text
from tests.workflow_provider_protocol import is_tool_scope_request, workflow_provider_reply


ENGINE = "https://one.test/find?q="
FILLER = {"Beschluss": "Allgemeine Angaben zum Ablauf des Treffens.\n", "Reacción": "Contexto general de la jornada.\n"}
# The answer to each part stands past the reader's limit on its own page.
FACTS = {"Beschluss": "Der Ausschuss hat den Leitzins um 0,25 Punkte angehoben.",
         "Reacción": "El índice principal cerró con una subida del 0,16 %."}
PARTS = {"Beschluss": "Beschluss des Ausschusses zum Leitzins", "Reacción": "Cierre del índice principal"}
QUERIES = {"Beschluss": "Leitzins Ausschuss Beschluss", "Reacción": "cierre índice principal Reacción"}
PAGES = {f"https://news{n}.test/story": key for n, key in enumerate(FACTS)}


def _shown(options):
    """Every text of the call, also what stands inside a tool result."""
    def texts(value):
        if isinstance(value, str):
            yield value
        elif isinstance(value, list):
            for part in value:
                yield from texts(part.get("text") or part.get("content") if isinstance(part, dict) else part)

    return "\n".join(part for message in options["messages"] for part in texts(message["content"]))


def _page(options, fact):
    """The page of the call that shows the fact."""
    for block in _shown(options).split("=== PAGE ")[1:]:
        if fact in block:
            return block.split()[0]
    return None


@pytest.mark.parametrize("source_link", [False, True])
def test_a_plain_question_goes_from_its_planned_searches_to_one_answer(tmp_path, monkeypatch, source_link):
    from fastapi.testclient import TestClient
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.plugins.browser_plugin import browser_config
    from nullion.plugins.browser_plugin.browser_reads import MAX_PAGE_TEXT_CHARS, page_read_batch_schema
    from nullion.plugins.browser_plugin.browser_research import captured_text_window
    from nullion.policy import BoundaryKind, BoundaryPolicyRule, GLOBAL_PERMISSION_PRINCIPAL, PolicyMode
    from nullion.tools import ToolRegistry, ToolResult, ToolRiskLevel, ToolSideEffectClass, ToolSpec
    from nullion.web_app import create_app

    runtime = isolate(tmp_path, monkeypatch)
    monkeypatch.setenv("NULLION_CODE_MODE", "off")
    monkeypatch.setenv("NULLION_BROWSER_SEARCH_ENGINES", ENGINE + "{searchTerms}")
    monkeypatch.setattr(browser_config, "_refused_until", {})
    monkeypatch.setattr(browser_config, "_refusal_waits", {})
    runtime.store.add_boundary_policy_rule(BoundaryPolicyRule("read", GLOBAL_PERMISSION_PRINCIPAL,
        BoundaryKind.OUTBOUND_NETWORK, PolicyMode.ALLOW, "*", "fixture", datetime.now(UTC)))
    reads, requests = [], []

    def opened(url):
        if key := PAGES.get(url):
            body = FILLER[key] * 1800
            return {"url": url, "document_title": PARTS[key], "atomic_text_capture": True, "links": [],
                    "text": f"{body}\n{FACTS[key]}\n{FILLER[key]}"}
        query = parse_qs(urlsplit(url).query)["q"][0]
        target = next(page for page, key in PAGES.items() if key == query.split()[-1])
        name = PARTS[PAGES[target]]
        return {"url": url, "document_title": f"{query} - 検索", "text": name, "atomic_text_capture": True,
                "publisher_collection": True, "links": [{"text": name, "url": target,
                "listing_content_link": True, "text_char_start": 0, "text_char_end": len(name)}]}

    def read(invocation):
        urls = [page["url"] for page in invocation.arguments["pages"]]
        reads.append(invocation.arguments["pages"])
        documents = [opened(url) for url in urls]
        for page, document in zip(invocation.arguments["pages"], documents):
            if len(document["text"]) > MAX_PAGE_TEXT_CHARS:  # The real reader's own rule for a page past its limit.
                document.update(captured_text_window(document["text"], MAX_PAGE_TEXT_CHARS, page["research_query"])
                                if page.get("research_query") else {"text": document["text"][:MAX_PAGE_TEXT_CHARS]})
        return ToolResult(invocation.invocation_id, invocation.tool_name, "completed", {
            "result_kind": "browser_page_collection", "documents": documents,
            "pages": [{"status": "completed", "read_kind": "text", "page_url": url, "requested_url": url}
                      for url in urls]})

    registry = ToolRegistry()
    registry.register(ToolSpec("browser_read_pages", "Pages", ToolRiskLevel.LOW, ToolSideEffectClass.READ, False, 3,
        capability_tags=("web",), independent_batch=("pages", "independent_pages"),
        input_schema=page_read_batch_schema()), read)

    @dataclass
    class Model:
        model: str = "saved"
        reasoning_effort: str = "medium"

        def create(self, **options):
            if reply := workflow_provider_reply(options, completion=True):
                return reply
            if is_tool_scope_request(options):
                return text('{"capabilities":[],"confidence":1}')
            if not options.get("tools"):
                return text("[]")
            requests.append(options)
            if len(requests) == 1:
                outcomes = [{"id": f"part{n}", "kind": "fact", "description": PARTS[key]} for n, key in enumerate(FACTS)]
                if source_link:
                    outcomes.append({"id": "page", "kind": "source_link", "description": "出典", "required": False})
                return call("request_tool_scope", {"capabilities": ["web", "browser"] if source_link else ["web"],
                    "tool_names": ["browser_read_pages"], "required_tool_names": ["browser_read_pages"],
                    "initial_public_search": [QUERIES[key] for key in FACTS], "required_outcomes": outcomes})
            assert len(reads) == 2, "No answer is written before the pages are read."
            pages = {key: _page(options, fact) for key, fact in FACTS.items()}
            answer = "\n".join(f"{FACTS[key]} [{page}]" for key, page in pages.items() if page)
            return call("present_research_answer", {"answer": answer or "-", "outcomes": [
                {"id": f"part{n}", "complete": True, "evidence": [{"page": pages[key], "quote": FACTS[key]}]}
                for n, key in enumerate(FACTS) if pages[key]]})

    with TestClient(create_app(runtime, AgentOrchestrator(model_client=Model()), registry)) as client:
        response = client.post("/api/chat", json={"conversation_id": f"web:plain-{source_link}",
                                                  "text": "会議で何が決まり、市場はどう反応しましたか？"})
    assert response.status_code == 200
    addresses = [[page["url"] for page in batch] for batch in reads]
    assert len(addresses) == 2 and set(addresses[1]) == set(PAGES), addresses
    # Each long page is searched for its own part, never for the other one.
    assert {page["url"]: page.get("research_query") for page in reads[1]} == {
        page: QUERIES[key] for page, key in PAGES.items()}
    # One call plans and one call answers. Neither page is searched again by the model.
    assert len(requests) == 2, [[tool["name"] for tool in request["tools"]] for request in requests]
    reply = response.json()["text"]
    assert all(fact in reply for fact in FACTS.values()), reply
