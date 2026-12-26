"""One refused search must not lose its part of the question. No request leaves the container."""
from dataclasses import dataclass
from datetime import UTC, datetime
from urllib.parse import parse_qs, urlsplit

import pytest

from tests.e2e.test_quoted_reply_review_and_cleanup import call, isolate, text
from tests.workflow_provider_protocol import is_tool_scope_request, quoted_item, workflow_provider_reply


ENGINES = "https://one.test/find?q=", "https://two.test/find?q="
# Two parts of one question, each found only by its own search.
SHOWS = {"光の庭": ("北館", "会場は北館です。"), "Éclats": ("南館", "会場は南館です。")}


@pytest.mark.parametrize("refused", [(), ("南館",), ("北館",)])
def test_the_part_whose_search_was_refused_is_still_answered(tmp_path, monkeypatch, refused):
    from fastapi.testclient import TestClient
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.plugins.browser_plugin import browser_config
    from nullion.plugins.browser_plugin.browser_reads import page_read_batch_schema
    from nullion.policy import BoundaryKind, BoundaryPolicyRule, GLOBAL_PERMISSION_PRINCIPAL, PolicyMode
    from nullion.tools import ToolRegistry, ToolResult, ToolRiskLevel, ToolSideEffectClass, ToolSpec
    from nullion.web_app import create_app

    runtime = isolate(tmp_path, monkeypatch)
    monkeypatch.setenv("NULLION_CODE_MODE", "off")
    monkeypatch.setenv("NULLION_BROWSER_SEARCH_ENGINES", " ".join(f"{engine}{{searchTerms}}" for engine in ENGINES))
    monkeypatch.setattr(browser_config, "_refused_until", {})
    monkeypatch.setattr(browser_config, "_refusal_waits", {})
    runtime.store.add_boundary_policy_rule(BoundaryPolicyRule("read", GLOBAL_PERMISSION_PRINCIPAL,
        BoundaryKind.OUTBOUND_NETWORK, PolicyMode.ALLOW, "*", "fixture", datetime.now(UTC)))
    own = {f"https://hall{n}.test/show": {"url": f"https://hall{n}.test/show", "document_title": name,
           "observed_title": name, "text": f"{name}\n{place}", "atomic_text_capture": True, "links": []}
           for n, (name, (_, place)) in enumerate(SHOWS.items())}
    pages = dict(zip((hall for hall, _ in SHOWS.values()), own.values()))
    reads, requests = [], []

    def opened(url):
        if url in own:
            return own[url]
        query = parse_qs(urlsplit(url).query)["q"][0]
        hall = query.split()[-1]
        if url.startswith(ENGINES[0]) and hall in refused:
            return None
        name = pages[hall]["document_title"]
        return {"url": url, "document_title": f"{query} - 検索", "text": name, "atomic_text_capture": True,
                "publisher_collection": True, "links": [{"text": name, "url": pages[hall]["url"],
                "listing_content_link": True, "text_char_start": 0, "text_char_end": len(name)}]}

    def read(invocation):
        urls = [page["url"] for page in invocation.arguments["pages"]]
        reads.append(urls)
        found = {url: opened(url) for url in urls}
        documents = [document for document in found.values() if document]
        return ToolResult(invocation.invocation_id, invocation.tool_name, "completed" if documents else "failed", {
            "result_kind": "browser_page_collection", "documents": documents, "pages": [
                {"status": "completed", "read_kind": "text", "page_url": url, "requested_url": url} if document else
                {"status": "failed", "read_kind": "text", "requested_url": url, "failure_reason": "source_error",
                 "status_code": 429} for url, document in found.items()]}, error=None if documents else "Refused")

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
            if "present_research_answer" not in {tool["name"] for tool in options["tools"]}:
                return call("request_tool_scope", {"capabilities": ["browser"], "evidence_policy": "fresh",
                    "tool_names": ["browser_read_pages"], "required_tool_names": ["browser_read_pages"],
                    "initial_public_search": [{"outcome": "shows", "query": f"展覧会 {hall}", "fields": ["place"]}
                                              for hall in pages],
                    "required_outcomes": [{"id": "shows", "kind": "fact", "description": "展覧会と会場", "itemized": {
                        "allow_alternative_items": True, "minimum": 2,
                        "fields": [{"id": "place", "label": "会場"}]}}]})
            items = []
            for url, page in own.items():
                if not any(url in batch for batch in reads):
                    continue
                name, place = page["text"].split("\n")
                items.append(quoted_item(options, "shows", name, place=place))
            return call("present_research_answer", {"items": items})

    with TestClient(create_app(runtime, AgentOrchestrator(model_client=Model()), registry)) as client:
        response = client.post("/api/chat", json={"conversation_id": f"web:partly-{len(refused)}{''.join(refused)}",
                                                  "text": "展覧会を二つと会場を教えてください。"})
    assert response.status_code == 200
    reply, searched = response.json()["text"], [url for batch in reads for url in batch if url not in own]
    assert all(name in reply and place in reply for name, (_, place) in SHOWS.items()), (reply, reads)
    # Only the refused search is asked again, once, and no other model call is spent on it.
    assert [url.startswith(ENGINES[1]) for url in searched].count(True) == len(refused), reads
    assert len(requests) == 2 and all(sum(url in batch for batch in reads) == 1 for url in own), reads
