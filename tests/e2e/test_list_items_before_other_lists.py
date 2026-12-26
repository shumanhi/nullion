"""After an empty search, a list leads to the pages of its own items, not to more lists. Nothing leaves the container."""
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
import os
import time

import pytest

from tests.e2e.test_quoted_reply_review_and_cleanup import call, isolate, text
from tests.workflow_provider_protocol import is_tool_scope_request, workflow_provider_reply

pytestmark = pytest.mark.skipif(os.environ.get("NULLION_RUN_E2E") != "1", reason="Docker E2E")

ENGINES = ("https://one.test/find?q=", "https://two.test/find?q=", "https://three.test/find?q=")
LIST = "https://places.test/search?kind=nudeln&near=Nord"
NAMES = ("夜の食堂", "Mesa Clara", "مطعم الشمال", "Drei Schalen")
ITEMS = {f"https://places.test/place/{number}?from=list": name for number, name in enumerate(NAMES)}
TODAY = datetime.now(UTC).date()
SUNDAY = (TODAY + timedelta(days=6 - TODAY.weekday())).isoformat()
HOURS, ADDRESS = "Sonntag 17:00 - 22:00 Uhr", "Nordweg {}, 1000 Nord"


# Another list, on the host of a search engine that refuses. Its items are plain links between other links.
MAP = "https://two.test/map/nudeln"
MAP_ITEMS = {f"https://two.test/map/place/{number}": name for number, name in enumerate(NAMES)}


# A list of another site that names two of the places, beside the people who wrote about them.
GUIDE = "https://guide.test/nord/nudeln"
WRITERS = {f"https://guide.test/go?to={number}": f"Sonntag Adresse {name}" for number, name in enumerate(("Kim", "Noor", "Uli"))}


@pytest.mark.parametrize(("passed_over", "closed", "engines", "found"), [
    (False, False, 2, False), (True, False, 2, False), (False, True, 2, False), (True, True, 2, False),
    (False, True, 3, False), (False, False, 2, True)])
def test_an_empty_search_and_a_list_lead_to_the_items_own_pages(tmp_path, monkeypatch, passed_over, closed, engines, found):
    from fastapi.testclient import TestClient
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.plugins.browser_plugin import browser_config
    from nullion.plugins.browser_plugin.browser_reads import page_read_batch_schema
    from nullion.policy import BoundaryKind, BoundaryPolicyRule, GLOBAL_PERMISSION_PRINCIPAL, PolicyMode
    from nullion.tools import ToolRegistry, ToolResult, ToolRiskLevel, ToolSideEffectClass, ToolSpec
    from nullion.web_app import create_app

    runtime = isolate(tmp_path, monkeypatch)
    monkeypatch.setenv("NULLION_CODE_MODE", "off")
    monkeypatch.setenv("NULLION_BROWSER_SEARCH_ENGINES", " ".join(engine + "{searchTerms}" for engine in ENGINES[:engines]))
    # An engine that refused a moment ago is passed over, so the search starts at the last one.
    monkeypatch.setattr(browser_config, "_refused_until", {"one.test": time.monotonic() + 600} if passed_over else {})
    monkeypatch.setattr(browser_config, "_refusal_waits", {})
    runtime.store.add_boundary_policy_rule(BoundaryPolicyRule("read", GLOBAL_PERMISSION_PRINCIPAL,
        BoundaryKind.OUTBOUND_NETWORK, PolicyMode.ALLOW, "*", "fixture", datetime.now(UTC)))
    reads, calls = [], []

    def link(label, url, **marks):
        return {"text": label, "url": url, "listing_content_link": True, **marks}

    def document(url):
        if found and url.startswith(ENGINES):
            return {"url": url, "document_title": "Nudeln - Suche", "text": "Nudeln in Nord\nNudeln Führer", "atomic_text_capture": True,
                    "publisher_collection": True, "links": [
                        link("Nudeln in Nord", LIST, text_char_start=0, text_char_end=14),
                        link("Nudeln Führer", GUIDE, text_char_start=15, text_char_end=28)]}
        if url == GUIDE:
            return {"url": url, "document_title": "Nudeln Führer", "atomic_text_capture": True, "publisher_collection": True,
                    "text": "\n".join((*NAMES, *WRITERS.values())),
                    "links": [link(name, at, listing_heading_link=True) for at, name in WRITERS.items()]}
        if url.startswith(ENGINES):
            return {"url": url, "document_title": "Nudeln - Suche", "text": "Web\nBilder", "atomic_text_capture": True,
                    "publisher_collection": True, "links": [{"text": "Bilder", "url": url.partition("?")[0] + "?tab=2"}]}
        if url == LIST:
            links = [link(f"{label} Sonntag geöffnet Adresse", f"https://places.test/search?kind={n}&near=Nord")
                     for n, label in enumerate(("Restaurants", "Nudeln Lieferung", "Spät"))]
            for at, name in ITEMS.items():
                links += [link(name, at, listing_heading_link=True), link("Adresse", at + "&review=1")]
            return {"url": url, "document_title": "Nudeln in Nord", "text": "\n".join(NAMES), "atomic_text_capture": True,
                    "publisher_collection": True, "links": links}
        if url == MAP:
            links = [row for at, name in MAP_ITEMS.items() for row in (
                link(name, at), link("Tisch reservieren", at.replace("place", "reserve")))]
            return {"url": url, "document_title": "Karte", "text": "\n".join(NAMES), "atomic_text_capture": True,
                    "publisher_collection": True, "links": links}
        for places in (ITEMS, MAP_ITEMS):
            if url in places:
                return {"url": url, "document_title": places[url], "atomic_text_capture": True, "links": [],
                        "text": f"{places[url]}\n{ADDRESS.format(list(places).index(url))}\n{HOURS}"}
        return {"url": url, "document_title": "Noch eine Liste", "text": "Viele Orte", "atomic_text_capture": True, "links": []}

    def read(invocation):
        urls = [page["url"] for page in invocation.arguments["pages"]]
        reads.append(urls)
        refused = [url for url in urls if closed and (url in ITEMS or url.startswith(ENGINES[1]))]
        opened = [url for url in urls if url not in refused]
        return ToolResult(invocation.invocation_id, invocation.tool_name, "completed" if opened else "failed", {
            "result_kind": "browser_page_collection", "documents": [document(url) for url in opened],
            **({} if opened else {"failure_reason": "source_error"}),
            "pages": [{"status": "failed", "read_kind": "text", "requested_url": url, "failure_reason": "source_error",
                       "failure_scope": "source", "status_code": 403, "error": "HTTP Error 403"} if url in refused else
                      {"status": "completed", "read_kind": "text", "page_url": url, "requested_url": url} for url in urls]})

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
            names = {tool["name"] for tool in options.get("tools") or ()}
            if not names:
                return text("[]")
            calls.append(names)
            if len(calls) == 1:
                return call("request_tool_scope", {"capabilities": ["web"], "evidence_policy": "fresh",
                    "tool_names": ["browser_read_pages"], "required_tool_names": ["browser_read_pages"],
                    "initial_public_search": ["Nudeln"], "backup_public_pages": [LIST, MAP] if closed else [LIST], "required_outcomes": [
                        {"id": "places", "kind": "fact", "description": "Nudeln in Nord", "itemized": {
                            "minimum": 3, "allow_alternative_items": True, "requested_details": [],
                            "timing": [{"id": "hours", "label": "Sonntag geöffnet", "mode": "window", "event": "opening",
                                        "role": "required_for_inclusion", "precision": "day", "date_window": {
                                            "start": SUNDAY, "end": SUNDAY, "match": "opening_hours"}}],
                            "fields": [{"id": "address", "label": "Adresse"}]}}]})
            shown = str(options["messages"])
            pages = {name: next((f"P{n}" for n in range(1, 12) if f"=== PAGE P{n}\\nurl: {url}\\n" in shown), None)
                     for url, name in (MAP_ITEMS if closed else ITEMS).items()}
            return call("present_research_answer", {"headline": "Nudeln", "items": [
                {"outcome": "places", "name": name, "links": [{"link": page}], "facts": [
                    {"field": "hours", "text": HOURS, "page": page, "quote": HOURS},
                    {"field": "address", "text": ADDRESS.format(n), "page": page, "quote": ADDRESS.format(n)}]}
                for n, (name, page) in enumerate(pages.items()) if page]})

    with TestClient(create_app(runtime, AgentOrchestrator(model_client=Model()), registry)) as client:
        reply = client.post("/api/chat", json={"conversation_id": "web:operator:lists", "text": "Wo gibt es sonntags Nudeln?"}).json()["text"]
    opened = [url for batch in reads for url in batch]
    if found:
        assert set(reads[1]) == {LIST, GUIDE} and set(reads[2]) <= set(ITEMS) and len(reads[2]) >= 3, reads
        assert len(calls) == 2 and reply.count(HOURS) >= 3, (len(calls), reply)
        return
    # The empty search is followed by the plan's own list, and by the next engine if one is left.
    assert reads[0] == [ENGINES[passed_over] + "Nudeln"], reads
    lists = {LIST, MAP} if closed else {LIST}
    assert set(reads[1]) == (lists if passed_over else {*lists, ENGINES[1] + "Nudeln"}), reads
    items = [url for url in opened if url in ITEMS]
    assert len(items) >= 3 and not [url for url in opened if url.startswith("https://places.test/search?") and url != LIST], reads
    assert set(items[:3]) <= set(reads[2]) and len(opened) == len(set(opened)), reads
    # One call plans and one answers.
    if closed:
        # The first list's site opened none of its items, so the other list's items follow once, and nothing else.
        # A last engine can have opened beside the refused items. Its empty page changes nothing.
        assert (ENGINES[2] + "Nudeln" in reads[2]) is (engines == 3), reads
        assert set(reads[-1]) <= set(MAP_ITEMS) and len(reads[-1]) >= 3 and len(reads) == 4, reads
    assert len(calls) == 2 and reply.count(HOURS) >= 3 and "Nordweg" in reply, (len(calls), reply)
