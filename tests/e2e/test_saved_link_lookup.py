"""A saved link preference is followed in chat without another model call, and never with a wrong page."""
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
import os
from urllib.parse import parse_qs, urlsplit

import pytest

from tests.e2e.test_quoted_reply_review_and_cleanup import call, isolate, text
from tests.workflow_provider_protocol import is_tool_scope_request, quoted_item, shown_pages, workflow_provider_reply

pytestmark = pytest.mark.skipif(os.environ.get("NULLION_RUN_E2E") != "1", reason="Docker E2E")

SAVED = "映画のおすすめには Clips の予告編リンクを付ける。"
FILMS = ["光の庭", "海の声", "Éclats"]


# The planner can also list the saved link as a field of its own, with or without the site.
# Without a requested date the model opens the page itself, and can still read when it answers.
# The plan can also give the site's own search, which still answers when the engine refuses to look for trailers.
@pytest.mark.parametrize("saved,planned,dated,own", [
    (True, None, True, False), (True, {}, True, False), (True, {"site": "clips.com", "word": "予告編"}, True, False),
    (False, None, True, False), (True, {}, False, False), (False, None, False, False),
    (True, None, True, True), (True, {}, False, True)])
def test_each_pick_shows_its_checked_saved_link(tmp_path, monkeypatch, saved, planned, dated, own):
    from fastapi.testclient import TestClient
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.memory import UserMemoryEntry, UserMemoryKind
    from nullion.plugins.browser_plugin.browser_reads import page_read_batch_schema
    from nullion.policy import BoundaryKind, BoundaryPolicyRule, GLOBAL_PERMISSION_PRINCIPAL, PolicyMode
    from nullion.search_coverage import public_search_term
    from nullion.tools import ToolRegistry, ToolResult, ToolRiskLevel, ToolSideEffectClass, ToolSpec
    from nullion.web_app import create_app

    runtime = isolate(tmp_path, monkeypatch)
    monkeypatch.setenv("NULLION_CODE_MODE", "off")
    monkeypatch.setenv("NULLION_MEMORY_ENABLED", "true")
    monkeypatch.setenv("NULLION_KEY_STORAGE", "local")
    monkeypatch.setenv("NULLION_BROWSER_SEARCH_ENGINES", "https://search.brave.com/search?q={searchTerms}")
    now = datetime.now(UTC)
    runtime.store.add_boundary_policy_rule(BoundaryPolicyRule("read", GLOBAL_PERMISSION_PRINCIPAL,
        BoundaryKind.OUTBOUND_NETWORK, PolicyMode.ALLOW, "*", "fixture", now))
    if saved:
        runtime.store.add_user_memory_entry(UserMemoryEntry("link", "workspace:workspace_admin",
            UserMemoryKind.PREFERENCE, "links", SAVED, "user", now, now))
    today, listing = now.date(), "https://guide.test/new"
    days = [(today - timedelta(days=n)).isoformat() for n in (3, 6, 9)]
    table = "作品\t公開日\t視聴\n" + "".join(
        f"{n}\t{d}\t{place}\n" for n, d, place in zip(FILMS, days, ["配信館", "配信館", "北館"]))
    documents = {listing: {"url": listing, "document_title": "新作案内", "text": "案内。" * 800, "table_text": table,
        "table_headers": [{"offset": 0, "columns": ["作品", "公開日", "視聴"]}], "atomic_text_capture": True, "links": []}}
    # The first result for the second film is its sequel, and the third film only has an interview.
    clips = {"https://clips.com/1": f"{FILMS[0]} | 予告編 | 配信館 - Clips",
             "https://clips.com/2": f"{FILMS[1]}2 | 予告編 | 配信館 - Clips",
             "https://clips.com/3": f"{FILMS[1]} | 予告編 | 配信館 - Clips",
             "https://clips.com/4": f"{FILMS[2]} | 対談 | 北館 - Clips"}
    documents.update({url: {"url": url, "document_title": title, "text": title, "links": []}
                      for url, title in clips.items()})
    reads, requests = [], []

    def read(invocation):
        docs, pages = [], []
        for page in invocation.arguments["pages"]:
            url = page["url"]
            reads.append(url)
            doc = documents.get(url)
            if own and url.startswith("https://clips.com/find?q="):
                term = parse_qs(urlsplit(url).query)["q"][0]
                doc = {"url": url, "text": "結果", "document_title": "Clips", "atomic_text_capture": True, "links": [
                    {"url": "https://clips.com/", "text": "Clips"}, *({"url": u, "text": title.removesuffix(" - Clips"),
                     "heading_link": True} for u, title in clips.items() if any(name in term and name in title for name in FILMS))]}
            elif own and "/search?" in url and "site:" in public_search_term(url):
                doc = None
            elif "/search?" in url:
                term = public_search_term(url)
                found = [u for u in clips if any(name in term and name in clips[u] for name in FILMS)] or [listing]
                doc = {"url": url, "text": "結果", "document_title": f"{term} - Search", "publisher_collection": True,
                       "listing_candidate_capture": True, "atomic_text_capture": True, "links": [
                           {"url": u, "text": documents[u]["document_title"], "listing_content_link": True,
                            "listing_candidate": True} for u in found]}
            pages.append({"status": "completed" if doc else "failed", "read_kind": "text", "page_url": url,
                          "requested_url": url})
            docs += [doc] if doc else []
        return ToolResult(invocation.invocation_id, invocation.tool_name, "completed", {
            "result_kind": "browser_page_collection", "documents": docs, "pages": pages})

    registry = ToolRegistry()
    registry.register(ToolSpec("browser_read_pages", "Pages", ToolRiskLevel.LOW, ToolSideEffectClass.READ, False, 3,
        capability_tags=("web",), independent_batch=("pages", "independent_pages"),
        input_schema=page_read_batch_schema()), read)
    itemized = {"allow_alternative_items": True, "minimum": 3, "fields": [
        {"id": "why", "label": "見どころ", "presentation": "synthesis"},
        {"id": "day", "label": "公開日", "event": "release", "qualifies_item": True,
         "date_window": {"start": (today - timedelta(days=21)).isoformat(), "end": today.isoformat()}} if dated else
        {"id": "place", "label": "視聴", "role": "optional_if_available"},
        *([] if planned is None else [{"id": "clip", "label": "Clips の予告編", "kind": "source_link", "request_excerpt": SAVED,
                                       "link_authority": "publisher", "role": "optional_if_available", **planned}])],
        **({"saved_links": [{"label": "予告編", "quote": SAVED, "link_authority": "publisher",
                             "site": "clips.com", "word": "予告編",
                             **({"site_search": "https://clips.com/find?q={searchTerms}"} if own else {})}]} if saved else {})}
    offered = []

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
                # Memory extraction after the turn is not part of the answer.
                return text("[]")
            requests.append(options)
            if len(requests) == 1:
                scope = next(tool for tool in options["tools"] if tool["name"] == "request_tool_scope")
                plan = scope["input_schema"]["properties"]["required_outcomes"]["items"]["properties"]["itemized"]
                offered.append("saved_links" in plan["required"])
                return call("request_tool_scope", {"capabilities": ["browser"], "evidence_policy": "fresh",
                    "tool_names": ["browser_read_pages"], "required_tool_names": ["browser_read_pages"],
                    **({"initial_public_search": [{"outcome": "films", "query": "新作 映画", "fields": ["day"]}]} if dated else {}),
                    "required_outcomes": [{"id": "films", "kind": "fact", "description": "新作映画",
                                           "itemized": itemized}]})
            if not dated and len(requests) == 2:
                return call("browser_read_pages", {"pages": [{"url": listing, "read_kind": "text"}],
                                                   "independent_pages": True})
            return call("present_research_answer", {"items": [quoted_item(options, "films", name,
                why={"quote": row, "text": "証言で追う記録。"},
                **({"day": {"quote": row, "text": day, "start": day}} if dated else {"place": {"quote": row, "text": place}}))
                for name, day, place in zip(FILMS, days, ["配信館", "配信館", "北館"])
                for row in [next(line for page in shown_pages(options).values() for line in page.splitlines()
                                 if name in line and day in line)]]})

    with TestClient(create_app(runtime, AgentOrchestrator(model_client=Model()), registry)) as client:
        response = client.post("/api/chat", json={"conversation_id": f"web:saved-link-{saved}-{len(planned or ())}-{planned is None}-{dated}-{own}",
                                                  "text": "最近三週間の映画を勧めてください。"})
    assert response.status_code == 200
    answer = response.json()["text"]
    assert all(name in answer for name in FILMS), answer
    assert offered == [saved] and len(requests) == (2 if dated else 3), (offered, len(requests), reads)
    # Only a page about that pick is linked, and the interview is never offered as a trailer.
    assert [url for url in clips if url in answer] == (["https://clips.com/1", "https://clips.com/3"] if saved else []), answer
    opened = {url for url in reads if url in clips}
    # The site's own results already show the whole title, so its pages need not be opened.
    assert opened <= {"https://clips.com/1", "https://clips.com/3"} if own else (
        sorted(opened) == (["https://clips.com/1", "https://clips.com/3"] if saved else []))
    if saved:
        assert answer.index("https://clips.com/1") < answer.index(FILMS[1]) < answer.index("https://clips.com/3")
