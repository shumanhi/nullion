"""A list keeps the searches of its plan when the planner left out that the list is open. Nothing leaves the container."""
from dataclasses import dataclass
from datetime import UTC, datetime
from urllib.parse import parse_qs, urlsplit

import pytest

from tests.e2e.test_plain_question_search_plan import ENGINE, _page
from tests.e2e.test_quoted_reply_review_and_cleanup import call, isolate, text
from tests.workflow_provider_protocol import is_tool_scope_request, workflow_provider_reply

PLACES = {"musée": ("Musée du Port", "Quai Nord 4"), "patinoire": ("Patinoire Centrale", "Place Verte 1"),
          "concert": ("Concert au Temple", "Rue Haute 9")}
QUERIES = {key: f"ville sorties {key}" for key in PLACES}
OWN_PAGE = "https://ville.test/agenda"  # Named by the plan. It has none of the places.
PAGES = {f"https://guide{n}.test/{key}": key for n, key in enumerate(PLACES)}
# One search whose engine hides every address. The places are the first, fourth and sixth result.
ENGINE_SITE = "{0.scheme}://{0.netloc}".format(urlsplit(ENGINE))
HIDDEN = {f"{ENGINE_SITE}/go/v1#{n}abc": key for n, key in enumerate(["musée", None, None, "patinoire", None, "concert"])}


@pytest.mark.parametrize("open_list", [False, True])
def test_a_list_question_runs_every_planned_search(tmp_path, monkeypatch, open_list):
    reads = ask(tmp_path, monkeypatch, list(QUERIES.values()), PAGES, open_list)
    # Every search runs together. Then each result page is opened once, beside the plan's own page, with no lookup per detail.
    assert [url.startswith(ENGINE) for url in reads[0]] == [True] * 3, reads
    assert len(reads) == 2 and sorted(reads[1]) == sorted([*PAGES, OWN_PAGE]), reads


def test_an_open_list_reads_every_site_that_the_results_show(tmp_path, monkeypatch):
    reads = ask(tmp_path, monkeypatch, ["ville sorties"], HIDDEN, True)
    assert len(reads) == 2 and reads[1] == [*HIDDEN, OWN_PAGE], reads


@pytest.mark.parametrize("wrong", [
    {"timing": [{"id": "when", "label": "Quand", "request_excerpt": "en ville", "event": "schedule", "mode": "window",
                 "role": "optional_if_available", "precision": "time", "date_window": {
                     "start": "2026-12-26", "end": "2026-12-26", "start_time": "6:00 PM", "end_time": "11:59 PM",
                     "timezone": "America/New_York", "match": "schedule"}}]},
    {"requested_count": {"count": "beaucoup", "quote": "Que faire"}, "note": "x"},
    {"timing": "en soirée"},
])
def test_one_unreadable_detail_costs_no_search_and_no_goal(tmp_path, monkeypatch, wrong):
    # A limit that nobody could read reaches the writer by name, so the answer cannot pass over it.
    reads = ask(tmp_path, monkeypatch, list(QUERIES.values()), PAGES, True, wrong,
                unread="en soirée" if wrong == {"timing": "en soirée"} else None)
    assert [url.startswith(ENGINE) for url in reads[0]] == [True] * 3, reads
    assert len(reads) == 2 and sorted(reads[1]) == sorted([*PAGES, OWN_PAGE]), reads


@pytest.mark.parametrize("window", [
    # "6:00" to "11:00" can be morning or evening. A day that does not exist leaves no period at all.
    {"start": "2026-12-26", "end": "2026-12-26", "start_time": "6:00", "end_time": "11:00"},
    {"start": "2026-02-30", "end": "2026-02-30", "start_time": "18:00", "end_time": "23:00"}])
def test_a_writer_that_ignores_an_unread_time_confirms_nothing(tmp_path, monkeypatch, window):
    timing = [{"id": "when", "label": "Quand", "event": "schedule", "mode": "window", "role": "required_for_inclusion",
               "precision": "time", "date_window": {**window, "timezone": "America/New_York", "match": "schedule"}}]
    replies = []
    reads = ask(tmp_path, monkeypatch, list(QUERIES.values()), PAGES, True, {"timing": timing}, unread="Quand",
                said="26 décembre 2026, 11:00", replies=replies)
    assert len(reads) == 2, reads
    # Every place is still shown, with what its page says. The answer says that the time was not confirmed,
    # above the list or beside each place.
    assert ("**I couldn’t confirm this on the page:** Quand" in replies[0]
            or replies[0].count(" ‡") >= 2 and "‡ I couldn’t confirm this on the page" in replies[0]), replies[0]


def test_a_wish_for_a_link_on_a_named_site_is_looked_up_though_the_plan_gives_no_address(tmp_path, monkeypatch):
    wish = "Ajoute une Clips vidéo pour chaque idée."
    fields = [{"id": "where", "label": "Où", "role": "requested_fact"},
              {"id": "clip", "label": "Clips vidéo", "kind": "source_link", "role": "optional_if_available",
               "link_authority": "publisher", "request_excerpt": wish}]
    replies = []
    clips = {"https://www.clips.com/1": "Musée du Port | Vidéo", "https://www.clips.com/2": "Patinoire Centrale | Avis | Vidéo"}
    ask(tmp_path, monkeypatch, list(QUERIES.values()), PAGES, False, {"fields": fields}, replies=replies, clips=clips,
        question=f"Que faire en ville ? {wish}")
    museum, rink, concert = (replies[0].split(f"**{name}**")[1] for name, _ in PLACES.values())
    # Its title has only the name, so it is marked. The other title names something else.
    assert "[Clips vidéo](https://www.clips.com/1) (I couldn’t confirm this on the page)" in museum.split("**Patinoire")[0], replies[0]
    assert "clips.com/2" not in replies[0]
    assert "**Links I couldn’t find:** Clips vidéo (missing for Patinoire Centrale · Concert au Temple)" in concert, replies[0]


def ask(tmp_path, monkeypatch, queries, pages, open_list, more=(), unread=None, said=None, replies=None, clips=(),
        question="Que faire en ville ?"):
    """Ask once in the real chat. The reply must name every place. Returns the pages of each read."""
    from fastapi.testclient import TestClient
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.plugins.browser_plugin import browser_config
    from nullion.plugins.browser_plugin.browser_reads import page_read_batch_schema
    from nullion.policy import BoundaryKind, BoundaryPolicyRule, GLOBAL_PERMISSION_PRINCIPAL, PolicyMode
    from nullion.tools import ToolRegistry, ToolResult, ToolRiskLevel, ToolSideEffectClass, ToolSpec
    from nullion.web_app import create_app

    runtime = isolate(tmp_path, monkeypatch)
    monkeypatch.setenv("NULLION_CODE_MODE", "off")
    monkeypatch.setenv("NULLION_BROWSER_SEARCH_ENGINES", ENGINE + "{searchTerms}")
    monkeypatch.setattr(browser_config, "_refused_until", {})
    runtime.store.add_boundary_policy_rule(BoundaryPolicyRule("read", GLOBAL_PERMISSION_PRINCIPAL,
        BoundaryKind.OUTBOUND_NETWORK, PolicyMode.ALLOW, "*", "fixture", datetime.now(UTC)))
    reads, requests = [], []

    def landed(url):
        """An engine's redirect leads to the site that its result showed."""
        return f"https://site{list(HIDDEN).index(url)}.test/page" if url in HIDDEN else url

    def opened(url):
        if url in pages:
            name, address = PLACES.get(pages[url], ("Archives", "Fermé"))
            return {"url": landed(url), "document_title": name, "atomic_text_capture": True, "links": [],
                    "text": f"{name}\nAdresse : {address}\n" + (f"{said}\n" if said else "")}
        if url in clips:
            return {"url": url, "document_title": clips[url], "atomic_text_capture": True, "links": [], "text": clips[url]}
        if url == OWN_PAGE:
            return {"url": url, "document_title": "Agenda", "atomic_text_capture": True, "links": [], "text": "Fermé"}
        query = parse_qs(urlsplit(url).query)["q"][0]
        if clips and query not in queries:
            shown = {page: title for page, title in clips.items() if title.split(" | ")[0] in query}
            return {"url": url, "document_title": f"{query} - Recherche", "publisher_collection": True, "links": [
                {"text": title, "url": page, "listing_content_link": True} for page, title in shown.items()]}
        found = [page for page, key in pages.items() if len(queries) == 1 or key == query.split()[-1]]
        names = [PLACES.get(pages[page], ("Archives",))[0]
                 + (f"\nhttps://site{n}.test › page" if page in HIDDEN else "") for n, page in enumerate(found)]
        starts = [sum(len(name) + 1 for name in names[:n]) for n in range(len(names))]
        return {"url": url, "document_title": f"{query} - Recherche", "text": "\n".join(names),
                "atomic_text_capture": True, "publisher_collection": True, "links": [
                    {"text": name, "url": page, "listing_content_link": True,
                     "text_char_start": start, "text_char_end": start + len(name)}
                    for name, page, start in zip(names, found, starts)]}

    def read(invocation):
        urls = [page["url"] for page in invocation.arguments["pages"]]
        reads.append(urls)
        return ToolResult(invocation.invocation_id, invocation.tool_name, "completed", {
            "result_kind": "browser_page_collection", "documents": [opened(url) for url in urls],
            "pages": [{"status": "completed", "read_kind": "text", "page_url": landed(url), "requested_url": url}
                      for url in urls]})

    registry = ToolRegistry()
    registry.register(ToolSpec("browser_read_pages", "Pages", ToolRiskLevel.LOW, ToolSideEffectClass.READ, False, 3,
        capability_tags=("web",), independent_batch=("pages", "independent_pages"),
        input_schema=page_read_batch_schema()), read)
    itemized = {"answer": {"id": "what", "label": "Quoi", "presentation": "synthesis"},
                "fields": [{"id": "where", "label": "Où", "role": "requested_fact"}],
                "requested_details": [], "requested_kind": [], "named_sources": [], "saved_links": [],
                **({"allow_alternative_items": True} if open_list else {}), **dict(more)}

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
                return call("request_tool_scope", {"capabilities": ["web"], "tool_names": ["browser_read_pages"],
                    "required_tool_names": ["browser_read_pages"], "initial_public_search": queries,
                    "backup_public_pages": [OWN_PAGE],
                    "required_outcomes": [{"id": "sorties", "kind": "fact", "description": "Sorties en ville",
                                           "itemized": itemized}]})
            items = []
            for name, address in PLACES.values():
                if page := _page(options, address):
                    items.append({"outcome": "sorties", "name": name, "facts": [
                        {"field": "what", "text": f"Visiter {name}.", "page": page, "quote": name},
                        {"field": "where", "text": address, "page": page, "quote": address},
                        *([{"field": "when", "text": said, "page": page, "quote": said, "start": "2026-12-26 11:00",
                            "status": "supported"}] if said else ())]})
            return call("present_research_answer", {"items": items})

    with TestClient(create_app(runtime, AgentOrchestrator(model_client=Model()), registry)) as client:
        response = client.post("/api/chat", json={"conversation_id": f"web:list-{open_list}",
                                                  "text": question})
    assert response.status_code == 200
    assert len(requests) == 2, [[tool["name"] for tool in request["tools"]] for request in requests]
    rule = "These parts of the request could not be checked"
    assert (rule in str(requests[1])) is bool(unread) and (not unread or unread in str(requests[1]))
    reply = response.json()["text"]
    if replies is not None:
        replies.append(reply)
    assert all(value in reply for place in PLACES.values() for value in place), reply
    return reads
