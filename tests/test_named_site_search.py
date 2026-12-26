"""Searches cost engines little, use the site the user named first, and never trust a list that ignored the query."""
import asyncio
from types import SimpleNamespace

import pytest

from nullion.plugins.browser_plugin import browser_config as config
from test_search_refusals import (  # noqa: F401
    BACKUP, FIRST, SECOND, batch, clock, kept, plan_turn, results,
)

SHOP = "https://shop.example.com/find?product=lampe"
OUTCOME = {"kind": "fact", "required": True, "status": "pending", "description": "lampe", "id": "o",
           "itemized": {"allow_alternative_items": True, "fields": []}}
WORKFLOW = SimpleNamespace(outcomes={"o": OUTCOME})
SAME = "a.test", "b.test", "c.test", "d.test"


def receipt(name, output, status="completed"):
    from nullion.tools import ToolResult

    return ToolResult(name, "browser_read_pages", status, output)


def refused(name, *urls, code=429):
    return receipt(name, {"result_kind": "browser_page_collection", "pages": [
        {"status": "failed", "read_kind": "text", "requested_url": url, "status_code": code} for url in urls]}, "failed")


def first_pages(scope):
    from nullion.agent_turn.destinations import _planned_explicit_read_batches
    from nullion.research_budget import research_context

    turn = plan_turn([], {"initial_public_search": ["a", "b"], **scope})
    with research_context() as budget:
        budget.activate()
        batches = _planned_explicit_read_batches(turn, turn["tool_results"], WORKFLOW)
        return [page["url"] for call in batches or () for page in call["input"]["pages"]]


def after(receipts, scope, *, searches=(), phase="sources"):
    from nullion.agent_turn.discovery import _settle_planned_reads
    from nullion.research_budget import research_context

    turn, updates = plan_turn(receipts, {"initial_public_search": ["a", "b"], **scope}, searches=searches, phase=phase), {}
    with research_context() as budget:
        budget.activate()
        _settle_planned_reads(turn, receipts[-1:], WORKFLOW, updates, False)
        call = updates.get("pending_tool_batch")
        return ([page["url"] for page in call[0]["input"]["pages"]], updates["public_search_pages"]) if call else budget.reason


def test_the_named_site_is_opened_beside_the_searches(clock):
    assert first_pages(SITE) == [SHOP, FIRST + "a", FIRST + "b"]
    assert first_pages({}) == [FIRST + "a", FIRST + "b"]


@pytest.mark.parametrize("page", ["https://www.google.com/search?q=lampe", FIRST + "lampe", "file:///etc/hosts",
                                  "http://127.0.0.1/find?a=b", "shop", "", None, 7, ["https://shop.example.com/a"]])
def test_only_a_public_page_that_is_not_an_engine_counts_as_the_named_site(clock, page):
    assert first_pages({"named_site_search_pages": [page]}) == [FIRST + "a", FIRST + "b"]


SITE = {"named_site_search_pages": [SHOP]}
ITEMS = "shop.example.com/lampe", "shop.example.com/globe"


def listed(url, *links):
    """A website's own result list."""
    text = "\n".join(f"Lampe {n}" for n, _ in enumerate(links))
    return batch({"url": url, "status": "completed", "document_title": "Lampes", "text": text,
                  "atomic_text_capture": True, "publisher_collection": True, "links": [
                      {"url": f"https://{link}", "text": f"Lampe {n}", "listing_content_link": True,
                       "text_char_start": text.index(f"Lampe {n}"), "text_char_end": text.index(f"Lampe {n}") + 7}
                      for n, link in enumerate(links)]})


def together(*parts):
    """One page read returns the documents and page results of everything opened with it."""
    from nullion.tools import ToolResult

    output = {"result_kind": "browser_page_collection", **{key: [row for part in parts for row in part.output.get(key, ())]
                                                           for key in ("documents", "pages")}}
    return ToolResult(parts[0].invocation_id, "browser_read_pages",
                      "completed" if any(part.status == "completed" for part in parts) else "failed", output)


def settled(receipts, scope, *, searches=(FIRST + "a", FIRST + "b"), phase="sources", workflow=None, last=1):
    """The pages opened next, after the last page read came back."""
    from nullion.agent_turn.discovery import _settle_planned_reads
    from nullion.research_budget import research_context

    turn, updates = plan_turn(receipts, {"initial_public_search": ["a", "b"], **scope}, searches=searches, phase=phase), {}
    turn["public_read_batch"] = phase, tuple(row.invocation_id for row in receipts[-last:])
    turn["invocation_metadata"] = {row.invocation_id: {"tool_use_id": row.invocation_id} for row in receipts[-last:]}
    with research_context() as budget:
        budget.activate()
        _settle_planned_reads(turn, receipts[-last:], workflow or wanted(), updates, False)
        calls = updates.get("pending_tool_batch") or ()
        assert not calls or updates["public_read_batch"][1] == tuple(call["id"] for call in calls)
        return ([page["url"] for call in calls for page in call["input"]["pages"]], updates.get("public_search_pages"),
                (updates.get("public_read_batch") or (None,))[0], budget.reason)


def wanted(minimum=2):
    return SimpleNamespace(outcomes={"o": {**OUTCOME, "itemized": {
        "allow_alternative_items": True, "minimum": minimum, "fields": [{"id": "prix", "label": "prix"}]}}})


OWN, FOUND = {f"https://{item}" for item in ITEMS}, {"https://a.test/0", "https://b.test/1"}


def engine_page(engine=FIRST):
    return receipt("e", batch(results(engine, "a", "a.test", "b.test")))


def test_the_named_sites_own_items_and_the_searches_are_read_together(clock):
    calls, _, phase, _ = settled([together(receipt("r1", listed(SHOP, *ITEMS)), engine_page())], SITE)
    assert phase == "details" and set(calls) == OWN | FOUND and len(calls) == 4


def test_a_named_site_never_ends_a_search_that_was_refused(clock):
    first = together(receipt("r1", listed(SHOP, *ITEMS)), refused("r2", FIRST + "a", FIRST + "b"))
    calls, searches, phase, _ = settled([first], SITE)
    assert set(calls) == OWN | set(searches) and phase == "sources" and searches == (SECOND + "a", SECOND + "b")
    items = receipt("r3", listed("https://" + ITEMS[0]))
    calls, _, phase, _ = settled([first, together(items, engine_page(SECOND))], SITE, searches=searches)
    assert phase == "details" and set(calls) == FOUND
    # No engine is left. What the named site gave is what the answer is written from.
    assert settled([first, together(items, refused("r4", *searches))], SITE, searches=searches)[0::3] == (
        [], "planned_reads_complete")


@pytest.mark.parametrize("code", [429, 403, 503, None])
def test_a_named_site_that_refuses_changes_nothing_for_the_searches(clock, code):
    site = refused("r1", SHOP, code=code)
    assert set(settled([together(site, engine_page())], SITE)[0]) == FOUND
    assert config.browser_search_page("c") == FIRST + "c"  # A shop's refusal says nothing about an engine.
    assert settled([together(site, refused("r2", FIRST + "a", FIRST + "b"))], SITE)[0] == [SECOND + "a", SECOND + "b"]


def test_the_same_page_is_opened_once(clock):
    page = results(FIRST, "a", "shop.example.com", "b.test")
    page["links"][0]["url"] = "https://" + ITEMS[0]
    calls = settled([together(receipt("r1", listed(SHOP, *ITEMS)), receipt("r2", batch(page)))], SITE)[0]
    assert sorted(calls) == ["https://b.test/1", *sorted(OWN)]


def test_pages_that_differ_only_in_their_hash_route_are_all_read(clock):
    routes = "shop.example.com/#/lampe/1", "shop.example.com/#/lampe/2"
    calls = settled([together(receipt("r1", listed(SHOP, *routes)), engine_page())], SITE)[0]
    assert set(calls) == {f"https://{route}" for route in routes} | FOUND


def test_engine_redirects_that_differ_only_after_the_hash_are_all_read(clock):
    page = results(FIRST, "a", "a.test", "b.test")
    for n, link in enumerate(page["links"]):
        link.update(text=f"{link['text']} {link['url']}", url=f"{FIRST.split('find')[0]}go#c{n}")
    calls = settled([together(receipt("r1", listed(SHOP, *ITEMS)), receipt("r2", batch(page)))], SITE)[0]
    assert set(calls) == OWN | {link["url"] for link in page["links"]} and len(calls) == 4


def test_backup_pages_follow_when_every_engine_refuses(clock):
    config.note_search_refusal(SECOND + "x")
    first = together(refused("r1", SHOP), refused("r2", FIRST + "a", FIRST + "b"))
    assert settled([first], {**SITE, "backup_public_pages": BACKUP})[0] == BACKUP
    last = together(refused("r1", SHOP), refused("r2", SECOND + "a", SECOND + "b"))
    assert settled([last], SITE, searches=(SECOND + "a", SECOND + "b"))[3] == "public_search_unavailable"


def same_list(query, *titles):
    page = results(FIRST, query, *SAME[:len(titles)])
    for link, title in zip(page["links"], titles):
        link["text"] = title
    return page


@pytest.mark.parametrize("queries, title", [
    (("lampe aurore prix", "lampe aurore neuve"), "Lampe Aurore {}"), (("新刊 本 一覧", "新刊本 一覧 発売"), "新刊一覧{}"),
    (("punaisen lampun hinta helsinki", "punaisen lampun arvostelu helsinki"), "Punainen lamppu {}"),
    (("красной лампы цена москва", "красной лампы отзывы москва"), "Красная лампа {}")])
def test_close_searches_can_share_a_good_list(clock, queries, title):
    # Titles use other word endings than the question, so shared words prove nothing.
    assert kept(*(same_list(query, *map(title.format, range(4))) for query in queries)) == [True, True]


OTHER = "https://films.example.net/find?title=lampe"


def test_each_named_site_opens_its_own_search_first(clock):
    assert first_pages({"named_site_search_pages": [SHOP, OTHER, SHOP, FIRST + "a"]}) == [
        SHOP, OTHER, FIRST + "a", FIRST + "b"]
    # An anchor is a place in the same page. A route is another page.
    assert first_pages({"named_site_search_pages": [SHOP, SHOP + "#top"]}) == [SHOP, FIRST + "a", FIRST + "b"]
    routes = ["https://shop.example.com/#/s/lampe", "https://shop.example.com/#/s/globe"]
    assert first_pages({"named_site_search_pages": routes}) == [*routes, FIRST + "a", FIRST + "b"]
    assert first_pages({"named_site_search_pages": SHOP}) == [FIRST + "a", FIRST + "b"]  # Not a list.


HOMES = {"links": [{"text": f"Site {n}", "url": f"https://{site}/", "listing_content_link": True}
                   for n, site in enumerate(SAME)]}


@pytest.mark.parametrize("query", ["lampe neuve", "新刊 本", "новые книги", "كتب جديدة"])
def test_a_list_of_home_pages_adds_other_sources_and_loses_nothing(clock, query):
    from nullion.search_coverage import lists_home_pages

    weak, good = {**results(FIRST, query, *SAME), **HOMES}, results(FIRST, "b", *SAME)
    assert lists_home_pages([batch(weak)]) and not lists_home_pages([batch(good)])
    # One search that worked, or as many item pages as home pages, is enough.
    assert not lists_home_pages([batch(weak, good)]) and not lists_home_pages([])
    half = {**weak, "links": weak["links"][:2] + good["links"][2:]}
    assert not lists_home_pages([batch(half)])
    assert kept(weak) == [True]
    calls, searches, phase, _ = settled([receipt("r1", batch(weak))], {"backup_public_pages": BACKUP}, searches=(weak["url"],))
    assert set(calls) > set(BACKUP) and set(searches) < set(calls) and phase == "sources"
    assert {link["url"] for link in weak["links"]}.intersection(calls) and searches[0].startswith(SECOND)


def test_what_a_backup_page_lists_is_opened_when_the_next_engine_fails_too(clock):
    """The two share a call now, so a refused or empty search must not hide the list."""
    guide = {**results(FIRST, "guide", *SAME), "url": BACKUP[0]}
    items = {link["url"] for link in guide["links"]}
    for beside in (refused("r2", SECOND + "a"), receipt("r2", batch({**results(SECOND, "a"), "links": []}))):
        shown = batch(guide)
        shown["pages"] = [*shown["pages"], *beside.output["pages"]]
        shown["documents"] = [*shown["documents"], *beside.output.get("documents", ())]
        calls, *_ = settled([refused("r1", FIRST + "a"), receipt("r2", shown)], {"backup_public_pages": BACKUP},
                            searches=(SECOND + "a",))
        assert items & set(calls), calls


@pytest.mark.parametrize("left, backups", [(12, 2), (5, 1), (4, 0), (2, 0)])
def test_backup_pages_leave_room_for_what_the_next_engine_finds(clock, monkeypatch, left, backups):
    """Two searches go to the next engine, and two items still have to be opened."""
    from nullion.agent_turn import discovery

    monkeypatch.setattr(discovery, "_remaining_page_reads", lambda *_args, **_kwargs: left)
    calls, searches, *_ = settled([refused("r1", FIRST + "a", FIRST + "b")], {"backup_public_pages": BACKUP})
    assert set(searches) == {SECOND + "a", SECOND + "b"} and calls == [*BACKUP[:backups], *searches]


def test_items_from_a_search_come_before_items_from_a_backup_page(clock):
    guide = {**results(FIRST, "guide", "x.test", "y.test"), "url": BACKUP[0]}
    good = results(SECOND, "a", *SAME)
    calls, *_ = settled([refused("r1", FIRST + "a"), receipt("r2", batch(guide, good))], {"backup_public_pages": BACKUP},
                        searches=(SECOND + "a",))
    assert [link["url"] for link in good["links"]][0] == calls[0]


def test_a_page_read_without_an_address_does_not_end_the_question():
    from nullion.agent_turn.destinations import _backup_pages

    current = receipt("r1", {"result_kind": "browser_page_collection", "pages": [
        {"status": "completed", "read_kind": "text", "requested_url": None, "page_url": "https://a.test/"}]})
    assert _backup_pages({"backup_public_pages": BACKUP}, [current]) == tuple(BACKUP)


@pytest.mark.parametrize("left", [1, 3, 5])
def test_joined_reads_stay_inside_the_read_limit(monkeypatch, left):
    """Past the limit a call opens nothing, so the pages planned last wait."""
    from nullion.agent_turn import destinations, discovery

    monkeypatch.setattr(destinations, "_remaining_page_reads", lambda *_args, **_kwargs: left)
    reads = [{"id": name, "name": "browser_read_pages", "input": {"pages": [
        {"url": f"https://{name}.test/{n}", "read_kind": "text"} for n in range(4)]}} for name in ("listed", "found")]
    opened = [page["url"] for read in discovery._joined_reads((), *reads) for page in read["input"]["pages"]]
    assert opened == [page["url"] for read in reads for page in read["input"]["pages"]][:left]


def lead(page, number, title, path, call="r"):
    url = f"https://shop.test/{path}"
    return {"invocation_id": call, "json_pointer": f"/documents/{page}/links/{number}/url", "title": title, "url": url,
            "record_ref": f"{page}-{number}", "field_hints": {}}


@pytest.mark.parametrize("leads, chosen", [
    # One item on two lists, through links that differ at their end.
    ([lead(0, 1, "灯り", "akari/dp/1/r8"), lead(1, 1, "灯り", "akari/dp/1/r9"), lead(0, 2, "Lampe", "lampe/dp/2/r1")], (0, 2)),
    # A book and a film share a name. So do two rows of one list.
    ([lead(0, 1, "Дюна", "book/dune"), lead(1, 1, "Дюна", "film/dune"), lead(1, 2, "Tapis", "film/tapis")], (0, 1)),
    ([lead(0, 1, "Lampe", "a/b/1"), lead(0, 2, "Lampe", "a/b/2"), lead(0, 3, "Tapis", "a/b/3")], (0, 1)),
    # A label that one list gives to several places names no item.
    ([lead(0, 1, "続き", "a/b/1"), lead(1, 1, "続き", "a/b/2"), lead(1, 2, "続き", "a/b/3"), lead(1, 3, "x", "a/b/4")], (0, 1)),
])
def test_every_item_gets_a_place_before_any_gets_a_second_one(leads, chosen):
    from collections import Counter
    from nullion.agent_turn.discovery import _record_field_leads

    needs = {("o", "price"): {"kind": "fact", "id": "price"}}
    opened = [row["url"] for row in _record_field_leads(leads, needs, Counter(o=2), {})][:2]
    assert opened == [leads[n]["url"] for n in chosen]


def test_a_page_already_read_is_not_a_backup_again():
    from nullion.agent_turn.destinations import _backup_pages

    read = receipt("r1", batch({**results(FIRST, "guide", *SAME), "url": BACKUP[0]}))
    assert _backup_pages({"backup_public_pages": [BACKUP[0] + "#top", BACKUP[1]]}, [read]) == (BACKUP[1],)


def test_an_empty_page_of_an_engine_that_ignores_searches_is_no_answer(clock):
    from nullion.search_coverage import searches_unanswered

    ignored = results(SECOND, "site:reviews.test lampe", *SAME)
    empty = {**results(SECOND, "lampe"), "links": []}  # A robot check looks like this.
    assert searches_unanswered([batch(ignored, empty)])
    assert not searches_unanswered([batch(empty)])
    assert not searches_unanswered([batch(ignored, {**empty, "url": FIRST + "lampe"})])  # Another engine.
    assert not searches_unanswered([batch(ignored, results(FIRST, "lampe", *SAME))])


@pytest.mark.parametrize("message, asked", [("Des lampes neuves ?", True), ("Lis https://shop.example.com/a", False)])
def test_a_planned_search_always_says_where_else_to_look(message, asked):
    from nullion.tools import ToolRegistry, ToolRiskLevel, ToolSideEffectClass, ToolSpec
    from nullion.turn_context_policy import ScopedTurnToolRegistry, TurnToolEvidence

    registry = ToolRegistry()
    registry.register(ToolSpec("browser_read_pages", "Pages", ToolRiskLevel.LOW, ToolSideEffectClass.READ, False, 3,
                               capability_tags=("web",)), lambda invocation: None)
    scoped = ScopedTurnToolRegistry(registry, evidence=TurnToolEvidence(
        has_url_target=not asked, current_user_message=message))
    schema = scoped.get_spec("request_tool_scope").input_schema
    assert {"backup_public_pages", "named_site_search_pages"}.issubset(schema["required"]) is asked
    assert set(schema["required"]) <= set(schema["properties"])


def model_opened(receipts, scope=(), request="lampe", **turn):
    """What follows a page the model chose to open by itself."""
    from nullion.agent_turn.discovery import _research_transition
    from nullion.research_budget import research_context

    state = {**plan_turn(receipts, {**dict(scope)}), "user_message": request, **turn}
    del state["public_read_batch"], state["public_search_pages"]
    with research_context() as budget:
        budget.activate()
        updates = _research_transition(state, WORKFLOW, receipts[-1:])
        call = updates.get("pending_tool_batch")
        return ([page["url"] for page in call[0]["input"]["pages"]] if call else None), updates, budget.reason


def test_a_refused_search_the_model_opened_moves_to_the_next_engine(clock):
    asked = refused("r1", FIRST + "a", FIRST + "b")
    pages, updates, reason = model_opened([asked], itemized_fact_read_ids=("old",))
    assert pages == [SECOND + "a", SECOND + "b"] and not reason
    assert updates["itemized_fact_read_ids"] == ("old", updates["pending_tool_batch"][0]["id"])
    assert "public_read_batch" not in updates  # The model still decides what to open from the answer.
    assert config.browser_search_page("c") == SECOND + "c"
    again = refused("r2", SECOND + "a", SECOND + "b")
    assert model_opened([asked, again])[0] is None
    assert model_opened([asked, again], {"backup_public_pages": BACKUP})[0] == BACKUP


def test_the_next_engine_is_found_however_the_address_was_written(clock):
    assert model_opened([refused("r1", FIRST + "site:a.test lampe&hl=fr")])[0] == [SECOND + "site%3Aa.test+lampe"]


def test_any_engine_can_be_the_first_one_the_model_opens(clock):
    assert model_opened([refused("r1", SECOND + "a")])[0] == [FIRST + "a"]
    assert model_opened([refused("r1", "https://duckduckgo.com/?q=lampe", code=None)])[0] == [FIRST + "lampe"]
    # Both were asked. Asking the first one again does not open the second one again.
    assert model_opened([refused("r1", FIRST + "a"), refused("r2", SECOND + "a"), refused("r3", FIRST + "a")])[0] is None


@pytest.mark.parametrize("page, request_text", [
    (SHOP, "lampe"), ("https://www.google.com/url?q=https://shop.example.org/item/7", "lampe"),
    ("https://www.google.com/maps/search?q=lampe", "lampe"), (FIRST + "a", f"lis {FIRST}a"),
    (FIRST + "lampe+rouge&hl=fr", f"lis {FIRST}lampe%20rouge"), (FIRST + "%E6%9C%AC", f"{FIRST}本 を読む")])
def test_only_a_failed_web_search_of_the_models_own_moves(clock, page, request_text):
    assert model_opened([refused("r1", page)], request=request_text)[0] is None


@pytest.mark.parametrize("scope", [{"public_source_scope": "supplied_only"}, {"public_source_scope": "listed_items"},
                                   {"capabilities": ["connector"]}, {"evidence_policy": "retained"}])
def test_a_request_limited_to_other_sources_gets_no_new_search(clock, scope):
    assert model_opened([refused("r1", FIRST + "a")], scope)[0] is None


def test_a_page_that_opened_beside_a_refused_search_is_kept(clock):
    partly = batch(results(FIRST, "a", *SAME))
    partly["pages"].append({"status": "failed", "read_kind": "text", "requested_url": FIRST + "b", "status_code": 429})
    assert model_opened([receipt("r1", partly)])[0] is None
    beside = together(receipt("r1", listed("https://" + ITEMS[0])), refused("r2", FIRST + "a"))
    assert model_opened([beside])[0] == [SECOND + "a"]


@pytest.mark.parametrize("refuses, opened", [(True, 1), (False, 3), (None, 3)])  # None never answers.
@pytest.mark.parametrize("leased", [True, False])
def test_one_search_goes_first_and_the_rest_only_if_it_answers(monkeypatch, refuses, opened, leased):
    from urllib.error import HTTPError

    from nullion.plugins.browser_plugin.browser_policy import BrowserPolicy
    from nullion.plugins.browser_plugin import browser_reads
    from nullion.plugins.browser_plugin.browser_reads import PageReadBatch, execute_page_batch

    if refuses is None:
        monkeypatch.setattr(browser_reads, "FIRST_SEARCH_SECONDS", .1)
    events = []

    class Browser:
        uses_leased_public_tabs = leased

        async def navigate(self, session, url):
            events.append(("open", url))
            if "example.com" in url:
                await asyncio.sleep(.05)
                events.append(("done", url))
                if refuses is None and url.endswith("0"):
                    await asyncio.sleep(60)
                if refuses:
                    raise HTTPError(url, 429, "Refused", None, None)

        async def run_js(self, session, script):
            return "https://example.org/a" if "location.href" in script else {}

        async def close_session(self, session):
            pass

    monkeypatch.setenv("NULLION_BROWSER_SEARCH_ENGINES", "https://example.com/find?q={searchTerms}")
    engine = [f"https://example.com/find?q={n}" for n in range(3)]
    other = "https://example.org/a"
    pages = PageReadBatch.model_validate({"independent_pages": True, "pages": [
        {"url": url, "read_kind": "text"} for url in (*engine, other)]})
    found, _, _ = asyncio.run(execute_page_batch(
        Browser(), BrowserPolicy(), pages, parent_session="read", invocation_id="one", reused_pages={},
        allow_private=False, flow_context={"_public_research_page_read": True}, budget=10 if refuses is not None else 2, focus_public_text=True))
    searches = [url for kind, url in events if kind == "open" and url in engine]
    assert len(searches) == opened and len(found) == 4
    # The first search finished before any other one started. Another site did not wait for it.
    assert events.index(("done", engine[0])) < min((i for i, event in enumerate(events) if event[0] == "open"
                                                    and event[1] in engine[1:]), default=99)
    assert events.index(("open", other)) < events.index(("done", engine[0]))


def test_a_search_address_without_its_words_is_never_opened(clock):
    from nullion.agent_turn.destinations import _backup_pages

    patterns = ["https://clips.example/results?find={searchTerms}", "https://clips.example/results?find=%7BsearchTerms%7D",
                "https://clips.example/results?find={search-terms}"]
    assert _backup_pages({"backup_public_pages": [*patterns, SHOP]}, []) == (SHOP,)
    assert first_pages({"named_site_search_pages": [*patterns, SHOP]}) == [
        SHOP, FIRST + "a", FIRST + "b"]
