"""A planned search runs, whatever optional detail the planner left out. Assigned pages still own their reads."""
from types import SimpleNamespace

import pytest

from test_search_refusals import FIRST, clock, plan_turn  # noqa: F401

QUERIES = ["ville aujourd’hui 25 décembre", "que faire en ville Noël", "musées ouverts Noël"]
DAY = {"start": "2026-12-25", "end": "2026-12-25", "match": "schedule"}
# The shape of a saved plan that lost its three searches: an open list without `allow_alternative_items`.
FIELDS = [
    {"kind": "fact", "required": True, "id": "activity", "label": "Quoi", "presentation": "synthesis"},
    {"kind": "fact", "required": True, "id": "today_window", "label": "Aujourd’hui", "event": "schedule",
     "date_window": DAY, "qualifies_item": True, "day_only": True},
    {"kind": "fact", "required": True, "id": "where", "label": "Où"},
    {"kind": "fact", "required": True, "id": "time", "label": "Heure"},
    {"kind": "source_link", "required": False, "id": "link", "label": "Page", "link_authority": "item_page"}]


def goal(**plan):
    return {"id": "o", "kind": "fact", "required": True, "status": "pending", "description": "sorties du jour",
            "itemized": {"fields": FIELDS, **plan}}


def first_pages(outcomes, *, request="Que faire en ville aujourd’hui ?", searches=QUERIES, reads=None, **scope):
    from nullion.agent_turn.destinations import _planned_explicit_read_batches
    from nullion.research_budget import research_context

    turn = {**plan_turn([], {"initial_public_search": searches, **scope}), "user_message": request}
    with research_context() as budget:
        budget.activate()
        if reads is not None:
            budget.native_calls = budget.limits()["native_calls"] - reads
        batches = _planned_explicit_read_batches(turn, turn["tool_results"], SimpleNamespace(outcomes=outcomes))
    return [page["url"] for call in batches or () for page in call["input"]["pages"]]


def pages(queries):
    from nullion.plugins.browser_plugin.browser_config import browser_search_page

    return [browser_search_page(query) for query in queries]


@pytest.mark.parametrize("plan", [{}, {"minimum": 2}, {"allow_alternative_items": True}, {"articles_as_items": True}])
def test_every_planned_search_of_a_list_runs(clock, plan):
    assert first_pages({"o": goal(**plan)}) == pages(QUERIES)


@pytest.mark.parametrize("wrong", [{"outcome": "x"}, {"fields": ["x"]}, {"fields": []}])
@pytest.mark.parametrize("plan", [{}, {"allow_alternative_items": True}])
def test_a_wrong_name_in_the_plan_costs_no_search(clock, plan, wrong):
    searches = [{"query": query, "outcome": "o", "fields": ["today_window"], **wrong} for query in QUERIES]
    assert first_pages({"o": goal(**plan)}, searches=searches) == pages(QUERIES)


@pytest.mark.parametrize("other", [
    {**goal(), "id": "p"}, {**goal(minimum=2), "id": "p"},
    {"id": "p", "kind": "fact", "required": True, "status": "pending", "description": "transport"}])
def test_the_search_of_one_part_never_costs_another_its_own(clock, other):
    searches = [{"query": "transports Noël", "outcome": "p", "fields": []},
                {"query": "que faire Noël", "outcome": "o", "fields": ["where"]}, "marchés Noël"]
    found = first_pages({"o": goal(allow_alternative_items=True), "p": other}, searches=searches)
    assert sorted(found) == sorted(pages(["transports Noël", "que faire Noël", "marchés Noël"]))


@pytest.mark.parametrize("plan", [{}, {"allow_alternative_items": True}])
def test_a_search_for_a_day_names_that_day(plan):
    from nullion.agent_turn.destinations import _initial_public_discovery_queries

    search = {"query": "concerts", "outcome": "o", "fields": ["today_window"]}
    query, = _initial_public_discovery_queries([search], {"o": goal(**plan)})
    assert query.startswith("concerts") and "2026" in query


@pytest.mark.parametrize("plan", [{}, {"allow_alternative_items": True}])
@pytest.mark.parametrize("request_text, opens", [
    ("Que faire aujourd’hui ?", True), ("Que propose https://a.test/agenda aujourd’hui ?", False)])
def test_an_api_search_leaves_a_named_page_to_be_read(plan, request_text, opens):
    from nullion.agent_turn.destinations import _planned_initial_public_search
    from nullion.tools import ToolRiskLevel, ToolSideEffectClass, ToolSpec

    turn = plan_turn([], {"initial_public_search": QUERIES, "required_tool_names": ["web_search"],
                          "selected_tool_names": ["web_search", "browser_read_pages"]})
    turn["tool_registry"].register(ToolSpec("web_search", "Search", ToolRiskLevel.LOW, ToolSideEffectClass.READ, False, 3,
        capability_tags=("web",), independent_batch=("queries", "independent_queries")), lambda _: None)
    turn["user_message"] = request_text
    call, targets = _planned_initial_public_search(turn, turn["tool_results"], SimpleNamespace(outcomes={"o": goal(**plan)}))
    assert call["input"]["queries"] == QUERIES
    # The results are opened by themselves only when no page was named.
    assert bool(targets) is opens


@pytest.mark.parametrize("in_scope", [True, False])  # The plan's output leaves them out for a message that brings a link along.
@pytest.mark.parametrize("said, before, opened, runs", [
    ("Et les ingrédients des trois ?", "Trouve mieux que https://boutique.test/p/1", True, True),
    ("3つの成分を比べて", "https://boutique.test/p/1 より良い物は？", True, True),
    # Nobody read it yet, or it is named again: that page comes first.
    ("Et les ingrédients des trois ?", "Trouve mieux que https://boutique.test/p/1", False, False),
    ("Et sur https://boutique.test/p/1 ?", "Trouve mieux que https://boutique.test/p/1", True, False),
    # The message carries the last answer with its links. The person named none of them.
    ("1", "Trouve mieux", False, True)])
def test_only_a_page_that_the_person_names_now_comes_before_the_searches(clock, said, before, opened, runs, in_scope):
    from nullion.agent_turn.destinations import _planned_explicit_read_batches, _remaining_planned_read
    from nullion.request_lineage import links_read_before
    from nullion.research_budget import research_context

    answer = "[Un](https://boutique.test/p/1)\nhttps://boutique.test/p/2"
    turn = {**plan_turn([], {"initial_public_search": QUERIES} if in_scope else {}),
            "user_message": f"{said}\n{answer}" if said == "1" else said,
            "tool_flow_context": {"person_words": said,
                "opened_links": links_read_before(["https://boutique.test/p/1"] if opened else (), said),
                "selected_request_context": {"parent_turn_id": "t", "original_request": before,
                                             "turns": [{"turn_id": "t", "user": before, "assistant": answer}]}}}
    plan, workflow = turn["tool_results"][0], SimpleNamespace(outcomes={"o": goal()})
    plan.response_requirements = {"_planned_reads": {"search": QUERIES, "pages": [], "named_source": False}}
    if in_scope:
        with research_context() as budget:
            budget.activate()
            batches = _planned_explicit_read_batches(turn, [plan], workflow)
        assert ([page["url"] for call in batches or () for page in call["input"]["pages"]] == pages(QUERIES)) is runs
    with research_context() as budget:
        budget.activate()
        read = _remaining_planned_read(turn, [plan], workflow)
    assert ([page["url"] for page in read["input"]["pages"]] if read else []) == (pages(QUERIES) if runs else [])


def test_a_search_that_does_not_fit_costs_no_other(clock):
    assert first_pages({"o": goal()}, reads=2) == pages(QUERIES[:2])


def test_a_repeated_search_runs_once():
    from nullion.agent_turn.destinations import _public_search_plan_queries
    from nullion.tools import ToolSideEffectClass

    spec = SimpleNamespace(side_effect_class=ToolSideEffectClass.READ, requires_approval=False,
                           independent_batch=("queries", "independent_queries"))
    assert _public_search_plan_queries(["a", " a ", "b"], spec) is None
    assert _public_search_plan_queries(["a", " a ", "b"], spec, max_queries=3) == ["a", "b"]


@pytest.mark.parametrize("outcomes, scope", [
    ({"o": goal(one_item_per_explicit_url=True)}, {}),
    ({"o": goal(item_sources=[{"title": "A", "urls": ["https://a.test/1"]}])}, {}),
    # One assigned set keeps its own reads, also beside an open list.
    ({"o": goal(), "p": {**goal(one_item_per_explicit_url=True), "id": "p"}}, {}),
    ({"o": goal(), "p": {"id": "p", "kind": "read_coverage", "required": True, "status": "pending"}}, {}),
    ({"o": goal()}, {"public_source_scope": "supplied_only"}),
    ({"o": goal()}, {"public_source_scope": "listed_items"}),
    ({"o": goal()}, {"request": "Que propose https://a.test/agenda aujourd’hui ?"}),
])
def test_named_pages_get_no_extra_search(clock, outcomes, scope):
    assert not [url for url in first_pages(outcomes, **scope) if url.startswith(FIRST)]


def test_a_list_without_the_flag_makes_up_no_search_of_its_own(clock):
    assert first_pages({"o": goal()}, searches=[]) == []


def opened_results(plan, *, count=14, reads=None, site="lieu{}.test"):
    """The results opened after one engine page whose links hide which site they lead to."""
    from nullion.agent_turn.discovery import _planned_details
    from nullion.research_budget import research_context
    from nullion.tools import ToolResult

    query = "que faire en ville"
    page, = pages([query])
    links = [f"https://one.test/go/v1#{n}abc" for n in range(count)]
    receipt = ToolResult("r", "browser_read_pages", "completed", {"result_kind": "browser_page_collection",
        "pages": [{"status": "completed", "read_kind": "text", "requested_url": page, "page_url": page}],
        "documents": [{"url": page, "document_title": f"{query} - Recherche", "publisher_collection": True,
                       "text": "", "links": [{"text": f"Idée {n}\nhttps://{site.format(n)} › page", "url": url, "listing_content_link": True}
                                             for n, url in enumerate(links)]}]})
    turn = plan_turn([receipt], {"initial_public_search": [query]})
    turn["user_message"] = "Que faire en ville aujourd’hui ?"
    with research_context() as budget:
        budget.activate()
        if reads is not None:
            budget.native_calls = budget.limits()["native_calls"] - reads
        calls = _planned_details(turn, [receipt], SimpleNamespace(outcomes={"o": goal(**plan)}),
                                 turn["tool_results"][0].output) or ()
    found = [item["url"] for call in calls for item in call["input"]["pages"]]
    assert found == links[:len(found)]  # The engine's own order.
    return len(found)


UNDATED = [{key: value for key, value in field.items() if key != "date_window"} for field in FIELDS]


@pytest.mark.parametrize("fields", [FIELDS, UNDATED])
def test_a_list_of_picks_reads_several_results_with_or_without_a_date(clock, fields):
    from nullion.plugins.browser_plugin.browser_reads import MAX_PAGE_READ_BATCH

    plan = {"allow_alternative_items": True, "minimum": 3, "fields": fields}
    assert opened_results(plan) == MAX_PAGE_READ_BATCH
    assert opened_results(plan, count=4) == 4
    assert opened_results(plan, reads=5) <= 5


def test_more_results_of_one_site_add_no_source(clock):
    plan = {"allow_alternative_items": True, "minimum": 3, "fields": UNDATED}
    assert opened_results(plan, site="www.lieu.test") == 3


def test_one_best_pick_stays_a_short_read(clock):
    assert opened_results({"allow_alternative_items": True, "minimum": 1, "fields": UNDATED}) in (1, 2, 3)
