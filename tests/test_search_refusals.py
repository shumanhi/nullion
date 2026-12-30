"""A search engine that refuses requests is left alone for a while."""
import tempfile
from types import SimpleNamespace
from urllib.parse import quote_plus

from hypothesis import given, settings, strategies as st
import pytest

from nullion.plugins.browser_plugin import browser_config as config

FIRST, SECOND = "https://one.test/find?q=", "https://two.test/find?q="


@pytest.fixture
def clock(monkeypatch):
    monkeypatch.setenv("NULLION_BROWSER_SEARCH_ENGINES", f"{FIRST}{{searchTerms}} {SECOND}{{searchTerms}}")
    now = SimpleNamespace(value=1000.0)
    monkeypatch.setattr(config.time, "monotonic", lambda: now.value)
    monkeypatch.setattr(config, "_refused_until", {})
    return now


def test_the_next_search_skips_a_refusing_engine_and_later_tries_it_again(clock):
    assert config.browser_search_page("本") == FIRST + "%E6%9C%AC"
    config.note_search_refusal(FIRST + "x")
    assert config.browser_search_page("本") == SECOND + "%E6%9C%AC"
    clock.value += config.SEARCH_REST_SECONDS - 1
    assert config.browser_search_page("a").startswith(SECOND)
    clock.value += 2
    assert config.browser_search_page("a").startswith(FIRST)


def test_the_refused_search_itself_moves_to_the_next_engine(clock):
    config.note_search_refusal(FIRST + "a")
    assert config.browser_search_page("a", after=FIRST + "a") == SECOND + "a"
    assert config.browser_search_page("a", after=SECOND + "a") is None


def test_when_every_engine_refused_a_new_search_still_runs(clock):
    config.note_search_refusal(FIRST + "a")
    config.note_search_refusal(SECOND + "a")
    assert config.browser_search_page("b") == FIRST + "b"
    # Another request's refusals never end a search that still has an engine to try.
    assert config.browser_search_page("a", after=FIRST + "a") == SECOND + "a"
    assert config.browser_search_page("a", after=SECOND + "a") is None


def test_when_every_engine_refused_the_one_free_first_is_used(clock):
    config.note_search_refusal(SECOND + "a")
    clock.value += 60
    config.note_search_refusal(FIRST + "a")
    assert config.browser_search_page("b") == SECOND + "b"


def test_only_a_configured_search_page_counts(clock):
    config.note_search_refusal("https://museum.test/article")
    config.note_search_refusal("https://shop.test/find?q=a")
    assert config.browser_search_page("a") == FIRST + "a"
    assert config.browser_search_page("") is None


@pytest.mark.parametrize("status_code, engine", [(429, SECOND), (500, FIRST), (None, FIRST)])
def test_a_settled_batch_remembers_only_a_refusal(clock, status_code, engine):
    from nullion.agent_turn.discovery import _settle_planned_reads
    from nullion.research_budget import research_context
    from nullion.tools import ToolRegistry, ToolResult, ToolRiskLevel, ToolSideEffectClass, ToolSpec

    tools = ToolRegistry()
    tools.register(ToolSpec("browser_read_pages", "Read pages", ToolRiskLevel.LOW, ToolSideEffectClass.READ, False, 3,
                            capability_tags=("web",), independent_batch=("pages", "independent_pages")), lambda _: None)
    searched = config.browser_search_page("本")
    receipt = ToolResult("r", "browser_read_pages", "failed", {"result_kind": "browser_page_collection", "pages": [
        {"status": "failed", "read_kind": "text", "requested_url": searched, "status_code": status_code}]})
    turn = {"tool_registry": tools, "public_search_pages": (searched,), "public_read_batch": ("sources", ("a",)),
            "invocation_metadata": {"r": {"tool_use_id": "a"}}}
    updates = {}
    with research_context() as budget:
        budget.activate()
        _settle_planned_reads(turn, [receipt], None, updates, False)
    # Either failure moves this search on. Only a refusal changes where the next one starts.
    assert updates["pending_tool_batch"][0]["input"]["pages"][0]["url"] == SECOND + "%E6%9C%AC"
    assert config.browser_search_page("b") == engine + "b"


def results(engine, query, *sites):
    """One rendered result page."""
    url = engine + quote_plus(query)
    return {"url": url, "status": "completed", "document_title": f"{query} - Search", "publisher_collection": True,
            "text": " ".join(sites) or "0", "atomic_text_capture": True, "links": [
                {"text": f"Résultat {n}", "url": f"https://{site}/{n}", "listing_content_link": True}
                for n, site in enumerate(sites)]}


def batch(*documents):
    return {"result_kind": "browser_page_collection", "documents": list(documents), "pages": [
        {"status": "completed", "read_kind": "text", "requested_url": d["url"], "page_url": d["url"]} for d in documents]}


def kept(*documents):
    from nullion.search_coverage import browser_search_hits

    pages = {hit["source_page_url"] for hit in browser_search_hits(batch(*documents))}
    return [document["url"] in pages for document in documents]


def test_an_engine_that_ignores_two_site_limits_is_not_read(clock):
    junk = "dictionary.test", "journal.test"
    assert kept(results(FIRST, "本 新刊", *junk), results(FIRST, "本 site:books.test", *junk),
                results(FIRST, "site:reviews.test 本", *junk), results(SECOND, "本", "shop.test")) == [
                    False, False, False, True]


def test_only_the_page_that_ignored_its_limit_is_dropped_when_the_engine_followed_another(clock):
    assert kept(results(FIRST, "本", "a.test"), results(FIRST, "本 site:books.test", "a.test"),
                results(FIRST, "本 site:reviews.test", "a.test", "www.reviews.test")) == [True, False, True]


@pytest.mark.parametrize("query, site", [
    ("a site:www.books.test", "books.test"), ("a site:books.test/new", "shop.books.test"),
    ("a site:one.test OR site:books.test", "books.test"), ("a site:.test", "books.test"),
    ("a -site:books.test", "other.test"), ("website:books.test", "other.test"), ("a", "other.test")])
def test_a_followed_or_absent_limit_keeps_the_page(clock, query, site):
    assert kept(results(FIRST, query, site)) == [True]


def test_a_similar_name_is_not_the_requested_site(clock):
    assert kept(results(FIRST, "a site:books.test", "notbooks.test", "books.test.other.test")) == [False]


JUNK = "dictionary.test", "journal.test"
REFUSED = {"status": "failed", "read_kind": "text", "requested_url": FIRST + "a", "status_code": 429}


@pytest.mark.parametrize("last, reason", [
    # Every engine refused or ignored the query. The turn ends without another model call.
    ([results(SECOND, "a site:books.test", *JUNK)], "public_search_unavailable"),
    # An engine that found nothing did answer.
    ([results(SECOND, "a")], "planned_reads_complete"),
])
def test_research_ends_early_only_when_no_engine_answered(clock, last, reason):
    from nullion.agent_turn.discovery import _settle_planned_reads
    from nullion.research_budget import research_context
    from nullion.tools import ToolRegistry, ToolResult

    first = ToolResult("r1", "browser_read_pages", "failed", {"result_kind": "browser_page_collection", "pages": [REFUSED]})
    second = ToolResult("r2", "browser_read_pages", "completed", batch(*last))
    turn = {"tool_registry": ToolRegistry(), "public_search_pages": tuple(d["url"] for d in last),
            "public_read_batch": ("sources", ("b",)), "invocation_metadata": {"r2": {"tool_use_id": "b"}},
            "tool_results": [first, second]}
    updates = {}
    with research_context() as budget:
        budget.activate()
        _settle_planned_reads(turn, [second], None, updates, False)
        assert budget.reason == reason
    assert "pending_tool_batch" not in updates


def test_every_rest_lasts_a_quarter_of_an_hour_and_an_answer_from_the_results_page_does_not_end_it(clock):
    for _ in range(3):
        config.note_search_refusal(FIRST + "a")
        config.note_search_answer(FIRST + "a")
        assert config.browser_search_page("b") == SECOND + "b"
        clock.value += 899
        assert config.browser_search_page("b") == SECOND + "b"
        clock.value += 2
        assert config.browser_search_page("b") == FIRST + "b"


def test_a_check_behind_a_result_link_skips_that_engine(clock):
    from nullion.agent_turn.discovery import _note_engine_answers
    from nullion.tools import ToolResult

    link = "https://one.test/go?to=1"
    pages = [{"status": "failed", "read_kind": "text", "requested_url": link, "failure_reason": "search_check"}]
    # The results page itself still answers, and that must not end the rest.
    shown = batch(results(FIRST, "本", "a.test"))
    _note_engine_answers([ToolResult("r", "browser_read_pages", "completed", {**shown, "pages": shown["pages"] + pages})])
    assert config.browser_search_page("b") == SECOND + "b"
    assert config.untried_search_page("b", [SECOND + "b"]) is None
    config.note_search_refusal(SECOND + "a")
    assert config.search_engines_refusing()


def test_an_empty_results_page_only_moves_its_engine_back_for_a_moment(clock):
    config.note_empty_results(FIRST + "a")
    assert config.browser_search_page("b") == SECOND + "b"
    assert config.untried_search_page("b", [SECOND + "b"]) == FIRST + "b"
    clock.value += 61
    assert config.browser_search_page("b") == FIRST + "b"


@pytest.mark.parametrize("status, rests", [(429, True), (403, True), (202, True), (500, False)])
def test_a_page_behind_a_result_link_can_refuse_without_its_engine(clock, status, rests):
    from nullion.agent_turn.discovery import _note_engine_answers
    from nullion.tools import ToolResult

    def refused(url):
        _note_engine_answers([ToolResult("r", "browser_read_pages", "failed", {"result_kind": "browser_page_collection", "pages": [
            {"status": "failed", "read_kind": "text", "requested_url": url, "status_code": status}]})])
        return config.browser_search_page("b") == SECOND + "b"

    assert not refused("https://one.test/go?to=1")
    assert refused(FIRST + "a") is rests


def test_another_program_of_this_installation_shares_the_rest(clock, tmp_path, monkeypatch):
    import os
    from pathlib import Path
    import subprocess
    import sys

    monkeypatch.setenv("NULLION_HOME", str(tmp_path / "home"))
    # The other program must load this code, not a version that is installed on the machine.
    source = Path(config.__file__).resolve().parents[3]
    code = f"from nullion.plugins.browser_plugin import browser_config as c; c.note_search_refusal({FIRST + 'a'!r})"
    subprocess.run([sys.executable, "-c", code], check=True, env={**os.environ, "PYTHONPATH": str(source)})
    assert config.browser_search_page("b") == SECOND + "b"
    clock.value += 901
    assert config.browser_search_page("b") == FIRST + "b"
    # A damaged file never stops a search.
    config._rests_file().write_text("[")
    assert config.browser_search_page("b") == FIRST + "b"


def test_the_order_without_a_setting(clock, monkeypatch):
    monkeypatch.delenv("NULLION_BROWSER_SEARCH_ENGINES")
    monkeypatch.setattr(config, "configured_search_template", lambda: ("https://own.test/s?q={searchTerms}", "q"))
    asked, page = [], None
    while page := config.browser_search_page("本", after=page):
        asked.append(page.split("/")[2])
    assert asked == ["own.test", "www.google.com", "www.bing.com", "html.duckduckgo.com"]


@pytest.mark.parametrize("url, target", [
    ("https://duckduckgo.com/l/?uddg=https%3A%2F%2Fa.test%2Fx%3Fb%3D1&rut=9", "https://a.test/x?b=1"),
    ("https://duckduckgo.com/y.js?ad_domain=a.test&u3=https%3A%2F%2Fa.test", ""),
    ("http://[", "http://["),
    ("https://a.test/l/?uddg=https%3A%2F%2Fb.test", "https://a.test/l/?uddg=https%3A%2F%2Fb.test")])
def test_a_result_link_gives_the_page_it_carries(url, target):
    assert config.carried_result_url(url) == target


def test_a_plain_results_page_gives_the_links_in_its_headings(clock):
    from nullion.search_coverage import browser_search_hits

    page = results(FIRST, "a", "museum.test")
    page["links"] = [{"text": "地域", "url": "https://one.test/regions"},
                     {"text": "美術館", "url": "https://museum.test/a", "heading_link": True},
                     {"text": "museum.test/a", "url": "https://museum.test/a"}]
    assert [hit["url"] for hit in browser_search_hits(batch(page))] == ["https://museum.test/a"]
    # Where the page marks its main part, a heading outside of it is no result.
    page["links"].append({"text": "本", "url": "https://museum.test/b", "listing_content_link": True})
    assert [hit["url"] for hit in browser_search_hits(batch(page))] == ["https://museum.test/b"]


@pytest.mark.parametrize("resting, planned, note", [(True, True, True), (False, True, False), (True, False, False)])
def test_an_answer_says_when_every_engine_rested(clock, resting, planned, note):
    from nullion.tools import ToolResult
    from nullion.web_research_policy import search_rest_note

    plan = ToolResult("p", "request_tool_scope", "completed", {"initial_public_search": ["本"] if planned else []})
    page = {"url": "https://venue.test/", "status": "completed", "document_title": "本", "text": "土曜 20:00", "links": []}
    read = ToolResult("r", "browser_read_pages", "completed", batch(page))
    if resting:
        config.note_search_refusal(FIRST + "a")
        config.note_search_refusal(SECOND + "a")
    assert bool(search_rest_note([plan, read])) is note
    # Results of a search that did answer need no such line.
    assert search_rest_note([plan, read, ToolResult("s", "browser_read_pages", "completed", batch(results(FIRST, "本", "a.test")))]) is None


@pytest.mark.parametrize("answered", [True, False])
def test_a_search_accepted_without_results_is_a_refusal(clock, monkeypatch, answered):
    import asyncio

    from nullion.plugins.browser_plugin.browser_policy import BrowserPolicy
    from nullion.plugins.browser_plugin.browser_reads import PageReadBatch, execute_page_batch

    monkeypatch.undo()  # Real time for the batch.
    monkeypatch.setenv("NULLION_BROWSER_SEARCH_ENGINES", "https://example.com/find?q={searchTerms}")
    url, target = "https://example.com/find?q=a", "https://example.org/a" if answered else "https://example.com/help"

    class Browser:
        uses_leased_public_tabs = True

        async def navigate(self, session, url):
            pass

        def http_status(self, session):
            return 202

        async def run_js(self, session, script):
            return url if script == "() => location.href" else {
                "url": url, "text": "確認してください " * 20, "links": [{"url": target, "text": "本"}], "link_coverage": {"scope_found": True}}

        async def close_session(self, session):
            pass

    pages = PageReadBatch.model_validate({"independent_pages": True, "pages": [{"url": url, "read_kind": "text"}]})
    (found,), _, _ = asyncio.run(execute_page_batch(
        Browser(), BrowserPolicy(), pages, parent_session="read", invocation_id="one", reused_pages={},
        allow_private=False, flow_context={"_public_research_page_read": True}, budget=10, focus_public_text=True))
    assert found["status"] == ("completed" if answered else "failed"), found
    assert found.get("status_code") == (None if answered else 202)


@pytest.mark.parametrize("independent, path, asked", [
    (True, "find?q", 1), (False, "find?q", 1),
    # An engine's result links lead to different sites, and one of them can refuse alone.
    (True, "go?to", 5)])
def test_a_refusing_engine_gets_no_more_searches_from_the_same_batch(clock, monkeypatch, independent, path, asked):
    import asyncio
    from urllib.error import HTTPError

    from nullion.plugins.browser_plugin.browser_policy import BrowserPolicy
    from nullion.plugins.browser_plugin.browser_reads import PageReadBatch, execute_page_batch

    monkeypatch.undo()  # Real time for the batch.
    opened = []

    class Browser:
        uses_leased_public_tabs = True

        async def navigate(self, session, url):
            opened.append(url)
            if "example.com" in url:
                await asyncio.sleep(.05)
                raise HTTPError(url, 429, "Refused", None, None)

        async def run_js(self, session, script):
            return "https://example.org/a" if "location.href" in script else {}

        async def close_session(self, session):
            pass

    monkeypatch.setenv("NULLION_BROWSER_SEARCH_ENGINES", "https://example.com/find?q={searchTerms}")
    urls = [*(f"https://example.com/{path}={n}" for n in range(5)), "https://example.org/a"]
    pages = PageReadBatch.model_validate({"independent_pages": independent, "pages": [
        {"url": url, "read_kind": "text"} for url in urls]})
    found, _, _ = asyncio.run(execute_page_batch(
        Browser(), BrowserPolicy(), pages, parent_session="read", invocation_id="one", reused_pages={},
        allow_private=False, flow_context={"_public_research_page_read": True}, budget=10, focus_public_text=True))
    assert [row.get("status_code") for row in found[:5]] == [429] * 5
    assert sum("example.com" in url for url in opened) == asked
    assert urls[-1] in opened


def plan_turn(receipts, scope, *, searches=(), phase="sources"):
    from nullion.tools import ToolRegistry, ToolResult, ToolRiskLevel, ToolSideEffectClass, ToolSpec

    tools = ToolRegistry()
    tools.register(ToolSpec("browser_read_pages", "Read pages", ToolRiskLevel.LOW, ToolSideEffectClass.READ, False, 3,
                            capability_tags=("web",), independent_batch=("pages", "independent_pages")), lambda _: None)
    selected = ToolResult("s", "request_tool_scope", "completed", {
        "capabilities": ["web"], "selected_tool_names": ["browser_read_pages"],
        "required_tool_names": ["browser_read_pages"], "evidence_policy": "fresh", **scope})
    return {"tool_registry": tools, "public_search_pages": searches, "public_read_batch": (phase, ("b",)),
            "invocation_metadata": {row.invocation_id: {"tool_use_id": "b"} for row in receipts[-1:]},
            "tool_results": [selected, *receipts], "messages": []}


def settle(receipts, searches, scope):
    from nullion.agent_turn.discovery import _settle_planned_reads
    from nullion.research_budget import research_context

    turn, updates = plan_turn(receipts, scope, searches=searches), {}
    with research_context() as budget:
        budget.activate()
        _settle_planned_reads(turn, receipts[-1:], None, updates, False)
        batch = updates.get("pending_tool_batch")
        return [page["url"] for page in batch[0]["input"]["pages"]] if batch else budget.reason


BACKUP = ["https://example.com/new-books", "https://example.org/reviews"]


def test_the_plans_own_sites_are_opened_once_when_every_engine_refuses(clock):
    from nullion.tools import ToolResult

    plan = {"initial_public_search": ["a"], "backup_public_pages": BACKUP}

    def refused(name, *urls, status="failed"):
        return ToolResult(name, "browser_read_pages", "failed", {"result_kind": "browser_page_collection", "pages": [
            {"status": "failed", "read_kind": "text", "requested_url": url, "status_code": 429} for url in urls]})

    first = refused("r1", FIRST + "a")
    # They need no engine, so they do not wait for the next one to refuse too.
    assert settle([first], (FIRST + "a",), plan) == [*BACKUP, SECOND + "a"]
    second = refused("r2", SECOND + "a")
    assert settle([first, second], (SECOND + "a",), plan) == BACKUP
    assert settle([first, second], (SECOND + "a",), {**plan, "backup_public_pages": []}) == "public_search_unavailable"
    # They are tried once. When they refuse too, the turn ends without another model call.
    assert settle([first, second, refused("r3", *BACKUP)], (), plan) == "public_search_unavailable"


def test_a_search_page_is_never_a_backup(clock):
    from nullion.agent_turn.destinations import _backup_pages

    assert _backup_pages({"backup_public_pages": ["https://www.bing.com/search?q=a", "file:///a", *BACKUP]}, ()) == tuple(BACKUP)


@pytest.mark.parametrize("refusing, opened", [(False, [FIRST + "a", FIRST + "b"]), (True, BACKUP)])
def test_the_browser_takes_over_when_the_search_tool_cannot_run(clock, refusing, opened):
    from nullion.agent_turn.discovery import _browser_takeover
    from nullion.research_budget import research_context
    from nullion.tools import ToolResult

    if refusing:
        config.note_search_refusal(FIRST + "x")
        config.note_search_refusal(SECOND + "x")
    failed = ToolResult("r1", "web_search", "failed", {"queries": ["a", "b"], "reason": "web_search_failed", "query_outcomes": [
        {"query": query, "status": "failed", "failure_scope": "tool", "status_code": 429} for query in "ab"]})
    turn = plan_turn([failed], {"initial_public_search": ["a", "b"], "backup_public_pages": BACKUP,
                                "selected_tool_names": ["browser_read_pages", "web_search"]})
    with research_context() as budget:
        budget.activate()
        read = _browser_takeover(turn, [failed])
        assert [page["url"] for page in read["input"]["pages"]] == opened
        # Once is enough. Results from the search tool never bring in the browser's engines.
        assert _browser_takeover({**turn, "public_read_batch": ("details", ("b",))}, [failed]) is None
        found = ToolResult("r1", "web_search", "completed", {"queries": ["a"], "results": []})
        assert _browser_takeover(turn, [found]) is None


@pytest.mark.parametrize("refusing, opened", [(False, [FIRST + "a"]), (True, BACKUP)])
def test_a_new_question_skips_engines_that_all_refuse(clock, refusing, opened):
    from nullion.agent_turn.destinations import _planned_explicit_read_batches
    from nullion.research_budget import research_context

    if refusing:
        config.note_search_refusal(FIRST + "x")
        config.note_search_refusal(SECOND + "x")
    turn = plan_turn([], {"initial_public_search": ["a"], "backup_public_pages": BACKUP})
    outcome = {"kind": "fact", "required": True, "status": "pending", "description": "a", "id": "o",
               "itemized": {"allow_alternative_items": True, "fields": []}}
    with research_context() as budget:
        budget.activate()
        batches = _planned_explicit_read_batches(turn, turn["tool_results"], SimpleNamespace(outcomes={"o": outcome}))
    assert [page["url"] for batch in batches for page in batch["input"]["pages"]] == opened


def test_a_search_that_worked_is_never_reported_as_unavailable(clock):
    from nullion.tools import ToolResult

    closed = ToolResult("r2", "browser_read_pages", "failed", {"result_kind": "browser_page_collection", "pages": [
        {"status": "failed", "read_kind": "text", "requested_url": "https://museum.test/", "status_code": 403}]})
    plan = {"initial_public_search": ["a"]}
    hit = {"url": "https://museum.test/", "title": "M", "snippet": "Opens at 9."}
    for status, output, reason in [("completed", {"results": [hit]}, "planned_reads_complete"),
                                   ("failed", {"results": [hit]}, "planned_reads_complete"),
                                   ("failed", {"candidates": [hit]}, "planned_reads_complete"),
                                   ("failed", {"query_outcomes": [{}, {"candidates": [hit]}]}, "planned_reads_complete"),
                                   ("failed", {"results": []}, "public_search_unavailable")]:
        assert settle([ToolResult("r1", "web_search", status, output), closed], (), plan) == reason


def test_a_request_with_another_part_still_gets_an_answer(clock):
    from nullion.agent_turn.discovery import _nothing_found
    from nullion.tools import ToolResult

    receipt = ToolResult("r1", "browser_read_pages", "failed", {"result_kind": "browser_page_collection", "pages": [REFUSED]})
    turn = plan_turn([receipt], {"initial_public_search": ["a"]})
    listed, other = {"required": True, "itemized": {"fields": []}}, {"required": True}
    for rows, ends in [([listed], True), ([other], True), ([listed, listed], True), ([other, other], True), ([listed, other], False)]:
        workflow = SimpleNamespace(outcomes=dict(enumerate(rows)))
        assert _nothing_found(turn, [receipt], workflow, ()) is ends


@pytest.mark.parametrize("refused", [["b"], ["b", "c"], ["a", "b", "c"]])
@pytest.mark.parametrize("backup", [[], BACKUP])
def test_a_refused_search_moves_on_when_another_one_was_answered(clock, refused, backup):
    from nullion.tools import ToolResult

    searches = tuple(FIRST + query for query in "abc")
    failed = {FIRST + query for query in refused}
    documents = [results(FIRST, query, "museum.test") for query in "abc" if query not in refused]
    output = batch(*documents)
    output["pages"] += [{"status": "failed", "read_kind": "text", "requested_url": url, "status_code": 429} for url in failed]
    plan = {"initial_public_search": list("abc"), "backup_public_pages": backup}
    receipt = ToolResult("r1", "browser_read_pages", "completed" if documents else "failed", output)
    opened = settle([receipt], searches, plan)
    assert [url for url in opened if url.startswith(SECOND)] == [SECOND + query for query in refused]
    # Backup pages stay for a plan that no engine answered.
    assert [url for url in opened if url in BACKUP] == ([] if documents else backup)


def test_a_refused_search_opens_the_backup_pages_when_no_engine_is_left(clock):
    from nullion.tools import ToolResult

    config.note_search_refusal(FIRST + "x")
    output = batch(results(SECOND, "a", "museum.test"))
    output["pages"].append({"status": "failed", "read_kind": "text", "requested_url": SECOND + "b", "status_code": 429})
    plan = {"initial_public_search": ["a", "b"], "backup_public_pages": BACKUP}
    receipt = ToolResult("r1", "browser_read_pages", "completed", output)
    assert settle([receipt], (SECOND + "a", SECOND + "b"), plan) == BACKUP


@pytest.mark.parametrize("b, room, expected", [
    ("answered", 9, ["https://museum.test/0"]), ("refused", 9, [SECOND + "b", "https://museum.test/0"]),
    # A nearly full read limit still opens one found page.
    ("refused", 2, [SECOND + "b", "https://museum.test/0"]), ("refused", 1, ["https://museum.test/0"])])
def test_the_found_pages_open_beside_the_refused_search_and_answered_ones_are_not_repeated(clock, monkeypatch, b, room, expected):
    from nullion.agent_turn import destinations, discovery
    from nullion.tools import ToolResult

    for module in (destinations, discovery):
        monkeypatch.setattr(module, "_remaining_page_reads", lambda budget, name: room)
    monkeypatch.setattr(discovery, "_planned_details", lambda *args, **options: [
        {"type": "tool_use", "id": "d", "name": "browser_read_pages", "input": {"pages": [{"url": "https://museum.test/0"}]}}])
    output = batch(results(FIRST, "a", "museum.test"), *([results(FIRST, "b", "museum.test")] if b == "answered" else []))
    if b == "refused":
        output["pages"].append({"status": "failed", "read_kind": "text", "requested_url": FIRST + "b", "status_code": 429})
    receipt = ToolResult("r1", "browser_read_pages", "completed", output)
    assert settle([receipt], (FIRST + "a", FIRST + "b"), {"initial_public_search": ["a", "b"]}) == expected


@pytest.mark.parametrize("found, named, expected", [
    (1, [], BACKUP), (9, [], BACKUP[:1]), (10, [], []),   # Only the places that the results leave free in this one call.
    (1, ["https://shop.test/suche"], []),                 # The user said where to look.
])
def test_the_plans_own_pages_open_beside_the_results_and_are_not_followed(clock, monkeypatch, found, named, expected):
    from nullion.agent_turn import discovery
    from nullion.agent_turn.discovery import _settle_planned_reads
    from nullion.research_budget import research_context
    from nullion.tools import ToolResult

    hits = [f"https://museum.test/{n}" for n in range(found)]
    monkeypatch.setattr(discovery, "_remaining_page_reads", lambda budget, name: 30)
    monkeypatch.setattr(discovery, "_planned_details", lambda *args, **options: [
        {"type": "tool_use", "id": "d", "name": "browser_read_pages", "input": {"pages": [{"url": url} for url in hits]}}])
    receipt = ToolResult("r1", "browser_read_pages", "completed", batch(results(FIRST, "本", "museum.test")))
    scope = {"initial_public_search": ["本"], "backup_public_pages": BACKUP, "named_site_search_pages": named}
    turn, updates = plan_turn([receipt], scope, searches=(FIRST + quote_plus("本"),)), {}
    with research_context() as budget:
        budget.activate()
        _settle_planned_reads(turn, [receipt], plain_workflow(), updates, False)
    [call] = updates["pending_tool_batch"]
    assert [page["url"] for page in call["input"]["pages"]] == [*hits, *expected]
    assert set(expected) <= set(updates.get("public_item_pages", ()))


def test_an_empty_search_moves_on_with_a_refused_one(clock):
    from nullion.tools import ToolResult

    refused = {"status": "failed", "read_kind": "text", "requested_url": FIRST + "c", "status_code": 429}
    plan = {"initial_public_search": list("abc"), "backup_public_pages": BACKUP}
    searches = tuple(FIRST + query for query in "abc")
    output = batch(results(FIRST, "a", "museum.test"), results(FIRST, "b"))
    output["pages"].append(refused)
    assert settle([ToolResult("r1", "browser_read_pages", "completed", output)], searches, plan) == [SECOND + "b", SECOND + "c"]
    # An empty page answers nothing, so the backup pages open too.
    output = batch(results(FIRST, "a"), results(FIRST, "b"))
    output["pages"].append(refused)
    opened = settle([ToolResult("r1", "browser_read_pages", "completed", output)], searches, plan)
    assert opened == [*BACKUP, *(SECOND + query for query in "abc")]


THIRD = "https://three.test/find?q="


def follow(monkeypatch, fates, *, named=()):
    """Every address opened for two searches, whose results are lists with three items each.

    ``fates`` holds the queries that each engine answers. Every item page links to more items of its own.
    """
    from nullion.agent_turn.discovery import _settle_planned_reads
    from nullion.research_budget import research_context
    from nullion.tools import ToolResult

    workflow = SimpleNamespace(outcomes={"o": {"kind": "fact", "required": True, "status": "pending", "id": "o", "description": "作品",
        "itemized": {"allow_alternative_items": True, "minimum": 4, "fields": [
            {"id": "link", "label": "予告", "kind": "source_link", "link_authority": "publisher", "required": True}]}}})
    engines = dict(zip((FIRST, SECOND, THIRD), fates))
    monkeypatch.setenv("NULLION_BROWSER_SEARCH_ENGINES", " ".join(f"{engine}{{searchTerms}}" for engine in engines))

    def fetch(url):
        engine, query = url[:-1], url[-1]
        if engine in engines:
            if query not in engines[engine]:
                return None
            found = results(engine, query, f"site-{query}.test")
            found["links"][0]["url"] = f"https://site-{query}.test/new"
            return found
        names = ["作品甲", "作品乙", "作品丙"]
        text = "\n".join(names)
        return {"url": url, "status": "completed", "document_title": "新作", "text": text, "atomic_text_capture": True,
                "publisher_collection": True, "links": [
                    {"url": f"{url}/{n}", "text": name, "listing_content_link": True, "listing_heading_link": True,
                     "heading_link": True, "text_char_start": text.index(name), "text_char_end": text.index(name) + 3}
                    for n, name in enumerate(names)]}

    searches, phase, receipts, opened, items = (FIRST + "a", FIRST + "b"), "sources", [], [], ()
    urls = [*named, *searches]
    plan = {"initial_public_search": ["a", "b"], "named_site_search_pages": list(named)}
    with research_context() as budget:
        budget.activate()
        for _ in range(9):
            opened += urls
            found = {url: fetch(url) for url in urls}
            output = batch(*filter(None, found.values()))
            output["pages"] += [{"status": "failed", "read_kind": "text", "requested_url": url, "status_code": 429}
                                for url, document in found.items() if document is None]
            receipts.append(ToolResult(f"r{len(receipts)}", "browser_read_pages",
                                       "completed" if output["documents"] else "failed", output))
            turn = {**plan_turn(receipts, plan, searches=searches, phase=phase), "public_item_pages": items}
            updates = {}
            _settle_planned_reads(turn, receipts[-1:], workflow, updates, False)
            if not (calls := updates.get("pending_tool_batch")):
                break
            urls = [target["url"] for call in calls for target in call["input"]["pages"]]
            searches, phase = updates["public_search_pages"], updates["public_read_batch"][0]
            items = updates.get("public_item_pages", items)
    assert budget.writing() and len(opened) == len(set(opened))
    # An item page's own links are never followed. What a named site lists are results, so theirs are, once.
    assert not any(url.split("/new/", 1)[-1].count("/") > url.startswith(tuple(named)) for url in opened if "/new/" in url)
    return set(opened)


def items(site, count=3):
    return {f"https://{site}.test/new/{n}" for n in range(count)}


@pytest.mark.parametrize("fates, sites", [
    # The queries each engine answers, and the lists whose items then open.
    (["a", "b"], "ab"), (["a", ""], "a"), (["a", "", "b"], "ab"), (["a", "", ""], "a"), (["", "a", "b"], "ab")])
def test_a_refused_search_and_a_found_list_both_go_on(clock, monkeypatch, fates, sites):
    opened = follow(monkeypatch, fates)
    assert {url for url in opened if "/new/" in url} == set().union(*(items(f"site-{site}") for site in sites))


@pytest.mark.parametrize("fates", [["ab"], ["", "ab"], ["", "", "ab"]])
@pytest.mark.parametrize("named", [(), ("https://named.test/new",)])
def test_searches_that_were_refused_together_still_open_items_of_both_lists(clock, monkeypatch, fates, named):
    # A named site's items never stand in for the searches.
    opened = follow(monkeypatch, fates, named=named)
    assert {"https://site-a.test/new", "https://site-b.test/new", "https://site-a.test/new/0"} <= opened
    # Read in one round with a named site's results, the lists share that round's room for items.
    assert "https://site-b.test/new/0" in opened or named and fates == ["ab"]
    assert not named or items("named") <= opened


@pytest.mark.parametrize("fates", [["ab"], ["a", "b"], ["a", ""], ["", ""]])
def test_lists_found_on_a_named_site_are_still_followed(clock, monkeypatch, fates):
    opened = follow(monkeypatch, fates, named=("https://named.test/new",))
    assert any(url.startswith("https://named.test/new/0/") for url in opened)


@settings(max_examples=60, deadline=None)
@given(st.lists(st.sampled_from(["展覧会", "cine nuevo", "أفلام", "b", "c d"]), min_size=1, max_size=4, unique=True).flatmap(
    lambda queries: st.tuples(st.just(queries), st.lists(st.sampled_from(["answered", "refused", "broken", "empty"]),
                                                       min_size=len(queries), max_size=len(queries)))))
def test_exactly_the_unanswered_searches_move_to_the_next_engine(case):
    from nullion.tools import ToolResult

    queries, fates = case
    with pytest.MonkeyPatch.context() as patch:
        patch.setenv("NULLION_BROWSER_SEARCH_ENGINES", f"{FIRST}{{searchTerms}} {SECOND}{{searchTerms}}")
        patch.setattr(config, "_refused_until", {})
        answered = [query for query, fate in zip(queries, fates) if fate == "answered"]
        output = batch(*(results(FIRST, query, "museum.test") for query in answered))
        output = batch(*output["documents"], *(results(FIRST, query) for query, fate in zip(queries, fates) if fate == "empty"))
        output["pages"] += [{"status": "failed", "read_kind": "text", "requested_url": FIRST + quote_plus(query),
                             **({"status_code": 429} if fate == "refused" else {})}
                            for query, fate in zip(queries, fates) if fate in ("refused", "broken")]
        receipt = ToolResult("r1", "browser_read_pages", "completed" if output["documents"] else "failed", output)
        opened = settle([receipt], tuple(FIRST + quote_plus(query) for query in queries), {"initial_public_search": queries})
    if {"refused", "broken"} & set(fates):
        assert opened == [SECOND + quote_plus(query) for query in queries if query not in answered]


@pytest.mark.parametrize("added", ["", "&rdr=1&id=0A"])
def test_an_unreadable_result_belongs_to_the_search_that_was_requested(clock, added):
    from nullion.agent_turn.discovery import _searches_with_unread_results
    from nullion.tools import ToolResult

    asked, target = FIRST + "a", "https://one.test/goto?u=0"
    listed = results(FIRST, "a", "museum.test")
    listed["url"] = asked + added
    listed["links"][0].update(url=target, text="Museo\nhttps://museum.test/a")
    output = batch(listed)
    output["pages"][0]["requested_url"] = asked
    opened = ToolResult("r2", "browser_read_pages", "failed", {"result_kind": "browser_page_collection", "pages": [
        {"status": "failed", "read_kind": "text", "requested_url": target, "failure_reason": "source_empty"}]})
    turn = {"tool_results": [ToolResult("r1", "browser_read_pages", "completed", output)], "public_search_pages": (asked,)}
    # The next engine continues from this address.
    assert _searches_with_unread_results(turn, [opened], None) == ({asked}, {asked})


def redirects(engine, query, count=2):
    """A result page whose links go through the engine's own address."""
    page = results(engine, query, *(f"site{n}.test" for n in range(count)))
    for n, link in enumerate(page["links"]):
        link.update(url=f"{engine}{quote_plus(query)}-go{n}", text=f"{query} {n}\nhttps://site{n}.test/{n}")
    return page


def leave(read):
    """The redirects led to their results."""
    for page, document in zip(read["pages"], read["documents"]):
        page["page_url"] = document["url"] = page["requested_url"].replace("one.test/find?q=", "site.test/")


def after_results(fates, scope=None, workflow=None):
    """What opens next after each search's results were read, empty or refused."""
    from nullion.agent_turn.discovery import _settle_planned_reads
    from nullion.research_budget import research_context
    from nullion.tools import ToolResult

    listed = [redirects(FIRST, query, len(rows)) for query, rows in fates.items()]
    output, pages = batch(*listed), []
    for page, rows in zip(listed, fates.values()):
        for link, fate in zip(page["links"], rows):
            pages.append((link["url"], fate))
    read = batch(*({"url": url, "status": "completed", "text": "本文", "document_title": "M"} for url, fate in pages if fate == "read"))
    leave(read)
    # A check for a person is a page of the engine itself, at the address that was asked for.
    walls = batch(*({"url": url, "status": "completed", "text": "確認", "document_title": "W"} for url, fate in pages if fate == "wall"))
    read = {**read, "documents": read["documents"] + walls["documents"], "pages": read["pages"] + walls["pages"]}
    read["pages"] += [{"status": "failed", "read_kind": "text", "requested_url": url, "failure_reason": f"source_{fate}"}
                      for url, fate in pages if fate not in ("read", "wall")]
    receipts = [ToolResult("r1", "browser_read_pages", "completed", output),
                ToolResult("r2", "browser_read_pages", "completed" if read["documents"] else "failed", read)]
    searches = tuple(FIRST + quote_plus(query) for query in fates)
    turn, updates = plan_turn(receipts, scope or {}, searches=searches, phase="details"), {}
    with research_context() as budget:
        budget.activate()
        _settle_planned_reads(turn, receipts[-1:], workflow, updates, False)
    batches = updates.get("pending_tool_batch") or ()
    return [page["url"] for call in batches for page in call["input"]["pages"]], updates.get("public_search_pages"), receipts


FATES = st.lists(st.sampled_from(["read", "empty", "error", "wall"]), min_size=1, max_size=4)


@settings(max_examples=80, deadline=None)
@given(st.dictionaries(st.sampled_from(["展覧会", "cine nuevo", "أفلام", "b"]), FATES, min_size=1, max_size=3), st.booleans(), st.booleans())
def test_another_engine_opens_only_for_a_search_without_enough_readable_results(fates, has_backup, listed):
    """A list needs several results of a search. Without a list one is enough beside a backup page, or else two."""
    # An engine that refused in one example must not rest in the next one, neither in memory nor in the shared file.
    with pytest.MonkeyPatch.context() as patch, tempfile.TemporaryDirectory() as home:
        patch.setenv("NULLION_BROWSER_SEARCH_ENGINES", f"{FIRST}{{searchTerms}} {SECOND}{{searchTerms}}")
        patch.setenv("NULLION_HOME", home)
        patch.setattr(config, "_refused_until", {})
        patch.setattr(config, "_empty_until", {})
        opened, pending, _ = after_results(fates, {"backup_public_pages": BACKUP if has_backup else []},
                                           workflow_for() if listed else plain_workflow())
    if not any({"read", "wall"} & set(rows) for rows in fates.values()):
        # Nothing could be read, so every search goes on, beside the plan's own pages.
        assert opened == [*(BACKUP if has_backup else []), *(SECOND + quote_plus(query) for query in fates)]
        return
    lost = {query: rows.count("empty") + rows.count("wall") for query, rows in fates.items()}
    unread = [query for query in fates if lost[query]]
    missed = [query for query in unread
              if fates[query].count("read") <= (lost[query] if listed else 0 if has_backup else 1)]
    # The plan's own pages stand in for any unreadable result, beside the next engine if one is asked.
    assert opened == [*(BACKUP if has_backup and unread else []), *(SECOND + quote_plus(query) for query in missed)]
    assert not opened or list(pending) == [SECOND + quote_plus(query) for query in missed]


@pytest.mark.parametrize("picks", [True, False])
def test_an_engines_own_links_do_not_answer_a_search(clock, picks):
    """A page of maps opened beside one readable and one empty result."""
    from nullion.agent_turn.discovery import _searches_with_unread_results
    from nullion.tools import ToolResult

    listed = redirects(FIRST, "a", 2)
    listed["links"].append({"text": "地図", "url": "https://maps.test/a", "listing_content_link": True})
    read = batch(*({"url": url, "status": "completed", "text": "本文", "document_title": "M"}
                   for url in (listed["links"][0]["url"], "https://maps.test/a")))
    leave(read)
    read["pages"].append({"status": "failed", "read_kind": "text", "requested_url": listed["links"][1]["url"],
                          "failure_reason": "source_empty"})
    turn = plan_turn([ToolResult("r1", "browser_read_pages", "completed", batch(listed))], {"backup_public_pages": BACKUP},
                     searches=(FIRST + "a",))
    found = _searches_with_unread_results(turn, [ToolResult("r2", "browser_read_pages", "completed", read)],
                                          workflow_for() if picks else plain_workflow())
    assert found == ({FIRST + "a"}, {FIRST + "a"} if picks else set())


@pytest.mark.parametrize("rows, backup, asked_again", [
    (["read", "empty"], True, False), (["read", "empty"], False, True), (["read", "read", "empty"], False, False),
    (["wall", "empty"], True, True), (["wall", "empty"], False, True)])
def test_a_wall_never_ends_a_plain_question(clock, rows, backup, asked_again):
    opened, _, _ = after_results({"博物館": rows}, {"backup_public_pages": BACKUP if backup else []}, plain_workflow())
    assert (SECOND + quote_plus("博物館") in opened) is asked_again


def test_a_check_with_text_of_its_own_is_not_a_result(clock):
    """The redirect never left the engine, so what it showed is not the page that was searched for."""
    from nullion.agent_turn.discovery import _searches_with_unread_results
    from nullion.tools import ToolResult

    listed = redirects(FIRST, "a", 2)
    urls = [link["url"] for link in listed["links"]]
    read = batch(*({"url": url, "status": "completed", "text": "請稍候", "document_title": "M"} for url in urls))
    leave(read)
    read["pages"][1]["page_url"] = urls[1]
    read["documents"][1]["url"] = urls[1]
    turn = plan_turn([ToolResult("r1", "browser_read_pages", "completed", batch(listed))], {"backup_public_pages": BACKUP},
                     searches=(FIRST + "a",))
    opened = [ToolResult("r2", "browser_read_pages", "completed", read)]
    assert _searches_with_unread_results(turn, opened, workflow_for()) == ({FIRST + "a"}, {FIRST + "a"})


def test_a_second_read_counts_the_results_of_every_call(clock):
    """Twelve results in two calls. The readable ones of the other call still answer the search."""
    from nullion.agent_turn.discovery import _searches_with_unread_results
    from nullion.tools import ToolResult

    shown = redirects(FIRST, "a", 12)
    links = [link["url"] for link in shown["links"]]

    def call(invocation_id, urls, blank):
        read = batch(*({"url": url, "status": "completed", "text": "本文", "document_title": "M"} for url in urls))
        leave(read)
        read["pages"] += [{"status": "failed", "read_kind": "text", "requested_url": url, "page_url": url,
                           "failure_reason": "source_empty"} for url in blank]
        return ToolResult(invocation_id, "browser_read_pages", "completed" if urls else "failed", read)

    again = call("r4", [], links[:3])
    turn = plan_turn([ToolResult("r1", "browser_read_pages", "completed", batch(shown)),
                      call("r2", links[3:4], links[:3]), call("r3", links[4:], []), again], {}, searches=(FIRST + "a",))
    assert _searches_with_unread_results(turn, [again], workflow_for()) == ({FIRST + "a"}, set())


BLANK = st.lists(st.sampled_from(["read", "blank", "empty"]), min_size=1, max_size=4)


@settings(max_examples=80, deadline=None)
@given(BLANK, BLANK, st.booleans(), st.booleans())
def test_blank_results_open_once_more_before_any_other_source(first, second, has_backup, listed):
    """A forwarding page that was still blank gets one more read. Only then do other pages replace it."""
    from nullion.agent_turn.discovery import _settle_planned_reads
    from nullion.research_budget import research_context
    from nullion.tools import ToolResult

    scope = {"backup_public_pages": BACKUP if has_backup else []}
    workflow = workflow_for() if listed else plain_workflow()
    search = FIRST + quote_plus("展覧会")
    shown = redirects(FIRST, "展覧会", len(first))
    links = [link["url"] for link in shown["links"]]

    def collected(invocation_id, fates):
        read = batch(*({"url": url, "status": "completed", "text": "本文", "document_title": "M"}
                       for url, fate in fates.items() if fate == "read"))
        leave(read)
        read["pages"] += [{"status": "failed", "read_kind": "text", "requested_url": url, "failure_reason": "source_empty",
                           "page_url": url if fate == "blank" else "https://elsewhere.test/"}
                          for url, fate in fates.items() if fate != "read"]
        return ToolResult(invocation_id, "browser_read_pages", "completed" if read["documents"] else "failed", read)

    def settled(receipts, pages):
        turn, updates = plan_turn(receipts, scope, searches=(search,), phase="details"), {}
        turn["invocation_metadata"][receipts[-1].invocation_id]["arguments"] = {"pages": pages}
        with research_context() as budget:
            budget.activate()
            _settle_planned_reads(turn, receipts[-1:], workflow, updates, False)
        return [page for call in updates.get("pending_tool_batch") or () for page in call["input"]["pages"]], updates

    with pytest.MonkeyPatch.context() as patch:
        patch.setenv("NULLION_BROWSER_SEARCH_ENGINES", f"{FIRST}{{searchTerms}} {SECOND}{{searchTerms}}")
        patch.setattr(config, "_refused_until", {})
        pages = [{"url": url, "read_kind": "text", "research_query": "日付"} for url in links]
        fates = dict(zip(links, first))
        receipts = [ToolResult("r1", "browser_read_pages", "completed", batch(shown)), collected("r2", fates)]
        opened, updates = settled(receipts, pages)
        lost, good = len(links) - first.count("read"), first.count("read")
        needed = bool(lost) and (has_backup or good <= (lost if listed else 1))
        blank = [page for page in pages if fates[page["url"]] == "blank"]
        # When no result opened at all, the engine itself is the problem.
        if not (needed and blank and good):
            assert not {page["url"] for page in opened} & set(links)
            return
        assert opened == blank
        assert updates["public_read_batch"][0] == "details" and updates["public_search_pages"] == (search,)
        again = {page["url"]: second[n % len(second)] for n, page in enumerate(blank)}
        fates |= again
        opened, updates = settled([*receipts, collected("r3", again)], blank)
        # What the first batch could read still counts, and nothing opens a third time.
        assert not {page["url"] for page in opened} & set(links)
        good = list(fates.values()).count("read")
        lost = len(links) - good
        engine = SECOND + quote_plus("展覧会") in {page["url"] for page in opened}
        assert engine is (bool(lost) and good <= (lost if listed else 0 if has_backup else 1))


def plain_workflow():
    return SimpleNamespace(outcomes={"o": {"kind": "fact", "required": True, "status": "pending", "id": "o", "description": "作品"}})


def workflow_for(*fields, minimum=2):
    return SimpleNamespace(outcomes={"o": {"kind": "fact", "required": True, "status": "pending", "id": "o", "description": "作品",
        "itemized": {"allow_alternative_items": True, "minimum": minimum, "fields": [
            {"id": "f", "label": "日付", "kind": "fact", "required": True}, *fields]}}})


OFFICIAL = {"id": "l", "label": "公式", "kind": "source_link", "link_authority": "publisher", "required": False}


def listing(url, *names):
    text = "\n".join(names)
    return {"url": url, "status": "completed", "document_title": "一覧", "text": text, "atomic_text_capture": True,
            "publisher_collection": True, "links": [
                {"url": f"{url}/{n}", "text": name, "listing_content_link": True, "listing_heading_link": True, "heading_link": True,
                 "text_char_start": text.index(name), "text_char_end": text.index(name) + len(name)} for n, name in enumerate(names)]}


def step(receipts, documents, failed, scope, workflow, *, searches, phase, items=()):
    from nullion.agent_turn.discovery import _settle_planned_reads
    from nullion.research_budget import research_context
    from nullion.tools import ToolResult

    output = batch(*documents)
    output["pages"] += [{"status": "failed", "read_kind": "text", "requested_url": url, "failure_reason": "source_error"}
                        for url in failed]
    receipts = [*receipts, ToolResult(f"n{len(receipts)}", "browser_read_pages", "completed" if documents else "failed", output)]
    turn, updates = {**plan_turn(receipts, scope, searches=searches, phase=phase), "public_item_pages": items}, {}
    with research_context() as budget:
        budget.activate()
        _settle_planned_reads(turn, receipts[-1:], workflow, updates, False)
    batches = updates.get("pending_tool_batch") or ()
    return [page["url"] for call in batches for page in call["input"]["pages"]], updates, receipts


@pytest.mark.parametrize("pending, expected", [((), []), ((FIRST + "a",), [*BACKUP, SECOND + "a"])])
def test_a_finished_plan_opens_no_backup_pages(clock, pending, expected):
    page = {"url": "https://site.test/0", "status": "completed", "text": "本文", "document_title": "作品甲"}
    opened, _, _ = step([], [page], [], {"backup_public_pages": BACKUP}, workflow_for(), searches=pending, phase="linked")
    assert opened == expected


@pytest.mark.parametrize("fields, followed", [((), False), ((OFFICIAL,), True)])
def test_an_item_from_a_backup_list_is_followed_only_for_its_official_link(clock, fields, followed):
    scope, workflow = {"backup_public_pages": BACKUP}, workflow_for(
        {"id": "s", "label": "出典", "kind": "source_link", "link_authority": "item_page", "required": True}, *fields)
    opened, updates, receipts = step([], [listing(BACKUP[0], "作品甲", "作品乙")], BACKUP[1:], scope, workflow, searches=(), phase="sources")
    assert opened == [f"{BACKUP[0]}/0", f"{BACKUP[0]}/1"]
    documents = [listing(url, "公式サイト", "地図") for url in opened]
    opened, _, _ = step(receipts, documents, [], scope, workflow, searches=(), phase="details",
                        items=updates.get("public_item_pages", ()))
    assert bool(opened) is followed


@pytest.mark.parametrize("route", ["search tool", "start page", "named site"])
def test_lists_found_without_a_backup_page_are_still_followed(clock, route):
    from nullion.tools import ToolResult

    workflow = workflow_for({"id": "s", "label": "出典", "kind": "source_link", "link_authority": "item_page", "required": True})
    start = "https://site.test/start"
    scope = {"backup_public_pages": BACKUP, "named_site_search_pages": [start] if route == "named site" else [],
             "selected_tool_names": ["web_search", "browser_read_pages"]}
    if route == "search tool":
        from nullion.agent_turn.discovery import _settle_planned_reads
        from nullion.research_budget import research_context

        found = ToolResult("r1", "web_search", "completed", {
            "result_kind": "public_search_results", "query": "a", "queries": ["a"], "results": [
            {"url": f"{start}/{n}", "title": f"作品 {n}", "snippet": "一覧"} for n in range(2)]})
        receipts = [found]
        turn, updates = plan_turn(receipts, scope), {}
        with research_context() as budget:
            budget.activate()
            _settle_planned_reads(turn, receipts, workflow, updates, False)
        opened = [page["url"] for call in updates["pending_tool_batch"] for page in call["input"]["pages"]]
    else:
        opened, updates, receipts = step([], [listing(start, "小説", "漫画")], [], scope, workflow, searches=(), phase="sources")
    assert opened == [f"{start}/0", f"{start}/1"]
    followed, _, _ = step(receipts, [listing(url, f"作品甲{n}", f"作品乙{n}") for n, url in enumerate(opened)], [], scope, workflow,
                          searches=(), phase="details", items=updates.get("public_item_pages", ()))
    assert followed and all(url.startswith(tuple(f"{page}/" for page in opened)) for url in followed)


def unopened(url, phase="worker_start"):
    return {"status": "failed", "read_kind": "text", "requested_url": url, "failure_reason": "source_timeout",
            "failure_scope": "invocation", "browser_read_phase": phase}


@pytest.mark.parametrize("query", ["本", "horario de hoy", "open today"])
@pytest.mark.parametrize("first, expected", [
    ([unopened], [FIRST]),                                       # The browser never started: its engine was never asked.
    ([lambda url: unopened(url, "navigation")], []),             # It was asked and did not answer.
    ([lambda url: {**unopened(url), "status_code": 429, "browser_read_phase": None}], []),
    ([unopened, unopened], []),                                  # One more try, never a third.
])
def test_an_engine_that_was_never_asked_gets_the_question_when_no_other_is_left(clock, query, first, expected):
    from nullion.tools import ToolResult

    def receipt(name, *pages, documents=()):
        return ToolResult(name, "browser_read_pages", "completed" if documents else "failed", {
            "result_kind": "browser_page_collection", "pages": list(pages), "documents": list(documents)})

    asked = [engine + quote_plus(query) for engine in (FIRST, SECOND)]
    earlier = [receipt(f"r{n}", page(asked[0])) for n, page in enumerate(first)]
    # The last engine shows only its own menu.
    menu = {"url": asked[1], "document_title": "Search", "text": "All Images Maps", "links": []}
    last = receipt("last", {"status": "completed", "read_kind": "text", "requested_url": asked[1], "page_url": asked[1]},
                   documents=[menu])
    opened = settle([*earlier, last], (asked[1],), {})
    assert opened == ([engine + quote_plus(query) for engine in expected] or "planned_reads_complete")


@pytest.mark.parametrize("name", ["Find your club", "Trouver un club", "店舗を探す"])
@pytest.mark.parametrize("links, answered, ending", [
    (["https://example.com/clubs"], False, None),                        # The model can open the site's own list.
    (["https://example.com/clubs"], True, "planned_reads_complete"),     # A search answered, so the plan is done.
    (["https://example.com/new-books"], False, "planned_reads_complete"),  # Only a link to the page itself.
    (["https://elsewhere.test/ad"], False, "planned_reads_complete"),
    ([], False, "planned_reads_complete"),
])
def test_a_site_that_links_on_keeps_the_research_open_when_no_search_answered(clock, name, links, answered, ending):
    from nullion.tools import ToolResult

    home = {"url": BACKUP[0], "document_title": "本", "text": "Welcome", "atomic_text_capture": True,
            "links": [{"text": name, "url": url, "listing_candidate": True, "listing_content_link": True} for url in links]}
    menu = {"url": SECOND + "a", "document_title": "a", "text": "All Images Maps", "links": []}
    found = results(SECOND, "a", "shop.test") if answered else menu
    first = ToolResult("r1", "browser_read_pages", "completed", batch(home, found))
    plan = {"initial_public_search": ["a"], "backup_public_pages": BACKUP[:1]}
    # The engine before this one is free and was never asked, so it still gets the question.
    assert settle([first], (SECOND + "a",), plan) == [FIRST + "a"]
    config.note_search_refusal(FIRST + "a")
    assert settle([first], (SECOND + "a",), plan) == ending


def test_a_second_try_that_fails_asks_no_engine_the_same_question_again(clock):
    from nullion.tools import ToolResult

    def failed(name, page):
        return ToolResult(name, "browser_read_pages", "failed", {"result_kind": "browser_page_collection", "pages": [page]})

    first, second = failed("r1", unopened(FIRST + "a")), failed("r2", unopened(SECOND + "a", "navigation"))
    plan = {"initial_public_search": ["a"]}
    assert settle([first], (FIRST + "a",), plan) == [SECOND + "a"]
    assert settle([first, second], (SECOND + "a",), plan) == [FIRST + "a"]
    again = failed("r3", unopened(FIRST + "a", "navigation"))
    assert settle([first, second, again], (FIRST + "a",), plan) == "public_search_unavailable"


@pytest.mark.parametrize("status, carried", [("completed", "results"), ("failed", "candidates")])
def test_a_page_opened_from_search_results_does_not_keep_the_research_open(clock, status, carried):
    from nullion.tools import ToolResult

    row = {"title": "Result", "url": "https://shop.test/item"}
    search = ToolResult("w", "web_search", status, {"result_kind": "public_search_results", carried: [row]})
    page = {"url": row["url"], "document_title": "本", "text": "Item", "atomic_text_capture": True,
            "links": [{"text": "More", "url": "https://shop.test/more", "listing_content_link": True}]}
    plan = {"initial_public_search": ["a"], "backup_public_pages": BACKUP}
    assert settle([search, ToolResult("p", "browser_read_pages", "completed", batch(page))], (), plan) == "planned_reads_complete"
    # A page that only a result led to is not the plan's own either.
    assert settle([ToolResult("p", "browser_read_pages", "completed", batch(page))], (), plan) == "planned_reads_complete"


@pytest.mark.parametrize("content", ["{}", "not json", '{"default_search_provider_data": {"mirrored_template_url_data": null}}'])
def test_a_browser_profile_without_an_engine_is_read_once_not_for_every_link(tmp_path, monkeypatch, content):
    from pathlib import Path

    profile = tmp_path / "Default" / "Preferences"
    profile.parent.mkdir()
    profile.write_text(content, encoding="utf-8")
    monkeypatch.setenv("NULLION_BROWSER_PREFERRED", "brave")
    monkeypatch.setenv("NULLION_BROWSER_USER_DATA_DIR", str(tmp_path))
    monkeypatch.setenv("NULLION_BROWSER_SEARCH_ENGINES", "default")
    reads, read_text = [], Path.read_text
    monkeypatch.setattr(Path, "read_text", lambda path, *args, **kwargs: (reads.append(path), read_text(path, *args, **kwargs))[1])
    assert not any(config.configured_search_term(f"https://engine.test/?q={number}") for number in range(50))
    assert reads == [profile]
    # An engine that the person chooses later counts at once.
    profile.write_text('{"default_search_provider_data": {"mirrored_template_url_data": '
                       '{"url": "https://engine.test/?q={searchTerms}"}}}', encoding="utf-8")
    assert config.configured_search_term("https://engine.test/?q=x") == "x"


@pytest.mark.parametrize("lost, second, stays_open", [
    # Most results of the only search were lost to checks. The page that the plan named links on to its own site.
    (2, None, True), (1, None, False),
    # Another engine answered the same question, or showed nothing either.
    (2, "answered", False), (2, "empty", True)])
def test_a_named_page_is_followed_when_the_results_of_a_search_were_lost(clock, lost, second, stays_open):
    from nullion.agent_turn.discovery import _only_a_site_answered
    from nullion.research_budget import research_context
    from nullion.tools import ToolResult

    links = [f"https://one.test/go?to={n}" for n in range(3)]
    shown = results(FIRST, "本")
    shown["links"] = [{"text": f"資料 https://s{n}.test/", "url": url, "listing_content_link": True} for n, url in enumerate(links)]
    venue = {"url": BACKUP[0], "status": "completed", "document_title": "店", "text": "本 店", "links": [
        {"text": "暦", "url": "https://example.com/calendar"}]}
    opened = [{"url": f"https://s{n}.test/", "status": "completed", "document_title": "本", "text": "本", "links": []}
              for n in range(lost, 3)]
    pages = batch(*opened)
    for page, url in zip(pages["pages"], links[lost:]):
        page["requested_url"] = url
    pages["pages"] += [{"status": "failed", "read_kind": "text", "requested_url": url, "failure_reason": "search_check",
                        "page_url": url} for url in links[:lost]]
    rows = [ToolResult("a", "browser_read_pages", "completed", batch(shown, venue)),
            ToolResult("b", "browser_read_pages", "completed", pages)]
    if second:
        rows.append(ToolResult("c", "browser_read_pages", "completed", batch(
            results(SECOND, "本", *(["a.test", "b.test"] if second == "answered" else [])))))
    turn = plan_turn(rows, {"initial_public_search": ["本"], "backup_public_pages": BACKUP[:1]})
    with research_context() as budget:
        budget.activate()
        assert _only_a_site_answered(turn, rows[-1:], budget) is stays_open


@pytest.mark.parametrize("check_at, opened_links", [(None, 9), (4, 6)])
def test_an_engines_links_open_a_few_at_a_time_and_none_after_a_check(clock, monkeypatch, check_at, opened_links):
    """The total stays the same: every link gets its turn, and pages lost to a check do not count as reads."""
    import asyncio
    from types import SimpleNamespace as Row

    from nullion.plugins.browser_plugin.browser_policy import BrowserPolicy
    from nullion.plugins.browser_plugin.browser_reads import PageReadBatch, execute_page_batch
    from nullion.research_budget import after_tool, before_tool, research_context
    from nullion.tools import ToolInvocation, ToolResult, ToolRiskLevel, ToolSideEffectClass, ToolSpec

    monkeypatch.undo()  # Real time for the batch.
    monkeypatch.setenv("NULLION_BROWSER_SEARCH_ENGINES", "https://example.com/find?q={searchTerms}")
    state = Row(opened=[], now=0, most=0, urls={})

    class Browser:
        uses_leased_public_tabs = True

        async def navigate(self, session, url):
            state.opened.append(url)
            state.now, state.most = state.now + 1, max(state.most, state.now + 1)
            await asyncio.sleep(.02)
            state.now -= 1
            checked = check_at is not None and len(state.opened) >= check_at
            state.urls[session] = url if checked else f"https://site{url[-1]}.test/a"

        async def run_js(self, session, script):
            url = state.urls[session]
            if "location.href" in script and "captured" not in script:
                return url
            text = "確認" if "example.com" in url else "本 " * 50
            return {"url": url, "title": "本", "text": text, "links": [], "atomic_text_capture": True,
                    "text_visible": True, "text_truncated": False}

        async def close_session(self, session):
            pass

    urls = [f"https://example.com/go?to={n}" for n in range(9)]
    pages = {"independent_pages": True, "pages": [{"url": url, "read_kind": "text"} for url in urls]}
    found, _, _ = asyncio.run(execute_page_batch(
        Browser(), BrowserPolicy(), PageReadBatch.model_validate(pages), parent_session="read", invocation_id="one",
        reused_pages={}, allow_private=False, budget=10, focus_public_text=True,
        flow_context={"_public_research_page_read": True,
                      "_search_result_sites": {url: f"site{n}.test" for n, url in enumerate(urls)}}))
    assert state.most <= 3 and len(state.opened) <= opened_links and (check_at or len(state.opened) == 9)
    lost = sum(page.get("failure_reason") == "search_check" for page in found)
    assert bool(lost) is bool(check_at)

    spec = ToolSpec("browser_read_pages", "Read pages", ToolRiskLevel.LOW, ToolSideEffectClass.READ, False, 3,
                    capability_tags=("web",), independent_batch=("pages", "independent_pages"))
    call = ToolInvocation("r", spec.name, "operator", pages)
    with research_context() as budget:
        assert before_tool(spec, call) is None
        after_tool(spec, call, ToolResult("r", spec.name, "completed", {"pages": found}))
        assert budget.native_calls == 9 - lost
