"""Once one listing covers the question, a batch stops waiting for its slowest pages."""
import asyncio
import contextlib
import time
from collections import Counter
from types import SimpleNamespace

import pytest

WINDOW = [{"start": "2026-12-03", "end": "2026-12-24"}]
NEED = {"windows": WINDOW, "records": 2}
SLOW = 1.2


def capture(url, rows=()):
    return {"url": url, "text": "作品の一覧", "atomic_text_capture": True, "auto_detail": False,
            "table_text": "作品\t日付\n" + "".join(f"{name}\t{day}\n" for name, day in rows),
            "table_headers": [{"offset": 0, "columns": ["作品", "日付"]}],
            "links": [{"url": f"{url}#{n}", "text": name, "table_row": str(n), "table_cell": "0"}
                      for n, (name, _) in enumerate(rows)]}


def read(monkeypatch, delays, rows, context, **batch):
    """Load one page per site. The first holds the listing rows."""
    from nullion.plugins.browser_plugin import browser_reads
    from nullion.plugins.browser_plugin.browser_policy import BrowserPolicy

    monkeypatch.setattr(browser_reads, "COVERED_BATCH_GRACE_SECONDS", .3)
    urls = [f"https://site{n}.example.com/list" for n in range(len(delays))]
    opened = {}

    class Browser:
        async def navigate(self, session, url):
            opened[session] = url
            await asyncio.sleep(delays[urls.index(url)])

        async def run_js(self, session, script):
            url = opened[session]
            return url if script == "() => location.href" else capture(url, rows if url == urls[0] else ())

        async def close_session(self, session):
            pass

    pages = browser_reads.PageReadBatch.model_validate({"independent_pages": True, **batch, "pages": [
        {"url": url, "read_kind": "text"} for url in urls]})
    started = time.monotonic()
    found, _, _ = asyncio.run(browser_reads.execute_page_batch(
        Browser(), BrowserPolicy(), pages, parent_session="read", invocation_id="one", reused_pages={},
        allow_private=False, flow_context={"_public_research_page_read": True, **context}, budget=10,
        focus_public_text=True))
    return found, time.monotonic() - started


IN_WINDOW = [("光の庭", "2026-12-10"), ("Éclats", "2026-12-12")]


def test_a_covered_batch_keeps_pages_that_arrive_soon_and_drops_the_slow_one(monkeypatch):
    found, elapsed = read(monkeypatch, [0, .15, 60], IN_WINDOW, {"_listing_coverage_need": NEED})
    assert [row["status"] for row in found] == ["completed", "completed", "failed"]
    # Say why it has no text. It did not time out, and nothing was wrong with it.
    assert found[2]["failure_reason"] == "listing_covered"
    assert elapsed < 9  # Including the first load of the libraries.


@pytest.mark.parametrize("rows, context, batch", [
    (IN_WINDOW, {}, {}),  # Every other read waits, such as pages opened for one record's facts.
    (IN_WINDOW[:1], {"_listing_coverage_need": NEED}, {}),  # Too few records.
    ([(name, "2026-10-01") for name, _ in IN_WINDOW], {"_listing_coverage_need": NEED}, {}),  # Outside the dates.
    (IN_WINDOW, {"_listing_coverage_need": NEED}, {"independent_pages": False}),
])
def test_other_batches_wait_for_every_page(monkeypatch, rows, context, batch):
    found, elapsed = read(monkeypatch, [0, 0, SLOW], rows, context, **batch)
    assert [row["status"] for row in found] == ["completed"] * 3 and elapsed >= SLOW


@pytest.mark.parametrize("delays, dropped", [
    ([0, .15, 60], True), ([0, SLOW, .1], False),   # The results decide how long it takes, not a page beside them.
])
def test_a_page_beside_the_search_results_never_holds_them_up(monkeypatch, delays, dropped):
    found, elapsed = read(monkeypatch, delays, (), {"_pages_beside_results": ["https://site2.example.com/list"]})
    assert [row["status"] for row in found] == ["completed", "completed", "failed" if dropped else "completed"]
    assert elapsed < 9 and (dropped or elapsed >= SLOW)


@pytest.mark.parametrize("phase, asked, beside", [
    ("details", ["https://a.test/", "https://plan.test/"], ["https://plan.test/"]),
    ("details", ["https://plan.test/"], []),   # Alone it is the answer's only source.
    ("sources", ["https://a.test/", "https://plan.test/"], []),
    ("details", ["https://a.test/", "https://other.test/"], [])])   # Opened in place of lost results, so it is waited for.
def test_only_pages_added_to_results_are_not_waited_for(phase, asked, beside):
    from nullion.agent_turn.discovery import pages_beside_results
    from nullion.tools import ToolResult

    plan = ToolResult("s", "request_tool_scope", "completed", {
        "capabilities": ["web"], "backup_public_pages": ["https://plan.test/", "https://other.test/"]})
    state = {"public_read_batch": (phase, ("b",)), "tool_results": [plan], "public_item_pages": ("https://plan.test/",)}
    assert pages_beside_results(state, "b", [{"url": url} for url in asked]) == beside


def test_a_one_page_batch_waits_for_its_page_and_reports_it(monkeypatch):
    found, elapsed = read(monkeypatch, [SLOW], IN_WINDOW, {"_listing_coverage_need": NEED})
    assert found[0]["status"] == "completed" and elapsed >= SLOW


@pytest.mark.parametrize("reason, offered", [("listing_covered", True), ("source_timeout", False)])
def test_a_page_that_was_never_read_can_still_be_opened(reason, offered):
    from nullion.agent_turn.destinations import _unattempted_public_listing_links
    from nullion.tools import ToolResult

    first, later = "https://list.example.com/new", "https://maker.example.com/film"
    listing = {**capture(first, IN_WINDOW), "capture_id": "a", "captured_at": 1.0}
    listing["links"][0]["url"] = later
    result = ToolResult("r", "browser_read_pages", "completed", {
        "result_kind": "browser_page_collection", "documents": [listing], "items": [], "details": [], "pages": [
            {"status": "completed", "requested_url": first, "page_url": first, "read_kind": "text", "capture_id": "a"},
            {"status": "failed", "requested_url": later, "read_kind": "text", "failure_reason": reason,
             "failure_scope": "invocation"}]})
    arguments = {"pages": [{"url": first, "read_kind": "text"}, {"url": later, "read_kind": "text"}]}
    links = _unattempted_public_listing_links([result], {"r": {"arguments": arguments, "tool_arguments": arguments}})
    assert (later in links) is offered


def test_the_reader_and_discovery_use_one_coverage_need():
    from nullion.agent_turn.discovery import _dated_listing_coverage, _listing_coverage_need

    def workflow(*fields):
        return SimpleNamespace(outcomes={"films": {"itemized": {"fields": fields}}, "other": {"itemized": {"fields": fields}}})

    day, rating = {"date_window": WINDOW[0]}, {"qualifies_item": True}
    assert _listing_coverage_need(workflow(day), Counter(films=2)) == NEED
    # Another filter can rule out some of the dated records.
    assert _listing_coverage_need(workflow(day, rating), Counter(films=2))["records"] == 4
    assert _listing_coverage_need(workflow(rating), Counter(films=2)) is None
    assert _listing_coverage_need(workflow(day), Counter(films=2, other=1)) is None
    receipt = SimpleNamespace(invocation_id="r", output={"documents": [capture("https://list.example.com/new", IN_WINDOW)]})
    assert _dated_listing_coverage([receipt], workflow(day), Counter(films=2))[0]
    assert not _dated_listing_coverage([receipt], workflow(day), Counter(films=3))[0]


def test_a_page_left_out_is_not_a_failure_to_recover_from():
    from nullion.agent_turn.destinations import _public_research_source_recovery
    from nullion.tools import ToolResult

    def recovery(reason):
        done = {"status": "completed", "requested_url": "https://a.example.com/", "page_url": "https://a.example.com/",
                "read_kind": "text"}
        cut = {"status": "failed", "requested_url": "https://b.example.com/", "read_kind": "text",
               "failure_reason": reason, "failure_scope": "invocation"}
        return _public_research_source_recovery([ToolResult("r", "browser_read_pages", "completed", {
            "result_kind": "browser_page_collection", "pages": [done, cut], "documents": []})], {"browser_read_pages"})

    assert recovery("listing_covered") == (False, [])
    assert recovery("source_timeout")[0]


@pytest.mark.parametrize("origin, phase, call, allowed", [
    ("https://engine.example.com/search?q=映画", "details", "read", True),
    ("https://list.example.com/new", "details", "read", False),  # A listing's own item pages.
    ("https://engine.example.com/search?q=映画", "linked", "read", False),
    ("https://engine.example.com/search?q=映画", "details", "another", False),
])
def test_only_pages_found_by_a_search_can_be_left_out(monkeypatch, origin, phase, call, allowed):
    monkeypatch.setenv("NULLION_BROWSER_SEARCH_ENGINES", "https://engine.example.com/search?q={searchTerms}")
    from nullion.agent_turn.discovery import _search_batch_coverage_need
    from nullion.tools import ToolResult

    urls = ["https://a.example.com/x", "https://b.example.com/y"]
    source = ToolResult("s", "browser_read_pages", "completed", {"result_kind": "browser_page_collection", "documents": [
        {**capture(origin), "links": [{"url": url, "text": "作品"} for url in urls]}],
        "pages": [{"status": "completed", "requested_url": origin, "page_url": origin, "read_kind": "text"}]})
    workflow = SimpleNamespace(outcomes={"films": {"kind": "fact", "required": True, "status": "pending", "itemized": {
        "allow_alternative_items": True, "minimum": 2, "fields": [{"id": "day", "kind": "fact", "date_window": WINDOW[0]}]}}})
    state = {"public_read_batch": (phase, ("read",)), "workflow_checkpoint": workflow}
    pages = [{"url": url} for url in urls]
    assert _search_batch_coverage_need(state, [source], call, pages) == (NEED if allowed else None)
    # One page from elsewhere is enough to wait for the whole batch.
    assert _search_batch_coverage_need(state, [source], call, [*pages, {"url": "https://c.example.com/"}]) is None


def test_a_covered_batch_still_waits_for_half_of_its_pages(monkeypatch):
    """The covering list can be about something else, such as a calendar."""
    found, elapsed = read(monkeypatch, [0, SLOW, SLOW, 60, 60], IN_WINDOW, {"_listing_coverage_need": NEED})
    assert [row["status"] for row in found] == ["completed"] * 3 + ["failed"] * 2 and elapsed >= SLOW


def test_a_tab_the_browser_was_still_opening_is_closed_after_a_stop():
    from nullion.plugins.browser_plugin.browser_policy import BrowserPolicy
    from nullion.plugins.browser_plugin.public_page_reads import PublicReadBackend

    closed = []

    class Page:
        async def close(self):
            closed.append(True)

    class Context:
        async def new_page(self):
            await asyncio.sleep(.05)
            return Page()

    async def check():
        task = asyncio.ensure_future(PublicReadBackend(Context(), BrowserPolicy(), False, None)._open("one"))
        await asyncio.sleep(.01)
        task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await task

    asyncio.run(check())
    assert closed == [True]


@pytest.mark.parametrize("name, arguments, need", [
    ("browser_read_pages", {"pages": [{"url": "https://a.example.com/x"}, {"url": "https://b.example.com/y"}]}, NEED),
    ("browser_read_pages", {"pages": [{"url": "https://elsewhere.example.com/"}]}, None),
    ("browser_run_task", {"task": "作品を探す"}, None),
    ("code_mode", {"code": "1"}, None),
])
def test_a_real_tool_call_carries_the_need_only_for_a_search_batch(monkeypatch, name, arguments, need):
    from nullion.agent_turn.execution import _ToolCall, _browser_invocation
    from nullion.tools import ToolRegistry, ToolResult, ToolRiskLevel, ToolSideEffectClass, ToolSpec

    monkeypatch.setenv("NULLION_BROWSER_SEARCH_ENGINES", "https://engine.example.com/search?q={searchTerms}")
    engine = "https://engine.example.com/search?q=映画"
    scope = ToolResult("scope", "request_tool_scope", "completed", {
        "capabilities": ["web"], "available_tools": ["browser_read_pages", name],
        "selected_tool_names": ["browser_read_pages"], "evidence_policy": "fresh"})
    search = ToolResult("s", "browser_read_pages", "completed", {
        "result_kind": "browser_page_collection", "pages": [], "documents": [
            {"url": engine, "links": [{"url": "https://a.example.com/x"}, {"url": "https://b.example.com/y"}]}]})
    workflow = SimpleNamespace(outcomes={"films": {"kind": "fact", "required": True, "status": "pending",
        "description": "作品", "itemized": {"allow_alternative_items": True, "minimum": 2, "fields": [
            {"id": "day", "kind": "fact", "required": True, "date_window": WINDOW[0]}]}}})
    registry = ToolRegistry()
    registry.register(ToolSpec(name, "x", ToolRiskLevel.LOW, ToolSideEffectClass.READ, False, 3,
                               capability_tags=("web",)), lambda _: None)
    call = _ToolCall("read", name, arguments)
    call.spec = registry.get_spec(name)
    context = {}
    batch = SimpleNamespace(results=[scope, search], registry=registry, user_message="作品", store=None,
                            conversation_id=None, principal_id="p", state={
        "user_message": "作品", "public_read_batch": ("details", ("read",)), "workflow_checkpoint": workflow})
    _browser_invocation(batch, call, SimpleNamespace(connector_app_ids=(), valid=True), context, dict(arguments))
    assert context["_public_research_page_read"]
    assert context.get("_listing_coverage_need") == need
