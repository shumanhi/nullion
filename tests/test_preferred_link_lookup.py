"""Saved link preferences are looked up beside the writer and attached only when the page matches."""
from datetime import date
import json
import threading
import time
from types import SimpleNamespace
from urllib.parse import parse_qs, urlsplit

import pytest
from hypothesis import given, strategies as st

from nullion.agent_turn import link_lookup
from nullion.agent_turn.link_lookup import PreferredLinks, Work, link_matches
from nullion.research_item_review import _FieldReview, _VerifiedResearchItem
from nullion.research_presentation import ResearchItem, ResearchItemField
from nullion.tools import ToolResult, ToolSideEffectClass

FIELD = {"id": "clip", "label": "予告編", "kind": "source_link", "required": False, "link_authority": "publisher",
         "lookup_preference": True, "link_site": "clips.com", "link_word": "予告編"}
WINDOW = {"id": "day", "label": "公開日", "kind": "fact", "required": True, "event": "release",
          "date_window": {"start": "2026-12-03", "end": "2026-12-24"}}


DATED = Work("光の庭", frozenset({"Canal"}), frozenset({"2026"}))


@pytest.mark.parametrize("title,expected", [
    ("光の庭 | 予告編 | Canal", True),
    ("予告編：光の庭 | Canal", True),
    ("光の庭 | 予告編 (2026)", True),
    ("光の庭 | 予告編 | 別の配信", False),
    ("星 光の庭 | 予告編 | Canal", False),
    ("光の庭 | 予告編 (1998) | Canal", False),
    ("光の庭 | 対談 | Canal", False),
    ("光の庭 | 予告編", False),
    (None, False),
])
def test_a_link_needs_the_name_the_word_and_a_shared_detail(title, expected):
    assert link_matches(DATED, FIELD, title, "https://www.clips.com/1") is expected
    assert not link_matches(DATED, FIELD, title, "https://clips.com.evil.test/1")


@pytest.mark.parametrize("name,title,expected", [
    ("Dune", "Dune | Official Clip | Canal", True),
    ("Dune", "Dune — Official Clip | Canal", True),
    ("Dune", "Dune: Part Two | Official Clip | Canal", False),
    ("It", "It Ends With Us - Official Clip | Canal", False),
    ("Frozen", "Frozen 2 Official Clip | Canal", False),
    ("Max", "Max Payne Clip | Canal", False),
    ("Dune", "Dune Clip Reaction | Canal", False),
    ("Dune", "Dune | Clip (fan made) | Canal", False),
    ("The Killer", "The Killer (1989) | Official Clip | Canal", False),
    ("Dune", "Dune | Part Two | Official Clip | Canal", False),
    ("Dune", "Dune - Season 1 | Official Clip | Canal", False),
    ("Dune", "Dune | Official Clip | Reaction | Canal", False),
    ("Dune", "Dune (1984) | Official Clip | 2023 Remaster", False),
    ("Dune", "Dune | Official Clip 2 | Canal - Clips", True),
    ("Blade Runner 2049", "Blade Runner 2049 | Official Clip | Canal", True),
])
def test_a_sequel_namesake_or_reaction_is_not_the_item(name, title, expected):
    field = {**FIELD, "link_word": "clip", "link_qualifier": "official"}
    work = Work(name, frozenset({"Canal"}), frozenset({"2023"}))
    assert link_matches(work, field, title, "https://clips.com/1") is expected
    # The saved word itself identifies no item.
    assert not link_matches(Work(name, frozenset({"Clip"})), field, f"{name} | Clip", "https://clips.com/1")
    # With nothing to compare, even the right title proves nothing.
    assert not link_matches(Work(name), field, title, "https://clips.com/1")


class Registry:
    def __init__(self, titles, shown=None, listed=1, added=""):
        self.titles, self.shown, self.listed, self.added, self.reads = titles, shown, listed, added, []

    def get_spec(self, name):
        return SimpleNamespace(name=name, side_effect_class=ToolSideEffectClass.READ, requires_approval=False,
                               independent_batch=("pages", "independent_pages"))

    def invoke(self, invocation):
        urls = [page["url"] for page in invocation.arguments["pages"]]
        self.reads.append(urls)
        pages, documents = [], []
        for url in urls:
            query = parse_qs(urlsplit(url).query).get("q")
            if query:
                name = next((name for name in self.titles if name in query[0]), None)
                document = {"document_title": f"{query[0]} - Engine", "links": [] if name is None else [
                    {"url": f"https://clips.com/{list(self.titles).index(name)}", "listing_content_link": True,
                     "text": self.titles[name]}]}
                if self.listed > 1:
                    document["links"] = [{"url": f"https://clips.com/{number}", "listing_content_link": True, "text": title}
                                         for number, title in enumerate(self.titles.values())]
                if self.shown:
                    document["links"][0].update(url=REDIRECT, text=self.shown)
            else:
                document = {"document_title": list(self.titles.values())[0 if url == REDIRECT else int(url.rsplit("/", 1)[1])],
                            "links": []}
            page_url = "https://clips.com/0" if url == REDIRECT else url + self.added if query else url
            pages.append({"status": "completed", "read_kind": "text", "requested_url": url, "page_url": page_url})
            documents.append({"url": page_url, "status": "completed", "publisher_collection": bool(query), **document})
        return ToolResult(invocation.invocation_id, invocation.tool_name, "completed", {
            "result_kind": "browser_page_collection", "pages": pages, "documents": documents})


def lookup(monkeypatch, titles, names, *, dated, wait=None, known=None, service=None, shown=None, listed=1, added=""):
    monkeypatch.setenv("NULLION_BROWSER_SEARCH_ENGINES", "https://engine.example/search?q={searchTerms}")
    monkeypatch.setattr(link_lookup, "candidates",
                        lambda outcome, results: (wait and wait.wait(5), tuple(
                            Work(name, frozenset({"Canal"}), frozenset({"2026"})) for name in names) if dated else ())[1])
    plan = {"allow_alternative_items": True, "minimum": 1, "fields": [WINDOW, FIELD, *([{"id": "s", "label": "配信", "kind": "fact"}] if service else [])]}
    outcomes = {"list": {"required": True, "status": "pending", "itemized": plan}}
    registry = Registry(titles, shown, listed, added)
    turn = SimpleNamespace(checkpoint=SimpleNamespace(outcomes=outcomes, discovered_sources={}), results=[], registry=registry,
                           state={"principal_id": "web:fixture"}, iterations=1,
                           budget=SimpleNamespace(link_lookup=None, source_completed=lambda result: True))
    fields = (ResearchItemField("公開日", "fact", "2026-12-04", source_day=date(2026, 12, 4)),
              ResearchItemField("予告編", "source_link", known, link_authority="publisher"),
              *([ResearchItemField("配信", "fact", service)] if service else []))
    items = [_VerifiedResearchItem(ResearchItem(name, "https://guide.test/", fields, ""), "list", {},
                                   _FieldReview.assess(plan, fields, None), ("r", "/documents/0", ())) for name in names]
    links = PreferredLinks(turn, {"selected_tool_names": ["browser_read_pages"]}).start()
    links.attach(items)
    if wait:
        wait.set()
    return items, registry, turn


@pytest.mark.parametrize("dated", [True, False])
@pytest.mark.parametrize("added", ["", "&rdr=1&id=0A"])  # An engine can add to the address of its result page.
def test_each_pick_gets_only_its_own_checked_link(monkeypatch, dated, added):
    titles = {"光の庭": "光の庭 | 予告編 (2026)", "海の声": "海の声 | 対談 (2026)"}
    items, registry, turn = lookup(monkeypatch, titles, ("光の庭", "海の声", "山"), dated=dated, added=added)
    assert [item.presentation.fields[1].value for item in items] == ["https://clips.com/0", None, None]
    assert all(item.eligible for item in items)
    # One batch of searches and one of matching results, never a read per pick.
    assert [len(urls) for urls in registry.reads] == [3, 1]
    # A partial answer rechecks its links against opened pages.
    assert turn.checkpoint.discovered_sources["preferred_links"] == ["https://clips.com/0"]


def test_an_item_fact_completes_a_row_without_searching_again(monkeypatch):
    items, registry, _ = lookup(monkeypatch, {"光の庭": "光の庭 | 予告編 | 配信"}, ("光の庭",), dated=True, service="配信")
    assert items[0].presentation.fields[1].value == "https://clips.com/0"
    assert [len(urls) for urls in registry.reads] == [1, 1]


REDIRECT = "https://engine.example/goto?u=0"


def test_a_better_result_is_opened_once_the_item_facts_are_known(monkeypatch):
    titles = {"光の庭": "光の庭 | 予告編", "別": "光の庭 | 予告編 | 配信"}
    items, registry, _ = lookup(monkeypatch, titles, ("光の庭",), dated=True, service="配信", listed=2)
    assert items[0].presentation.fields[1].value == "https://clips.com/1"
    assert registry.reads[1:] == [["https://clips.com/0"], ["https://clips.com/1"]]


@pytest.mark.parametrize("text,opened,expected", [
    ("Clips\nhttps://www.clips.com › watch\n光の庭 | 予告編 | Canal", "光の庭 | 予告編 | Canal", True),
    ("光の庭 | 予告編 | Canal\nhttps://www.clips.com/watch?v=0", "光の庭 | 予告編 | Canal", True),
    ("光の庭 | 予告編 | Can...\nhttps://www.clips.com › watch\n2:15", "光の庭 | 予告編 | Canal", True),
    # The result only decides what to open. The page itself decides on the link.
    ("光の庭 | 予告編\nhttps://www.clips.com › watch", "光の庭 | 予告編 | 別の配信", False),
])
def test_a_search_result_can_redirect_and_show_its_address(monkeypatch, text, opened, expected):
    items, registry, _ = lookup(monkeypatch, {"光の庭": opened}, ("光の庭",), dated=True, shown=text)
    assert items[0].presentation.fields[1].value == ("https://clips.com/0" if expected else None)
    assert registry.reads[1] == [REDIRECT]


def test_a_slow_or_failing_lookup_leaves_the_answer_as_it_was(monkeypatch):
    monkeypatch.setattr(link_lookup, "FINISH_SECONDS", .01)
    titles = {"光の庭": "光の庭 | 予告編 (2026)"}
    items, _, _ = lookup(monkeypatch, titles, ("光の庭",), dated=True, wait=threading.Event())
    assert items[0].presentation.title == "光の庭" and items[0].eligible

    def fail(self, items):
        raise KeyError("fixture")

    monkeypatch.setattr(PreferredLinks, "_attached", fail)
    items, _, _ = lookup(monkeypatch, titles, ("光の庭",), dated=True)
    assert [item.presentation.fields[1].value for item in items] == [None]


def test_an_item_that_already_has_its_link_is_not_looked_up_again(monkeypatch):
    items, registry, _ = lookup(monkeypatch, {}, ("光の庭",), dated=False, known="https://clips.com/9")
    assert items[0].presentation.fields[1].value == "https://clips.com/9" and registry.reads == []


def test_no_lookup_starts_without_a_named_page_or_a_public_reader():
    plan = {"fields": [{key: value for key, value in FIELD.items() if key not in ("link_site", "link_word")}]}
    turn = SimpleNamespace(results=[], registry=Registry({}), state={}, budget=SimpleNamespace(link_lookup=None), checkpoint=SimpleNamespace(
        outcomes={"list": {"required": True, "itemized": plan}}))
    assert PreferredLinks(turn, {"selected_tool_names": ["browser_read_pages"]}).start() is None
    plan["fields"] = [FIELD]
    assert PreferredLinks(turn, {"selected_tool_names": []}).start() is None
    assert PreferredLinks(turn, {"selected_tool_names": ["browser_read_pages"],
                                 "public_source_scope": "supplied_only"}).start() is None


def test_no_lookup_starts_when_every_tool_needs_approval(monkeypatch):
    from nullion import tools
    from nullion.policy import SentinelPolicy

    turn = SimpleNamespace(results=[], registry=Registry({}), state={}, budget=SimpleNamespace(link_lookup=None), checkpoint=SimpleNamespace(
        outcomes={"list": {"required": True, "itemized": {"fields": [FIELD]}}}))
    monkeypatch.setattr(tools, "_load_sentinel_policy", lambda: SentinelPolicy.from_values(mode="ask_all"))
    assert PreferredLinks(turn, {"selected_tool_names": ["browser_read_pages"]}).start() is None


def test_all_drafts_of_one_answer_share_one_search_and_one_wait(monkeypatch):
    """A slow search never holds back the answer again for every draft."""
    titles = {"光の庭": "光の庭 | 予告編 (2026)"}
    _, registry, turn = lookup(monkeypatch, titles, ("光の庭",), dated=False)
    record, reads = turn.budget.link_lookup, len(registry.reads)
    assert record.finished == {("光の庭", FIELD["id"])}
    fields = (ResearchItemField("公開日", "fact", "2026-12-04", source_day=date(2026, 12, 4)),
              ResearchItemField("予告編", "source_link", None, link_authority="publisher"))
    plan = turn.checkpoint.outcomes["list"]["itemized"]

    def draft(name):
        items = [_VerifiedResearchItem(ResearchItem(name, "https://guide.test/", fields, ""), "list", {},
                                       _FieldReview.assess(plan, fields, None), ("r", "/documents/0", ()))]
        preferred = PreferredLinks(turn, {"selected_tool_names": ["browser_read_pages"]}).start()
        preferred.attach(items)
        return items[0].presentation.fields[1].value, preferred.settled

    again, settled = draft("光の庭")
    assert again and len(registry.reads) == reads and {(title, field) for _, title, field in settled} == {("光の庭", FIELD["id"])}
    # A read that ended after its own draft stopped waiting still reaches the next one.
    record.waited = link_lookup.LATE_SECONDS
    assert draft("光の庭") == (again, settled)
    record.waited = link_lookup.LATE_SECONDS
    started = time.monotonic()
    late, settled = draft("海の声")
    # Its lookup did not finish, so the normal search still owns this link.
    assert late is None and settled == set() and time.monotonic() - started < 1


OWN = "https://clips.com/find?q="
RIGHT, WRONG = "光の庭 | 予告編 (2026)", "光の庭 | 予告編 | 別の配信"


class TwoSearches(Registry):
    """The site's own search and a search engine, each with its own results, time and failures."""

    def __init__(self, own, engine, pages, delays):
        super().__init__({})
        self.own, self.engine, self.shown_pages, self.delays = own, engine, pages, delays

    def invoke(self, invocation):
        urls = [page["url"] for page in invocation.arguments["pages"]]
        self.reads.append(urls)
        kind = "own" if urls[0].startswith(OWN) and urls[0] not in self.shown_pages else "engine" if "engine" in urls[0] else "page"
        time.sleep(self.delays.get(kind, 0))
        pages, documents = [], []
        for url in urls:
            links = {"own": self.own, "engine": self.engine, "page": ()}[kind]
            ok = url in self.shown_pages if kind == "page" else links is not None
            pages.append({"status": "completed" if ok else "failed", "read_kind": "text", "requested_url": url, "page_url": url})
            if ok:
                title = self.shown_pages[url] if kind == "page" else parse_qs(urlsplit(url).query)["q"][0] + " - Search"
                documents.append({"url": url, "status": "completed", "document_title": title, "publisher_collection": kind == "engine",
                                  "links": [{"url": target, "text": text, "heading_link": entry, "listing_content_link": kind == "engine"}
                                            for target, text, entry in links if "光の庭" in title]})
        return ToolResult(invocation.invocation_id, invocation.tool_name, "completed" if documents else "failed", {
            "result_kind": "browser_page_collection", "pages": pages, "documents": documents})


def both(monkeypatch, own, engine, pages, *, names=("光の庭",), dated=True, delays={}):
    registry = TwoSearches(own, engine, pages, delays)
    monkeypatch.setitem(FIELD, "link_search", OWN + "{searchTerms}")
    monkeypatch.setitem(globals(), "Registry", lambda *args: registry)
    started = time.monotonic()
    items, *_ = lookup(monkeypatch, {}, names, dated=dated)
    return [item.presentation.fields[1].value for item in items], time.monotonic() - started


GOOD, OTHER = "https://clips.com/1", "https://clips.com/2"


@pytest.mark.parametrize("dated", [True, False])
@pytest.mark.parametrize("own,engine,pages,expected", [
    # The engine refuses or finds nothing, and the site itself has the page.
    ([(GOOD, RIGHT, True)], None, {GOOD: RIGHT}, GOOD), ([(GOOD, RIGHT, True)], [], {GOOD: RIGHT}, GOOD),
    # The site's own search adds nothing: it fails, finds nothing, finds another page, or one that does not open.
    (None, [(GOOD, RIGHT, True)], {GOOD: RIGHT}, GOOD), ([], [(GOOD, RIGHT, True)], {GOOD: RIGHT}, GOOD),
    ([(OTHER, "光の庭 予告編", True)], [(GOOD, RIGHT, True)], {GOOD: RIGHT, OTHER: WRONG}, GOOD),
    ([("https://clips.com/3", RIGHT[:-3] + "...", True)], [(GOOD, RIGHT, True)], {GOOD: RIGHT}, GOOD),
    # A heading on the site itself already shows the whole title, so that page is not opened.
    ([(OTHER, RIGHT, True)], None, {}, OTHER),
    # A suggested search, a menu link or another site is never the page.
    ([(OWN + "x", RIGHT, True)], None, {OWN + "x": RIGHT}, None), ([(GOOD, RIGHT, False)], None, {GOOD: RIGHT}, None),
    ([(OWN.replace("clips", "www.clips") + "x", RIGHT, True)], None, {OWN.replace("clips", "www.clips") + "x": RIGHT}, None),
    ([("https://clips.com/find/?q=x", RIGHT, True)], None, {"https://clips.com/find/?q=x": RIGHT}, None),
    ([("https://[clips.com/1", RIGHT, True)], [(GOOD, RIGHT, True)], {GOOD: RIGHT}, GOOD),
    ([("https://evil.test/1", RIGHT, True)], None, {"https://evil.test/1": RIGHT}, None), (None, None, {}, None),
])
def test_the_sites_own_search_adds_a_link_and_never_costs_one(monkeypatch, own, engine, pages, expected, dated):
    assert both(monkeypatch, own, engine, pages, dated=dated)[0] == [expected]


@pytest.mark.parametrize("dated", [True, False])
@pytest.mark.parametrize("slow", ["own", "engine"])
def test_a_slow_search_never_holds_back_the_other(monkeypatch, dated, slow):
    for limit in ("FINISH_SECONDS", "LATE_SECONDS"):
        monkeypatch.setattr(link_lookup, limit, .7)
    links = [(GOOD, RIGHT, True)]
    # The other name has no page anywhere, so the lookup goes on until its limit.
    values, _ = both(monkeypatch, links, links, {GOOD: RIGHT}, names=("光の庭", "山"), dated=dated, delays={slow: 2})
    assert values == [GOOD, None]


@pytest.mark.parametrize("dated", [True, False])
@pytest.mark.parametrize("slow", ["own", "engine"])
def test_the_two_searches_do_not_take_turns_in_the_real_reader(monkeypatch, dated, slow):
    from nullion.plugins.browser_plugin import browser_reads, browser_tools

    class Backend:
        BACKEND_NAME = "cdp"

    policy = SimpleNamespace(is_allowed=lambda url: True, check_url=lambda *args, **kwargs: None)
    tools = browser_tools.BrowserTools(Backend(), SimpleNamespace(), policy)
    load, sessions = TwoSearches.invoke, set()

    def pages(owner, invocation):
        # Only loading the pages is simulated. The reader and its session lock are real.
        sessions.add(owner._session_id(invocation))
        return load(registry[0], invocation)

    registry = []
    monkeypatch.setattr(browser_reads, "read_pages", pages)
    monkeypatch.setattr(TwoSearches, "invoke", lambda self, invocation: (
        registry.append(self), tools.browser_read_pages(invocation))[1])
    for limit in ("FINISH_SECONDS", "LATE_SECONDS"):
        monkeypatch.setattr(link_lookup, limit, .7)
    links = [(GOOD, RIGHT, True)]
    assert both(monkeypatch, links, links, {GOOD: RIGHT}, dated=dated, delays={slow: 2})[0] == [GOOD]
    # The site can settle the link before the engine's search has even started.
    assert len(sessions) > 1 or slow == "engine"


SERVICES = [{"name": "Prime Video", "quote": "amazon prime"}, {"name": "Netflix", "quote": "netflix"}]
# Titles that a video site's own search really showed for these films on 25 December 2026, in its order.
REAL = {
    "In a Holidaze": ["In a Holidaze | Official Trailer | Netflix", "In a Holidaze (2026) Trailer"],
    "A Dog's Perfect Christmas": ["A Dog’s Perfect Christmas | Official Trailer | Netflix",
                                  "A DOG’S PERFECT CHRISTMAS Trailer (2026) Dennis Quaid"],
    "The Man with the Bag": ["The Man with the Bag - Official Trailer | Prime Video",
                             "THE MAN WITH THE BAG Official Trailer (2026) Arnold Schwarzenegger"],
    "Ray Gunn": ["Ray Gunn | 7 Minute Sneak Peek | Netflix", "Ray Gunn | Official Trailer | Netflix"],
    # The official title also names two actors. Nothing here says so, and a wrong link is worse than none.
    "Guarding Stars": ["Guarding Stars | Leighton Meester & Jared Padalecki | Official Trailer | Netflix",
                       "How to Protect a Star | Official Trailer 1 Dubbed | Netflix #guardingstars"],
}


class OwnSite(Registry):
    """The site's own search with real titles. A slow name only holds back itself."""

    def __init__(self, slow=()):
        super().__init__({})
        self.slow = slow

    def invoke(self, invocation):
        urls = [page["url"] for page in invocation.arguments["pages"]]
        self.reads.append(urls)
        documents = []
        for url in urls:
            words = parse_qs(urlsplit(url).query).get("find", [""])[0]
            if any(name in words for name in self.slow):
                time.sleep(4)
            name = next((name for name in REAL if name in words), None)
            documents.append({"url": url, "status": "completed", "document_title": words, "links": [] if name is None else [
                {"url": f"https://clips.com/{name}/{n}", "text": text, "heading_link": True} for n, text in enumerate(REAL[name])]})
        return ToolResult(invocation.invocation_id, invocation.tool_name, "completed", {
            "result_kind": "browser_page_collection", "documents": documents,
            "pages": [{"status": "completed", "read_kind": "text", "requested_url": url, "page_url": url} for url in urls]})


def picks(monkeypatch, names, *, listed=True, services=SERVICES, slow=(), records=1):
    """Look up picks that were found on a service's page, with no service field and no year of their own."""
    monkeypatch.setenv("NULLION_BROWSER_SEARCH_ENGINES", "https://engine.example/search?q={searchTerms}")
    clip = {**FIELD, "link_word": "trailer", "link_qualifier": "official", "link_search": "https://clips.com/results?find={searchTerms}"}
    plan = {"allow_alternative_items": True, "minimum": 1, "named_sources": services,
            "fields": [{"id": "why", "label": "Warum", "kind": "fact", "required": True}, clip]}
    guide = "https://www.aboutamazon.com/news/december"
    receipt = ToolResult("r", "browser_read_pages", "completed", {"documents": [
        {"url": guide, "document_title": "What’s new on Prime Video in December 2026"}]})
    registry = OwnSite(slow)
    turn = SimpleNamespace(checkpoint=SimpleNamespace(outcomes={"list": {"required": True, "status": "pending", "itemized": plan}},
                                                      discovered_sources={}), results=[receipt], registry=registry,
                           state={"principal_id": "web:fixture"}, iterations=1,
                           budget=SimpleNamespace(link_lookup=None, source_completed=lambda result: True))
    fields = (ResearchItemField("Warum", "fact", "Neu seit 2026, und sehr lustig."), ResearchItemField("Clip", "source_link", None, link_authority="publisher"))
    items = [_VerifiedResearchItem(ResearchItem(
        name, guide if name == "The Man with the Bag" else "https://www.netflix.com/tudum", fields, "",
        listed_url=None if name == "The Man with the Bag" or not listed else "https://www.netflix.com/title/1"), "list", {},
        _FieldReview.assess(plan, fields, None), ("r", f"/documents/{n % records}", ())) for name in names for n in range(2 if records > 1 else 1)]
    links = PreferredLinks(turn, {"selected_tool_names": ["browser_read_pages"]}).start()
    links.attach(items)
    return {item.presentation.title: item.presentation.fields[1].value for item in items}, registry


@pytest.mark.parametrize("listed", [True, False])
def test_every_pick_gets_its_link_from_the_sites_own_results_without_opening_it(monkeypatch, listed):
    found, registry = picks(monkeypatch, list(REAL), listed=listed)
    assert found == {"In a Holidaze": "https://clips.com/In a Holidaze/0",
                     "A Dog's Perfect Christmas": "https://clips.com/A Dog's Perfect Christmas/0",
                     "The Man with the Bag": "https://clips.com/The Man with the Bag/0",
                     "Ray Gunn": "https://clips.com/Ray Gunn/1", "Guarding Stars": None}
    assert not any(url.startswith("https://clips.com/") and "results?" not in url for urls in registry.reads for url in urls)


def test_a_slow_search_for_one_pick_leaves_the_others_their_links(monkeypatch):
    for limit in ("FINISH_SECONDS", "LATE_SECONDS"):
        monkeypatch.setattr(link_lookup, limit, 2.5)  # Long enough for the others on a busy computer.
    found, _ = picks(monkeypatch, ["In a Holidaze", "Ray Gunn", "The Man with the Bag"], slow=("Ray Gunn",))
    assert found["Ray Gunn"] is None and found["In a Holidaze"] and found["The Man with the Bag"]


@pytest.mark.parametrize("label,quote,links,expected", [
    ("Clips recipe video", "Add a Clips recipe video to every dish.", ["https://example.org/a", "https://www.clips.com/c/1"], ("clips.com", "video", "recipe")),
    ("Handbuch Manualdepot", "Bei Geräten immer das Handbuch von Manualdepot.", ["https://de.manualdepot.net/x"], ("manualdepot.net", "Handbuch", None)),
    ("Opening Hours page", "Always link the opening hours page.", ["https://clips.com/1"], None),
    ("Clips video", "Add a video.", ["https://clips.com/1"], None),  # The user did not name that site.
    ("Clips", "Add Clips.", ["https://clips.com/1"], None),
])
def test_an_address_that_was_seen_settles_which_site_a_wish_names(label, quote, links, expected):
    from nullion.research_item_review import link_target_on

    found = link_target_on({"label": label, "lookup_request_excerpt": quote}, links)
    assert (found and (found["link_site"], found["link_word"], found.get("link_qualifier"))) == expected


@pytest.mark.parametrize("seen", [True, False])
@pytest.mark.parametrize("name,title,expected", [
    ("Linsensuppe", "Linsensuppe | Video", ("https://clips.com/0", True)),
    ("Linsensuppe", "Linsensuppe | Video (1998)", (None, False)),
    ("Bohrer X200", "Bohrer X200 Pro | Video", (None, False)),
    ("Bohrer X200", "Bohrer X200 | Video (2026)", ("https://clips.com/0", False)),
])
def test_a_wish_without_an_address_is_looked_up_on_the_site_it_names(monkeypatch, seen, name, title, expected):
    wish = {**FIELD, "label": "Clips Video", "lookup_request_excerpt": "Immer ein Clips Video dazu."}
    del wish["link_site"], wish["link_word"]
    monkeypatch.setitem(globals(), "FIELD", wish)
    if seen:
        monkeypatch.setattr(link_lookup, "_seen_addresses", lambda results: ("https://clips.com/about",))
    items, registry, _ = lookup(monkeypatch, {name: title}, [name], dated=False)
    field = items[0].presentation.fields[1]
    assert (field.value, field.named_alike) == expected
    if seen:
        assert "site%3Aclips.com" in registry.reads[0][0]


@pytest.mark.parametrize("found", [True, False])
def test_an_ordinary_word_that_is_also_a_site_takes_no_right_link_away(monkeypatch, found):
    """"Menu" can be a word or a site. The writer's own links stay until a page there fits one of the items."""
    from nullion.agent_turn.discovery import _preferred_item_details

    wish = {**FIELD, "label": "Menu Karte", "lookup_request_excerpt": "Immer die Menu Karte dazu."}
    del wish["link_site"], wish["link_word"]
    monkeypatch.setitem(globals(), "FIELD", wish)
    monkeypatch.setattr(link_lookup, "_seen_addresses", lambda results: ("https://menu.com/about",))
    own, settled, attach = "https://haus-nord.test/karte", [], PreferredLinks.attach
    monkeypatch.setattr(PreferredLinks, "attach", lambda self, items: (attach(self, items), settled.append(self.settled))[0])
    page = "https://menu.com/0"
    invoke = Registry.invoke

    def elsewhere(self, invocation):
        result = invoke(self, invocation)
        return ToolResult(result.invocation_id, result.tool_name, result.status, json.loads(
            json.dumps(result.output).replace("https://clips.com/", "https://menu.com/")))

    monkeypatch.setattr(Registry, "invoke", elsewhere)
    items, *_ = lookup(monkeypatch, {"Haus Nord": "Haus Nord | Karte (2026)" if found else "Etwas anderes"}, ["Haus Nord"],
                       dated=False, known=own)
    assert items[0].presentation.fields[1].value == (page if found else own)
    empty, *_ = lookup(monkeypatch, {"Haus Nord": "Etwas anderes"}, ["Haus Nord"], dated=False)
    # Without a page that fits, nothing is settled, so the normal search still looks for the link.
    plan = {"allow_alternative_items": False, "fields": [WINDOW, wish]}
    assert not settled[-1]
    assert [field["id"] for _, field in _preferred_item_details(
        [SimpleNamespace(eligible=True, outcome_id="list", identity=empty[0].identity, presentation=empty[0].presentation,
                         field_status=lambda plan: SimpleNamespace(missing_fields=(wish,)))],
        {"list": {"required": True, "status": "pending", "itemized": plan}}, (), looked_up=settled[-1])] == ["clip"]


def test_names_are_looked_up_while_the_list_is_written():
    names = []
    reader = link_lookup.WrittenNames("form", names.append)
    text = json.dumps({"headline": "Zwei", "items": [{"name": 'Tür "7"', "facts": [{"text": "a"}]}, {"name": "光の庭", "facts": []}]})
    for piece in (text[at:at + 5] for at in range(0, len(text), 5)):
        reader.feed("form", piece)
        reader.feed("other", piece)
    assert names == ['Tür "7"', "光の庭"]


def test_a_title_that_says_more_than_the_name_needs_something_to_compare(monkeypatch):
    # One names a service and one a year. Neither is known of this pick.
    found, registry = picks(monkeypatch, ["In a Holidaze"], services=[])
    assert found == {"In a Holidaze": None} and registry.reads


@pytest.mark.parametrize("title", ["光の庭 | 予告編 (20...", "光の庭 | 予告編 | 2026…"])
def test_a_cut_title_in_the_sites_results_is_opened_first(monkeypatch, title):
    assert both(monkeypatch, [(GOOD, title, True)], None, {GOOD: WRONG})[0] == [None]


@given(st.sampled_from(["Garten", "光の庭", "حديقة", "Tür 7"]), st.text(alphabet="abcxyzäé ", min_size=1, max_size=12).filter(str.strip))
def test_an_unexplained_word_never_passes_as_the_items_page(name, extra):
    field = {**FIELD, "link_word": "予告編"}
    work = Work(name, frozenset({"Netflix"}), frozenset())
    assert link_matches(work, field, f"{name} | 予告編 | Netflix", "https://clips.com/1")
    assert not link_matches(work, field, f"{name} | {extra} | 予告編 | Netflix", "https://clips.com/1")


def test_the_wanted_sites_own_name_proves_nothing():
    work = Work("Garten", frozenset({"Clips", "clips"}), frozenset())
    assert not link_matches(work, FIELD, RIGHT.replace("光の庭", "Garten").replace("配信館", "Clips"), GOOD)


@pytest.mark.parametrize("url", ["https://clips.com/go?to=https://bad.example", "https://clips.com/go?to=https%3A%2F%2Fbad.example",
                                 "http://clips.com/1", "https://clips.com:8443/1", "https://me@clips.com/1"])
def test_an_address_that_can_lead_elsewhere_is_opened_first(url):
    assert not link_lookup._plain_address(url) and link_lookup._plain_address("https://clips.com/watch?v=1&pp=a%3D%3D")


def test_two_picks_with_one_name_need_the_year(monkeypatch):
    assert picks(monkeypatch, ["Ray Gunn"], records=2)[0] == {"Ray Gunn": None}


def test_one_record_in_two_lists_keeps_its_link(monkeypatch):
    assert picks(monkeypatch, ["Ray Gunn", "Ray Gunn"])[0] == {"Ray Gunn": "https://clips.com/Ray Gunn/1"}


def test_other_answers_never_fill_the_browser(monkeypatch):
    """With every place taken, the lookup gives up at its limit and gives back nothing it did not take."""
    from threading import BoundedSemaphore
    for limit in ("FINISH_SECONDS", "LATE_SECONDS"):
        monkeypatch.setattr(link_lookup, limit, .3)
    places = BoundedSemaphore(1)
    monkeypatch.setattr(link_lookup, "_OWN_SEARCH_PLACES", places)
    places.acquire()
    assert picks(monkeypatch, ["Ray Gunn"])[0] == {"Ray Gunn": None}
    places.release()
    monkeypatch.setattr(link_lookup, "LATE_SECONDS", 5)
    monkeypatch.setattr(link_lookup, "FINISH_SECONDS", 5)
    assert all(link for name, link in picks(monkeypatch, list(REAL))[0].items() if name != "Guarding Stars")
    assert places.acquire(timeout=2)
