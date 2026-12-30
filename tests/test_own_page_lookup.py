"""An entry that only a search engine's list showed gets its own page, looked up by name beside the writer."""
from types import SimpleNamespace
from urllib.parse import parse_qs, urlsplit

import pytest

from nullion.agent_turn.own_page_lookup import OwnPages, wanted
from nullion.research_item_review import _FieldReview, _VerifiedResearchItem
from nullion.research_presentation import ResearchItem, ResearchItemField, render_research_items
from nullion.tools import ToolResult, ToolSideEffectClass

LIST = "https://first.test/search?q=x"
KINDS = ["Teehaus in Nordstadt", "北町の茶館"]


def receipt(pages, documents):
    return ToolResult("r", "browser_read_pages", "completed", {
        "result_kind": "browser_page_collection", "pages": pages, "documents": documents})


def refused(reason="search_check"):
    return receipt([{"status": "completed", "requested_url": LIST, "page_url": LIST},
                    {"status": "failed", "requested_url": "https://first.test/goto?u=1", "failure_reason": reason}],
                   [{"url": LIST, "document_title": "x - Search", "text": "Haus Perle 1123\n夜の茶館 1308"}])


class Reader:
    """Answers a search with one result, and that result with the page the test gives it."""

    def __init__(self, pages):
        self.pages, self.searches, self.opened = pages, [], []

    def get_spec(self, name):
        return SimpleNamespace(name=name, side_effect_class=ToolSideEffectClass.READ, requires_approval=False,
                               independent_batch=("pages", "independent_pages"))

    def invoke(self, invocation):
        pages, documents = [], []
        for url in (page["url"] for page in invocation.arguments["pages"]):
            pages.append({"status": "completed", "read_kind": "text", "requested_url": url, "page_url": url})
            if query := parse_qs(urlsplit(url).query).get("q"):
                self.searches.append(url)
                documents.append({"url": url, "status": "completed", "publisher_collection": True, "document_title": f"{query[0]} - Search",
                                  "links": [{"url": f"https://{at}.example/", "text": name, "listing_content_link": True}
                                            for at, name in enumerate(self.pages) if name in query[0]]})
            else:
                self.opened.append(url)
                name = list(self.pages)[int(urlsplit(url).hostname.split(".")[0])]
                title, text = self.pages[name]
                documents.append({"url": url, "status": "completed", "document_title": title, "text": text, "links": []})
        return ToolResult(invocation.invocation_id, invocation.tool_name, "completed", {
            "result_kind": "browser_page_collection", "pages": pages, "documents": documents})


def looked_up(monkeypatch, pages, entries, *, kind=KINDS[0], results=None, memory=None, source=LIST):
    monkeypatch.setenv("NULLION_BROWSER_SEARCH_ENGINES", "https://first.test/search?q={searchTerms} https://second.test/search?q={searchTerms}")
    from nullion.plugins.browser_plugin import browser_config

    browser_config.note_search_refusal(LIST)
    plan = {"allow_alternative_items": True, "minimum": 1, "fields": [
        {"id": "a", "label": "Adresse", "kind": "fact", "required": True},
        {"id": "k", "label": kind, "kind": "fact", "required": False, "requested_kind": True}]}
    reader = Reader(pages)
    turn = SimpleNamespace(
        checkpoint=SimpleNamespace(outcomes={"list": {"required": True, "status": "pending", "itemized": plan}}, discovered_sources={}),
        results=[refused()] if results is None else results, registry=reader, iterations=1, budget=SimpleNamespace(link_lookup=None),
        state={"principal_id": "web:fixture", "messages": [{"role": "user", "content": [{"type": "text", "text": kind}]}],
               "tool_flow_context": {"known_user_context": memory}})
    items = []
    for name, address in entries.items():
        fields = (ResearchItemField("Adresse", "fact", address, source_url=source), ResearchItemField(kind, "fact", None, requested_kind=True))
        items.append(_VerifiedResearchItem(ResearchItem(name, source, fields, ""), "list", {},
                                           _FieldReview.assess(plan, fields, None), ("r", "/documents/0", ())))
    lookup = OwnPages(turn, {"selected_tool_names": ["browser_read_pages"]}).start()
    if lookup:
        for name in entries:
            lookup.add_name(name)
        lookup.attach(items)
    return items, reader, turn


@pytest.mark.parametrize("kind", KINDS)
def test_each_entry_gets_the_page_that_carries_its_name_and_a_detail(monkeypatch, kind):
    pages = {"Haus Perle": ("Haus Perle | Tee", "1123 Alte Post"), "夜の茶館": ("夜の茶館", "1308 US-9")}
    items, reader, turn = looked_up(monkeypatch, pages, {"Haus Perle": "1123 Alte Poststr", "夜の茶館": "1308 US-9"}, kind=kind)
    assert [item.presentation.listed_url for item in items] == ["https://0.example/", "https://1.example/"]
    # The next engine is asked for the name with the kind of thing. The one that asked for a check is left alone.
    assert len(reader.searches) == 2 and all(url.startswith("https://second.test/") for url in reader.searches)
    assert all(kind in parse_qs(urlsplit(url).query)["q"][0] for url in reader.searches)
    said = render_research_items(tuple(item.presentation for item in items))
    assert "first.test" not in said and "Only seen in search results" not in said and said.count("example") >= 2
    assert set(turn.checkpoint.discovered_sources["preferred_links"]) == {"https://0.example/", "https://1.example/"}


@pytest.mark.parametrize("page", [("Haus Perle", "77 Anderswo"), ("Tee in der Nähe", "Haus Perle 1123"), ("Haus Perlenstrand", "1123")])
def test_a_page_about_something_else_is_no_link(monkeypatch, page):
    items, *_ = looked_up(monkeypatch, {"Haus Perle": page}, {"Haus Perle": "1123 Alte Post"})
    assert items[0].presentation.listed_url is None
    assert "Only seen in search results" in render_research_items((items[0].presentation,))


def test_the_year_alone_does_not_tell_two_pages_apart(monkeypatch):
    items, *_ = looked_up(monkeypatch, {"Haus Perle": ("Haus Perle", "© 2026")}, {"Haus Perle": "30.12.2026"})
    assert items[0].presentation.listed_url is None


def test_nothing_starts_without_a_stopped_engine_or_for_an_entry_with_a_page(monkeypatch):
    pages, entry = {"Haus Perle": ("Haus Perle", "1123")}, {"Haus Perle": "1123 Alte Post"}
    _, reader, turn = looked_up(monkeypatch, pages, entry, results=[refused("source_timeout")])
    assert not wanted(turn) and not reader.searches
    read = receipt([{"status": "completed", "requested_url": "https://perle.test/", "page_url": "https://perle.test/"}],
                   [{"url": "https://perle.test/", "document_title": "Haus Perle", "text": "1123"}])
    items, reader, _ = looked_up(monkeypatch, pages, entry, results=[refused(), read], source="https://perle.test/")
    assert not reader.searches and items[0].presentation.listed_url is None


def test_at_most_three_names_are_searched(monkeypatch):
    names = {f"Haus {name}": f"{number} Post" for number, name in enumerate(("Perle", "Ähre", "星", "Mond", "Tal"), 1120)}
    _, reader, _ = looked_up(monkeypatch, {name: (name, address) for name, address in names.items()}, names)
    assert len(reader.searches) == 3


def test_a_saved_number_never_leaves_with_a_name(monkeypatch):
    _, reader, _ = looked_up(monkeypatch, {"Haus 5551234567": ("Haus 5551234567", "1123")}, {"Haus 5551234567": "1123 Post"},
                             memory="Telefon 5551234567")
    assert not reader.searches
