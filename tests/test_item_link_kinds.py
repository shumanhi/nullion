"""One extra link per item works the same for any kind of item, page, site and language."""
from types import SimpleNamespace
from urllib.parse import parse_qs, urlsplit

import pytest

from nullion.agent_turn.discovery import _preferred_link
from nullion.agent_turn.link_lookup import PreferredLinks, start_lookup
from nullion.request_outcomes import apply_scope
from nullion.research_item_review import _FieldReview, _VerifiedResearchItem
from nullion.research_presentation import ResearchItem, ResearchItemField
from nullion.tools import ToolResult, ToolSideEffectClass


def plan(request, *fields):
    outcomes = apply_scope({}, {"required_outcomes": [{"id": "list", "description": request, "itemized": {
        "allow_alternative_items": True, "timing": [],
        "answer": {"id": "name", "label": "Name", "kind": "fact", "presentation": "item_identity"},
        "fields": [{"id": "about", "label": "About", "kind": "fact", "role": "requested_fact"}, *fields]}}]},
        [], user_message=request)
    return outcomes["list"]


def link(excerpt, **extra):
    return {"id": "extra", "label": "Extra page", "kind": "source_link", "role": "explicitly_requested_link",
            "link_authority": "publisher", "request_excerpt": excerpt, **extra}


class Pages:
    """A search page listing every result, and the pages themselves."""

    def __init__(self, pages):
        self.pages, self.reads = pages, []

    def get_spec(self, name):
        return SimpleNamespace(name=name, side_effect_class=ToolSideEffectClass.READ, requires_approval=False,
                               independent_batch=("pages", "independent_pages"))

    def invoke(self, invocation):
        urls = [page["url"] for page in invocation.arguments["pages"]]
        self.reads.append(urls)
        documents = []
        for url in urls:
            if query := parse_qs(urlsplit(url).query).get("q"):
                documents.append({"url": url, "status": "completed", "document_title": f"{query[0]} - Engine",
                                  "publisher_collection": True, "links": [
                    {"url": found, "listing_content_link": True, "text": title} for found, (title, _) in self.pages.items()]})
            else:
                title, text = self.pages[url]
                documents.append({"url": url, "status": "completed", "document_title": title, "text": text, "links": []})
        return ToolResult(invocation.invocation_id, invocation.tool_name, "completed", {
            "result_kind": "browser_page_collection", "documents": documents, "pages": [
                {"status": "completed", "read_kind": "text", "requested_url": url, "page_url": url} for url in urls]})


def attach(monkeypatch, outcome, name, about, pages):
    monkeypatch.setenv("NULLION_BROWSER_SEARCH_ENGINES", "https://engine.example/search?q={searchTerms}")
    registry = Pages(pages)
    turn = SimpleNamespace(budget=SimpleNamespace(link_lookup=None), checkpoint=SimpleNamespace(outcomes={"list": outcome}, discovered_sources={}), results=[],
                           registry=registry, state={"principal_id": "web:fixture"}, iterations=1)
    values = {"about": about, "name": name}
    fields = tuple(ResearchItemField(field["label"], field["kind"], values.get(field["id"]),
                                     link_authority=field.get("link_authority")) for field in outcome["itemized"]["fields"])
    items = [_VerifiedResearchItem(ResearchItem(name, "https://guide.test/", fields, ""), "list", {},
                                   _FieldReview.assess(outcome["itemized"], fields, None), ("r", "/documents/0", ()))]
    links = PreferredLinks(turn, {"selected_tool_names": ["browser_read_pages"]}).start()
    if links is not None:
        links.attach(items)
    return [(field.value, "marked") if field.named_alike else field.value
            for field in items[0].presentation.fields if field.kind == "source_link"], registry.reads


KINDS = [
    ("Dinner places with a link to their menu on dishes.example.com", "with a link to their menu on dishes.example.com",
     "dishes.example.com", "menu", "Lilia", "Brooklyn", "Lilia | Brooklyn | Menu"),
    ("Headphones, each with a sound.example.com review", "each with a sound.example.com review",
     "sound.example.com", "review", "Aria 5", "Northline Audio", "Aria 5 | Northline Audio | Review"),
    ("新しい小説と books.example.com の試し読みのリンク", "books.example.com の試し読みのリンク",
     "books.example.com", "試し読み", "星の庭", "山田花子", "星の庭 | 山田花子 | 試し読み"),
]


@pytest.mark.parametrize("request_text, excerpt, site, word, name, about, title", KINDS)
def test_the_same_step_finds_any_kind_of_page(monkeypatch, request_text, excerpt, site, word, name, about, title):
    outcome = plan(request_text, link(excerpt, site=site, word=word))
    right = f"https://{site}/a"
    found, reads = attach(monkeypatch, outcome, name, about, {right: (title, "")})
    assert found == [right] and len(reads) == 2
    # A title with only the name can belong to a namesake, so the link gets a mark.
    assert attach(monkeypatch, outcome, name, about, {right: (f"{name} | {word}", about)})[0] == [(right, "marked")]
    # The same page elsewhere, and a page about several items.
    for url, other in ((f"https://other.example.org/{site}", title), (right, f"{title} and 12 others")):
        assert attach(monkeypatch, outcome, name, about, {url: (other, about)})[0] == [None]


@pytest.mark.parametrize("field", [
    None,
    link("with its official page"),
    # A title alone cannot tell two items with one name apart, so a link on no site stays with the normal search.
    link("with its official page", word="page"),
    # A site or word the user never wrote decides nothing.
    link("with its official page", site="books.example.com", word="page"),
])
def test_other_questions_start_no_extra_work(monkeypatch, field):
    outcome = plan("New books with its official page", *([field] if field else []))
    assert not any(row.get("link_site") or row.get("link_word") for row in outcome["itemized"]["fields"])
    found, reads = attach(monkeypatch, outcome, "星の庭", "山田花子", {})
    assert reads == [] and not any(found)


def preference():
    request_text, excerpt, site, word, *_ = KINDS[0]
    return next(field for field in plan(request_text, link(excerpt, site=site, word=word))["itemized"]["fields"]
                if field["kind"] == "source_link")


@pytest.mark.parametrize("looked_up", [True, False])
def test_the_normal_search_looks_only_for_links_nobody_looked_up(looked_up):
    named = {**preference(), "required": False, "lookup_preference": True}
    assert bool(_preferred_link(named, looked_up=looked_up)) is not looked_up
    assert _preferred_link({key: value for key, value in named.items() if key != "link_site"}, looked_up=looked_up)


def start(monkeypatch, *, scope=None, account_read=False, **writer):
    from nullion import request_outcomes

    request_text, excerpt, site, word, *_ = KINDS[0]
    monkeypatch.setenv("NULLION_BROWSER_SEARCH_ENGINES", "https://engine.example/search?q={searchTerms}")
    monkeypatch.setattr(request_outcomes, "research_has_account_reads", lambda *args: account_read)
    turn = SimpleNamespace(
        checkpoint=SimpleNamespace(outcomes={"list": plan(request_text, link(excerpt, site=site, word=word))},
                                   discovered_sources={}),
        results=[], registry=Pages({}), state={"principal_id": "web:fixture"}, iterations=1,
        budget=SimpleNamespace(source_completed=None, link_lookup=None))
    attempt = SimpleNamespace(preferred_links=None)
    start_lookup(SimpleNamespace(
        turn=turn, source=SimpleNamespace(scope=scope or {"selected_tool_names": ["browser_read_pages"]}),
        writer=SimpleNamespace(**{"item_links": True, "sections": None, "required_action": False, **writer})), attempt)
    if attempt.preferred_links is not None:
        attempt.preferred_links.close()
    return attempt.preferred_links is not None


@pytest.mark.parametrize("change", [
    {"item_links": False}, {"sections": {"rows": []}}, {"required_action": True}, {"account_read": True},
    # A broken scope must not reach the answer either.
    {"scope": {"selected_tool_names": 5}},
])
def test_a_lookup_starts_only_where_the_answer_may_search(monkeypatch, change):
    assert start(monkeypatch)
    assert not start(monkeypatch, **change)
