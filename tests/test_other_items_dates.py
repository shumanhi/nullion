"""A sentence that names an item can still give another item's date."""
import pytest

from nullion.request_outcomes import register_excerpt_reference, register_field_reference
from nullion.tools import ToolResult

FILM = "The Long River"
WINDOW = {"start": "2026-11-01", "end": "2026-12-31"}


def publish(line, quote, *, item=FILM, links=()):
    """Cite one sentence of a guide for an item that another opened page identifies."""
    docs = [{"url": "https://films.test/item", "document_title": item, "primary_heading": item,
             "atomic_text_capture": True, "text": item, "links": []},
            {"url": "https://arts.test/story", "document_title": "Autumn guide", "atomic_text_capture": True,
             "text": f"News.\n{line}", "links": [{"text": label, "url": f"https://arts.test/{i}"} for i, label in enumerate(links)],
             "primary_heading": "Autumn guide",
             "headings": [{"level": 1, "text": "Autumn guide"}, {"level": 1, "text": "More to see"}]}]
    read = ToolResult("r", "browser_read_pages", "completed", {
        "result_kind": "browser_page_collection", "documents": docs,
        "pages": [{"status": "completed", "read_kind": "text", "page_url": doc["url"]} for doc in docs]})
    store = PublicationEvidence()
    title = register_field_reference(read, "/documents/0/document_title", item, publication=store)
    proof = register_excerpt_reference(read, "/documents/1/text", len("News.\n"), line, publication=store)
    store.admit([title, proof])
    field = {"id": "v", "kind": "fact", "label": "Date", "required": True, "date_window": WINDOW, "event": "release",
             "qualifies_item": True}
    rows = _project_itemized_research([{"outcome": "x", "title": {"evidence_ref": title}, "fields": [
        {"id": "v", "publication_status": "supported", "statement": f"Opened {quote}.",
         "evidence": {"evidence_ref": proof, "quote": quote}}]}],
        {"x": {"itemized": {"allow_alternative_items": True, "fields": [field]}}}, {"r": read}, publication=store)
    return any(field.value or field.statement for row in rows for field in row.presentation.fields)


@pytest.mark.parametrize("item, line, quote, links", [
    (FILM, "The Long River II opened on Dec 9, 2026.", "Dec 9, 2026", ("The Long River II",)),
    (FILM, "Return to The Long River opened on Dec 9, 2026.", "Dec 9, 2026", ("Return to The Long River",)),
    ("Parasite", "Parasite Returns opened on Dec 9, 2026.", "Dec 9, 2026", ("Parasite Returns",)),
    (FILM, "The Long River review, Dec 9, 2026", "Dec 9, 2026", ("The Long River review",)),
    (FILM, "The director of The Long River releases Red Hill on Dec 9, 2026.", "Dec 9, 2026", ()),
    (FILM, "The Long River — Dec 4, 2026, Red Hill — Dec 9, 2026.", "Dec 9, 2026", ()),
    (FILM, "From The Long River to Red Hill: what opens Dec 9, 2026", "Dec 9, 2026", ()),
    ("長い川", "長い川・赤い丘・2026年12月9日", "2026年12月9日", ()),
    ("長い川", "「長い川」の監督の新作「赤い丘」は2026年12月9日に公開。", "2026年12月9日", ()),
    ("El río largo", "Tras El río largo, La colina roja se estrena el 9 de diciembre de 2026.", "9 de diciembre de 2026", ()),
])
def test_another_items_date_is_refused(item, line, quote, links):
    assert not publish(line, quote, item=item, links=links)


@pytest.mark.parametrize("label, kept", [(FILM, True), ("The Long River II", False), ("The Long River - Part Two", False),
                                         ("Return to The Long River", False)])
def test_an_unopened_link_must_be_the_items_own(label, kept):
    """A guide names the item in its text and links to a page that was never opened."""
    guide = {"url": "https://arts.test/guide", "document_title": "Autumn guide", "atomic_text_capture": True,
             "text": f"{FILM}\n{label}", "links": [{"text": label, "url": "https://films.test/page"}]}
    read = ToolResult("r", "browser_read_pages", "completed", {
        "result_kind": "browser_page_collection", "documents": [guide],
        "pages": [{"status": "completed", "read_kind": "text", "page_url": guide["url"]}]})
    store = PublicationEvidence()
    title = register_excerpt_reference(read, "/documents/0/text", 0, FILM, publication=store)
    link = register_field_reference(read, "/documents/0/links/0/url", "https://films.test/page", publication=store)
    store.admit([title, link])
    rows = _project_itemized_research([{"outcome": "x", "title": {"evidence_ref": title}, "fields": [
        {"id": "l", "publication_status": "supported", "evidence": {"evidence_ref": link}}]}],
        {"x": {"itemized": {"allow_alternative_items": True, "fields": [
            {"id": "l", "kind": "source_link", "label": "Link", "required": False}]}}}, {"r": read}, publication=store)
    shown = [field.value for row in rows for field in row.presentation.fields]
    assert ("https://films.test/page" in shown) is kept
