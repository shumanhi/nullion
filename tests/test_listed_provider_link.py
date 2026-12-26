"""The link that a list shows for an item answers a wish for that link at the service the user named."""
from dataclasses import replace

from hypothesis import given, settings, strategies as st
import pytest

from nullion.request_outcomes import register_excerpt_reference
from nullion.research_item_review import with_listed_provider_link
from nullion.research_presentation import render_research_items
from nullion.tools import ToolResult

LISTING = "https://www.netflix.com/tudum/articles/new"
TARGET = "https://www.netflix.com/title/8173?trackId=1"
TITLES = ["Pride and Prejudice", "海街日記", "L'Été", "Ray Gunn"]


def filled(name, listed, *, field=None, sources=(), **change):
    document = {"url": LISTING, "document_title": "New titles", "observed_title": "New titles",
                "atomic_text_capture": True, "text": f"New titles\n{name}\nA quiet story.", "links": []}
    result = ToolResult("read", "browser_read_pages", "completed", {
        "result_kind": "browser_page_collection", "documents": [document],
        "pages": [{"requested_url": LISTING, "page_url": LISTING, "status": "completed", "read_kind": "text"}]})
    publication = PublicationEvidence()
    text = register_excerpt_reference(result, "/documents/0/text", 0, document["text"], publication=publication)
    publication.admit([text])
    spec = {"id": "watch", "label": "Watch link", "kind": "source_link", "required": False,
            "link_authority": "publisher", "lookup_request_excerpt": "on netflix or amazon prime",
            "lookup_preference": True, **(field or {})}
    plan = {"minimum": 1, "allow_alternative_items": True, "named_sources": list(sources),
            "fields": [{"id": "why", "label": "Why", "kind": "fact", "required": True, "presentation": "synthesis"}, spec]}
    row = {"outcome": "list", "title": {"evidence_ref": text, "quote": name}, "fields": [
        {"id": "why", "statement": "A quiet story.", "publication_status": "supported",
         "evidence": {"evidence_ref": text, "quote": "A quiet story."}}]}
    item, = _project_itemized_research([row], {"list": {"required": True, "status": "pending", "itemized": plan}},
                                       {"read": result}, publication=publication)
    item = replace(item, presentation=replace(item.presentation, listed_url=listed), **change)
    after = with_listed_provider_link(item, plan)
    # Nothing but that one field can change.
    assert (after.identity, after.record_key, after.eligible, after.publishable, after.presentation.listed_url) == (
        item.identity, item.record_key, item.eligible, item.publishable, listed)
    assert after.presentation.fields[0] == item.presentation.fields[0]
    return after


@settings(max_examples=20, deadline=None)
@given(st.sampled_from(TITLES))
def test_the_items_own_listed_link_is_used_and_marked_as_not_opened(name):
    item = filled(name, TARGET)
    assert item.presentation.fields[1].value == TARGET
    shown = render_research_items([item.presentation])
    assert TARGET in shown and "not opened" in shown and "Not confirmed" not in shown


@pytest.mark.parametrize("listed,options", [
    (None, {}), ("https://shop.test/ray-gunn", {}),
    # A trailer has its own site, and a trailer without one was not asked for at this service.
    (TARGET, {"field": {"link_site": "youtube.com", "link_word": "trailer"}}),
    (TARGET, {"field": {"lookup_request_excerpt": "Include a trailer link"},
              "sources": [{"name": "Netflix", "quote": "netflix"}]}),
    (TARGET, {"field": {"link_authority": "item_page"}}), (TARGET, {"field": {"lookup_preference": False}}),
    (TARGET, {"disqualified": True}), (TARGET, {"unverified_discovery_lead": True}),
])
def test_any_other_link_stays_empty(listed, options):
    assert filled("Ray Gunn", listed, **options).presentation.fields[1].value is None


def test_a_service_with_a_two_word_name_is_found_through_its_planned_name():
    target = "https://www.primevideo.com/detail/B0"
    assert filled("Ray Gunn", target).presentation.fields[1].value is None
    sources = [{"name": "Prime Video", "quote": "amazon prime"}]
    assert filled("Ray Gunn", target, sources=sources).presentation.fields[1].value == target
