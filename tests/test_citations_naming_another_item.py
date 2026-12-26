"""A detail is refused when the text cited for it is headed by another item of the same answer."""
from types import SimpleNamespace

import pytest
from hypothesis import given, settings, strategies as st

from nullion.request_outcomes import register_excerpt_reference
from nullion.tools import ToolResult

A, B = "光の庭", "Éclats"


def cites_other(name, others, context, *, quote=None, scope=(), own_scope=(), same=False, page=False, heading=False):
    evidence = SimpleNamespace(name=name, other_names=others, heading_row=None, page_owner=page, page_heading=heading, owner=SimpleNamespace(
        title={"value": name}, scope=own_scope, same_document=lambda metadata: same))
    return ItemEvidence.cites_other_item(evidence, {"context": context, "quote": quote}, {"scope": scope})


@pytest.mark.parametrize("name,others,context,expected", [
    (A, (B,), "Éclats — Ana Ruiz (Canal)", True),
    (A, (B,), "一覧\nÉclats\n¥990", True),
    # The context names this item too, no item, or the other one only in passing.
    (A, (B,), "光の庭\nÉclats — Ana Ruiz", False),
    (A, (B,), "Dec 4, 2026", False),
    (A, (B,), None, False),
    (A, (B,), "Better than Éclats", False),
    # A name inside this item's own name can mean this item, and a longer name is another item.
    ("Éclats: Suite", (B,), "Éclats — Ana Ruiz", False),
    (B, ("Éclats II",), "Éclats II — Ana Ruiz", False),
    (A, (), "Éclats — Ana Ruiz", False),
])
def test_only_a_heading_of_another_item_refuses_a_citation(name, others, context, expected):
    assert cites_other(name, others, context) is expected


def test_an_items_own_page_or_record_is_never_refused_for_its_wording():
    scope = ("section", "r", "/documents/0/section_records/0", "x")
    text = "Éclats — Ana Ruiz"
    assert not cites_other(A, (B,), text, scope=scope, own_scope=scope, same=True, heading=True)
    # One section can describe several items. It belongs to the one its heading names.
    assert cites_other(A, (B,), text, scope=scope, own_scope=scope, same=True)
    row = ("r", "/documents/0/table_text", 9)
    assert not cites_other(A, (B,), text, scope=row, own_scope=row, same=True)
    assert not cites_other(A, (B,), text, same=True, page=True)
    # A name found in a list's text does not own that list, and another page is not the item's own.
    assert cites_other(A, (B,), text, same=True)
    assert cites_other(A, (B,), text, page=True)


def test_a_quoted_name_alone_can_be_the_detail_itself():
    assert not cites_other(A, (B,), None, quote="Éclats")
    assert cites_other(A, (B,), None, quote="Éclats — ¥990")
    assert not cites_other(A, (B,), "光の庭", quote="Éclats — ¥990")


def shown(names, cited):
    """One long page describes every item. Each item cites the passage of the item at ``cited``."""
    url = "https://guide.test/list"
    text = "\n".join(f"{name} — 著者{index}\n説明{index}。" for index, name in enumerate(names))
    read = ToolResult("r", "browser_read_pages", "completed", {
        "result_kind": "browser_page_collection",
        "pages": [{"status": "completed", "requested_url": url, "page_url": url, "read_kind": "text"}],
        "documents": [{"url": url, "document_title": "一覧", "observed_title": "一覧", "text": text, "links": [],
                       "atomic_text_capture": True}]})
    publication = PublicationEvidence()
    page = register_excerpt_reference(read, "/documents/0/text", 0, text, publication=publication)
    publication.admit([page])
    plan = {"r": {"itemized": {"minimum": 1, "allow_alternative_items": True, "fields": [
        {"id": "why", "label": "理由", "kind": "fact", "required": True}]}}}
    items = _project_itemized_research([
        {"outcome": "r", "title": {"evidence_ref": page, "quote": name}, "fields": [
            {"id": "why", "publication_status": "supported", "statement": f"説明{source}。", "evidence": {
                "evidence_ref": page, "quote": f"説明{source}。", "context": f"{names[source]} — 著者{source}"}}]}
        for name, source in zip(names, cited, strict=True)], plan, {"r": read}, publication=publication)
    return {item.presentation.title: item.presentation.fields[0].value for item in items}


@settings(max_examples=40, deadline=None)
@given(st.permutations(range(3)))
def test_facts_never_move_between_items_of_one_page(cited):
    names = ("光の庭", "Éclats", "Нож")
    values = shown(names, cited)
    assert values == {name: f"説明{index}。" if index == source else None
                      for index, (name, source) in enumerate(zip(names, cited, strict=True))}


def test_right_and_swapped_facts_of_one_page():
    assert shown((A, B), (0, 1)) == {A: "説明0。", B: "説明1。"}
    assert shown((A, B), (1, 0)) == {A: None, B: None}


def venue(*, other_outcome, sources=False):
    """An exhibition's own page names its museum, which the same answer also recommends."""
    from nullion.request_outcomes import register_field_reference

    names = ("光の展示", "県立美術館")
    texts = (f"{names[0]}\n会場\n{names[1]}\n入場 ¥900", f"{names[1]}\n毎日開館")
    urls = [f"https://s{index}.test/p" for index in range(2)]
    read = ToolResult("r", "browser_read_pages", "completed", {
        "result_kind": "browser_page_collection",
        "pages": [{"status": "completed", "requested_url": url, "page_url": url, "read_kind": "text"} for url in urls],
        "documents": [{"url": url, "document_title": name, "observed_title": name, "primary_heading": name, "text": text,
                       "links": [], "atomic_text_capture": True} for url, name, text in zip(urls, names, texts, strict=True)]})
    publication = PublicationEvidence()
    titles = [register_field_reference(read, f"/documents/{i}/observed_title", name, publication=publication)
              for i, name in enumerate(names)]
    pages = [register_excerpt_reference(read, f"/documents/{i}/text", 0, text, publication=publication)
             for i, text in enumerate(texts)]
    publication.admit([*titles, *pages])
    plan = {key: {"itemized": {"minimum": 1, "allow_alternative_items": True, "fields": [
        {"id": "x", "label": "会場", "kind": "fact", "required": True}],
        **({"item_sources": [{"title": name, "urls": [url]} for name, url in zip(names, urls, strict=True)]} if sources else {})}}
        for key in ("a", "b")}
    items = _project_itemized_research([
        {"outcome": "a", "title": {"evidence_ref": titles[0]}, "fields": [
            {"id": "x", "publication_status": "supported", "statement": "¥900", "evidence": {
                "evidence_ref": pages[0], "quote": "¥900", "context": f"{names[1]}\n入場 ¥900"}}]},
        {"outcome": "b" if other_outcome else "a", "title": {"evidence_ref": titles[1]}, "fields": []}],
        plan, {"r": read}, publication=publication)
    return next(item.presentation.fields[0].value for item in items if item.presentation.title == names[0])


@pytest.mark.parametrize("other_outcome", [False, True])
@pytest.mark.parametrize("sources", [False, True])
def test_a_price_below_the_venue_on_the_items_own_page_is_kept(other_outcome, sources):
    assert venue(other_outcome=other_outcome, sources=sources) == "¥900"
