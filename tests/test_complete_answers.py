"""An answer is complete only when it covers the request, and a listing's link is shown as unopened."""
from types import SimpleNamespace

import pytest
from hypothesis import given, settings, strategies as st

from nullion.request_outcomes import (
    _mark_unsourced_outcomes,
    _merge_reviewed_items,
    _requested_detail_fields,
    _take_planner_checks,
    register_excerpt_reference,
    register_field_reference,
    research_outcomes_supported,
)
from nullion.research_item_review import _FieldReview, _open_picks, _VerifiedResearchItem, reviewed_selection
from nullion.research_presentation import ResearchItem, ResearchItemField, render_research_items
from nullion.tools import ToolResult

LISTING = "https://venue.test/events"


def listed_item(name, *, url="https://venue.test/e/1", opened=(), source=LISTING):
    document = {"url": source, "atomic_text_capture": True, "document_title": "日程", "text": f"{name}\n別の催し",
                "links": [{"url": url, "text": name}, {"url": "https://venue.test/e/2", "text": "別の催し"}]}
    documents = [document, *({"url": page, "atomic_text_capture": True, "document_title": "x", "text": "x"} for page in opened)]
    read = ToolResult("r", "browser_read_pages", "completed", {
        "result_kind": "browser_page_collection", "documents": documents,
        "pages": [{"status": "completed", "read_kind": "text", "page_url": row["url"], "requested_url": row["url"]}
                  for row in documents]})
    store = PublicationEvidence()
    title = register_field_reference(read, "/documents/0/links/0/text", name, publication=store)
    proof = register_excerpt_reference(read, "/documents/0/text", 0, document["text"], publication=store)
    store.admit([title, proof])
    plan = {"x": {"itemized": {"fields": [
        {"id": "link", "kind": "source_link", "label": "頁", "link_authority": "item_page"}]}}}
    row = {"outcome": "x", "title": {"evidence_ref": title}, "fields": [
        {"id": "link", "publication_status": "supported", "evidence": {"evidence_ref": proof, "quote": name}}]}
    item, = _project_itemized_research([row], plan, {"r": read}, publication=store)
    return item.presentation


@settings(max_examples=30, deadline=None)
@given(st.sampled_from(["展示一", "Taller abierto", "مقهى الفن"]), st.booleans())
def test_a_listed_link_is_shown_and_marked_until_it_is_opened(name, opened):
    target = "https://venue.test/e/1"
    item = listed_item(name, opened=[target] if opened else [])
    text = render_research_items((item,))
    assert target in text and "https://venue.test/e/2" not in text
    assert ("(not opened)" in text) is not opened


@pytest.mark.parametrize("url", [f"{LISTING}#one", "https://www.google.com/search?q=event"])
def test_the_listing_itself_and_search_pages_are_never_the_items_link(url):
    item = listed_item("展示一", url=url)
    assert item.fields[0].value is None
    assert "#one" not in render_research_items((item,))


def outcomes_plans(outcomes):
    return {key: row["itemized"] for key, row in outcomes.items()}


def outcome(**extra):
    return {"kind": "fact", "required": True, "status": "verified", **extra}


@settings(max_examples=50, deadline=None)
@given(st.sets(st.sampled_from("abcd")), st.sets(st.sampled_from("abcd")), st.sets(st.sampled_from("abcd")))
def test_a_lost_citation_marks_only_the_outcome_that_used_it(first, second, lost):
    outcomes = {"p": outcome(unsourced_citations=["old"]), "q": outcome()}
    updates = [{"id": key, "evidence": [{"evidence_ref": ref} for ref in refs]} for key, refs in (("p", first), ("q", second))]
    marked = _mark_unsourced_outcomes(outcomes, updates, lost)
    for key, refs in (("p", first), ("q", second)):
        assert set(marked[key].get("unsourced_citations", ())) == lost & refs | lost - first - second
        assert marked[key]["status"] == "verified"


def test_an_answer_with_a_lost_citation_is_not_complete():
    checkpoint = SimpleNamespace(outcomes={"p": outcome(unsourced_citations=["a"])})
    assert not research_outcomes_supported(checkpoint, [], lambda _: True)


@pytest.mark.parametrize("request_text,quote", [
    ("Finde einen Monitor, der zu meinem X9 passt", "zu meinem X9 passt"),
    ("X9と互換性のあるモニターを探して", "X9と互換性のある"),
])
def test_a_request_the_plan_left_out_becomes_a_required_field(request_text, quote):
    details = [{"quote": quote, "field_id": "fit"}]
    field, = _requested_detail_fields(details, [], request_text)
    assert (field["id"], field["role"], field["request_excerpt"]) == ("fit", "requested_fact", quote)
    assert not _requested_detail_fields(details, [{"id": "fit"}], request_text)
    assert not _requested_detail_fields(details, [], "Something else")
    # A field named by its label is the same field.
    assert not _requested_detail_fields(details, [{"id": "f1", "label": "FIT"}], request_text)


@pytest.mark.parametrize("quote", ["el mejor de todos", "一番のおすすめ"])
def test_a_left_out_single_pick_is_not_asked_of_every_item(quote):
    field, = _requested_detail_fields([{"quote": quote, "field_id": "pick", "one_item": True}], [], quote)
    assert field["one_item"] is True


@settings(max_examples=60, deadline=None)
@given(st.lists(st.sets(st.integers(0, 3), max_size=2), min_size=1, max_size=4))
def test_the_newest_submission_owns_the_single_pick(rounds):
    plan = {"allow_alternative_items": True, "minimum": 1, "fields": [
        {"id": "why", "kind": "fact", "label": "内容", "required": True},
        {"id": "best", "kind": "fact", "label": "一番", "required": True, "one_item": True, "presentation": "synthesis"}]}
    outcomes = {"x": {"itemized": plan}}

    def item(n, chosen):
        url = f"https://venue.test/{n}"
        fields = (ResearchItemField("内容", "fact", f"公演{n}"), ResearchItemField("一番", "fact", "理由" if chosen else None))
        return _VerifiedResearchItem(ResearchItem(f"催し{n}", url, fields, ""), "x", {"id": n, "invocation_id": "r"},
                                     _FieldReview.assess(plan, fields, None), ("x", url, ()))

    slots, expected = (), set()
    for picks in rounds:
        slots = _merge_reviewed_items(slots, [item(n, n in picks) for n in range(4)], outcomes)
        expected = picks or expected
        assert {row.title_evidence["id"] for row in slots if "best" in row.review.status.confirmed_fields} == expected
        assert all("why" in row.review.status.confirmed_fields for row in slots) and len(slots) == 4
        assert bool(_open_picks(outcomes_plans(outcomes), slots)) is (len(expected) != 1)


@pytest.mark.parametrize("details", ["bad", [{"quote": 3}], None])
def test_a_malformed_check_never_rejects_the_plan(details):
    row = {"id": "x", "itemized": {"fields": [], "requested_details": details}}
    plans, links, taken, kinds, sources = _take_planner_checks([row])
    assert plans == [{"id": "x", "itemized": {"fields": []}}]
    assert not taken["x"] and not links and not kinds and not sources


@pytest.mark.parametrize("winners,open_pick", [((), True), ((0,), False), ((0, 1), True)])
@pytest.mark.parametrize("required", [True, False])
def test_one_pick_needs_exactly_one_winner(winners, open_pick, required):
    plan = {"fields": [{"id": "best", "label": "一番", "one_item": True, "required": required}]}
    items = [SimpleNamespace(outcome_id="x", eligible=True, requested_subject=("s", n), review=SimpleNamespace(
        status=SimpleNamespace(confirmed_fields=("best",) if n in winners else ()))) for n in range(3)]
    assert bool(_open_picks({"x": plan}, items)) is (open_pick and required)


@settings(max_examples=50, deadline=None)
@given(st.integers(0, 3), st.integers(0, 3), st.integers(1, 3), st.sampled_from(["開始時刻", "Hora", "الوقت"]), st.booleans())
def test_a_filled_list_still_shows_an_item_without_a_proven_time(timed, untimed, minimum, label, repeated):
    plan = {"allow_alternative_items": True, "minimum": minimum, "fields": [
        {"id": "why", "kind": "fact", "label": "内容", "required": True},
        {"id": "when", "kind": "fact", "label": label, "required": True, "qualifies_item": True,
         "date_window": {"start": "2026-12-22", "end": "2026-12-22", "start_time": "18:00", "end_time": "23:00",
                         "timezone": "Asia/Tokyo", "match": "schedule"}}]}

    def item(n, value):
        url = f"https://venue.test/{n}"
        fields = (ResearchItemField("内容", "fact", "公演"), ResearchItemField(label, "fact", value))
        review = _FieldReview.assess(plan, fields, None)
        return _VerifiedResearchItem(ResearchItem(f"催し{n}", url, fields, "", unconfirmed_eligibility=review.status.missing_eligibility),
                                     "x", {"id": n, "invocation_id": "r"}, review, ("x", url, ()))

    items = [item(n, "2026-12-22 19:00" if n < timed else None) for n in range(timed + untimed)]
    if repeated and untimed:
        items.append(items[-1])
    receipts, visible = reviewed_selection(items, {"x": {"itemized": plan}})
    assert [row.presentation.title for row in visible] == [row.presentation.title for row in items]
    # What is shown with a mark never completes the list.
    assert bool(receipts["x"]) is (timed >= minimum)
    text = render_research_items(tuple(row.presentation for row in visible))
    assert (f"**Not confirmed:** {label}" in text) is bool(untimed)


@settings(max_examples=40, deadline=None)
@given(st.integers(1, 30), st.integers(0, 29), st.integers(0, 29), st.booleans(), st.booleans())
def test_named_and_cited_pages_stay_citable_behind_newer_ones(count, named, cited, redirected, batched):
    from nullion.request_outcomes import research_citation_catalog
    from nullion.tools import ToolResult
    from nullion.workflow_recovery import WorkflowCheckpoint

    named, cited = named % count, cited % count
    urls = [f"https://site{n}.test/頁" for n in range(count)]
    asked = "https://short.test/a" if redirected else urls[named]
    size = 5 if batched else 1
    reads = []
    for start in range(0, count, size):
        group = range(start, min(start + size, count))
        reads.append(ToolResult(f"r{start // size}", "browser_read_pages", "completed", {
            "result_kind": "browser_page_collection",
            "documents": [{"url": urls[n], "text": "資料"} for n in group],
            "pages": [{"status": "completed", "read_kind": "text", "page_url": urls[n],
                       "requested_url": asked if n == named else urls[n]} for n in group]}))
    check = WorkflowCheckpoint("run", "chat", "goal")
    check.outcomes = {"x": {"kind": "fact", "required": True, "status": "verified", "description": "x", "evidence": [
        {"invocation_id": f"r{cited // size}", "json_pointer": f"/documents/{cited % size}/text", "value": "資料"}]}}
    kept = [row["url"] for row in research_citation_catalog(check, reads, lambda _: True, request=f"{asked} を読んで").values()]
    assert len(kept) == len(set(kept)) == min(count, 16)
    assert {urls[named], urls[cited]} <= set(kept)
    # The remaining places still go to the newest reads.
    rest = [url for url in kept if url not in (urls[named], urls[cited])]
    batches = [urls.index(url) // size for url in rest]
    assert batches == sorted(batches, reverse=True)
