"""The kind of item the user names is checked per item, in any language and for any kind."""
from types import SimpleNamespace

from hypothesis import given, settings, strategies as st
import pytest

from nullion.llama_research_writer import prepare_research
from nullion.request_outcomes import (
    apply_scope,
    register_excerpt_reference,
    register_field_reference,
    saved_link_decision,
    scope_properties,
    research_answer_definition,
)
from nullion.research_item_review import contradiction_excludes, ranking_coverage, reviewed_gaps
from nullion.tools import ToolResult

ASKS = [("新しい映画を教えて", "映画", "長編映画"), ("Trouve des films récents", "films", "Long métrage"),
        ("Find new cordless drills", "cordless drills", "Cordless drill")]


def plan(request, kinds, outcomes=None, **extra):
    return apply_scope(outcomes or {}, {"required_outcomes": [{"id": "list", "description": "List", "itemized": {
        "allow_alternative_items": True, "timing": [], "answer": {"id": "why", "label": "Why", "presentation": "synthesis"},
        "fields": [], "requested_kind": kinds, **extra}}]}, [], user_message=request)


def kind_field(outcomes):
    return [field for field in outcomes["list"]["itemized"]["fields"] if field.get("requested_kind")]


@pytest.mark.parametrize("request_text,quote,label", ASKS)
def test_a_named_kind_excludes_other_kinds_without_becoming_required(request_text, quote, label):
    kinds = [{"quote": quote, "label": label}]
    outcomes = plan(request_text, kinds)
    field, = kind_field(outcomes)
    itemized = outcomes["list"]["itemized"]
    assert field["label"] == label and not field["required"] and not field.get("qualifies_item")
    assert contradiction_excludes(itemized, field) and field["id"] in inclusion_conditions(itemized)
    # The writer is asked for it on every new item, with or without another condition.
    tool = research_answer_definition(SimpleNamespace(outcomes=outcomes, open_issues={}))
    prepared = prepare_research({"tools": [tool], "system": "", "messages": []}, tool, outcomes=outcomes,
                                candidates={"E1": {"page_title": "x"}})
    assert prepared and "requested_kind" in inclusion_conditions(itemized)
    # A resent plan keeps it, even when it repeats the ID without its marker.
    bare = {"id": "requested_kind", "label": label, "kind": "fact", "role": "optional_if_available"}
    assert kind_field(plan(request_text, [], outcomes, fields=[bare])) == [field]
    # A strict filter on the same words owns the decision alone.
    strict = {"id": "type", "label": "Type", "role": "required_for_inclusion", "request_excerpt": quote}
    assert not kind_field(plan(request_text, kinds, fields=[strict]))
    # A resent plan keeps it, and a detail that repeats the words adds nothing.
    assert kind_field(plan(request_text, [], outcomes)) == [field]
    repeated = plan(request_text, kinds, requested_details=[{"quote": quote, "field_id": "kind"}])
    assert repeated == outcomes


@pytest.mark.parametrize("kinds,extra", [
    ([], {}), ("bad", {}), ([{"quote": "podcasts", "label": "Podcast"}], {}),
    ([{"quote": "films", "label": "Long métrage"}], {"allow_alternative_items": False}),
    ([{"quote": "films", "label": "Long métrage"}], {"fields": [{"id": "type", "label": "Long métrage"}]}),
])
def test_an_ungrounded_or_repeated_kind_adds_nothing(kinds, extra):
    assert not kind_field(plan("Trouve des films récents", kinds, **extra))


def test_the_planner_always_answers_the_kind_question():
    outcomes = scope_properties(validate_update_tokens=False, planner=True)["required_outcomes"]
    itemized = saved_link_decision(outcomes, required=False)["items"]["properties"]["itemized"]
    assert "requested_kind" in itemized["required"] and "requested_kind" in itemized["properties"]


@settings(max_examples=30, deadline=None)
@given(st.sampled_from(ASKS), st.lists(st.sampled_from(["supported", "contradicted", "silent"]), min_size=1, max_size=4))
def test_another_kind_is_left_out_and_an_unstated_one_is_not_confirmed(ask, shown):
    request, quote, label = ask
    outcomes = plan(request, [{"quote": quote, "label": label}])
    outcomes["list"].update(required=True, status="pending")
    names = [f"作品{number}" for number in range(len(shown))]
    pages = [{"url": f"https://list.test/{n}", "document_title": name, "observed_title": name, "links": [],
              "atomic_text_capture": True, "text": f"{name}\nA quiet story {n}.\n{'Stated kind' if state != 'silent' else ''}"}
             for n, (name, state) in enumerate(zip(names, shown, strict=True))]
    read = ToolResult("read", "browser_read_pages", "completed", {"result_kind": "browser_page_collection", "documents": pages,
        "pages": [{"page_url": p["url"], "requested_url": p["url"], "status": "completed", "read_kind": "text"} for p in pages]})
    publication, rows, displayed = PublicationEvidence(), [], []
    for n, (name, state) in enumerate(zip(names, shown, strict=True)):
        body = register_excerpt_reference(read, f"/documents/{n}/text", 0, pages[n]["text"], publication=publication)
        title = register_field_reference(read, f"/documents/{n}/observed_title", name, publication=publication)
        displayed += [body, title]
        fields = [{"id": "why", "statement": f"A quiet story {n}.", "publication_status": "supported",
                   "evidence": {"evidence_ref": body, "quote": f"A quiet story {n}."}}]
        if state != "silent":
            fields.append({"id": "requested_kind", "statement": "Stated kind", "publication_status": state,
                           "evidence": {"evidence_ref": body, "quote": "Stated kind"}})
        rows.append({"outcome": "list", "title": {"evidence_ref": title}, "fields": fields})
    publication.admit(displayed)
    items = _project_itemized_research(rows, outcomes, {"read": read}, publication=publication, diagnostics={})
    state_of = dict(zip(names, shown, strict=True))
    assert len(items) == len(names)
    for item in items:
        assert item.disqualified is (state_of[item.presentation.title] == "contradicted")
        # An unstated kind never hides a pick.
        assert item.disqualified or item.eligible and item.complete
    kept = [item for item in items if not item.disqualified]
    outcomes["list"]["itemized"]["minimum"] = 1
    _, details, partial = reviewed_gaps(kept)
    # The kind is Nullion's own check, not a detail that was asked for.
    assert label not in details and all(row[0] != label for row in partial)


def test_undated_items_are_all_offered_to_a_page_reader():
    field = {"id": "day", "kind": "fact", "label": "公開日", "required": False, "order_by_date": "newest_first"}
    outcomes = {"x": {"itemized": {"allow_alternative_items": True, "minimum": 4, "fields": [field]}}}
    items = [SimpleNamespace(outcome_id="x", complete=True, requested_subject=None, linked_publisher=None, capture_parent=None, presentation=SimpleNamespace(
        title=f"作品{n}", source_url="u", fields=(), starts=()), slot=None, identity=n, record_key=("x", "u", (n,)),
        review=SimpleNamespace(status=SimpleNamespace(dated_fields=(), approximate_fields=()))) for n in range(4)]
    review, = ranking_coverage(items, outcomes)
    assert len(review.targets) == 2 and len(review.undated) == 4
