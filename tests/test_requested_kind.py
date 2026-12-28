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


def test_undated_items_are_all_offered_to_a_page_reader():
    field = {"id": "day", "kind": "fact", "label": "公開日", "required": False, "order_by_date": "newest_first"}
    outcomes = {"x": {"itemized": {"allow_alternative_items": True, "minimum": 4, "fields": [field]}}}
    items = [SimpleNamespace(outcome_id="x", complete=True, requested_subject=None, linked_publisher=None, capture_parent=None, presentation=SimpleNamespace(
        title=f"作品{n}", source_url="u", fields=(), starts=()), slot=None, identity=n, record_key=("x", "u", (n,)),
        review=SimpleNamespace(status=SimpleNamespace(dated_fields=(), approximate_fields=()))) for n in range(4)]
    review, = ranking_coverage(items, outcomes)
    assert len(review.targets) == 2 and len(review.undated) == 4
