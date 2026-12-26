"""A plan that asks for one date twice asks the writer to prove it twice."""

import pytest

from nullion.request_outcomes import _normalize_itemized_fields

WINDOW = {"start": "2026-12-03", "end": "2026-12-24"}


def _period(label, **extra):
    return {"id": "period", "kind": "fact", "required": True, "label": label, "event": "release",
            "date_window": dict(WINDOW), "qualifies_item": True, **extra}


def _plain(label, **extra):
    return {"id": "day", "kind": "fact", "required": True, "label": label, **extra}


def _ids(fields, **options):
    return [field["id"] for field in _normalize_itemized_fields(fields, open_shortlist=True, **options)]


@pytest.mark.parametrize("label", ["Release date", "公開日", "Date de sortie", "تاريخ الإصدار"])
def test_a_field_named_like_the_period_is_asked_for_once(label):
    assert _ids([_period(label), _plain(label)]) == ["period"]
    assert _ids([_plain(label), _period(label, order_by_date="newest_first")]) == ["period"]


@pytest.mark.parametrize("fields", [
    [_period("Release date"), _plain("Streaming date")],
    [_period("Release date"), _plain("Release date", source_labels=["Premiere"])],
    [_period("Release date"), _plain("Release date", applies_to=["Film B"])],
    [_period("Date", event="other"), _plain("Date")],
    [_period("Date", event="occurrence", date_window={**WINDOW, "match": "schedule"}), _plain("Date")],
    [_period("Release date", required=False), _plain("Release date")],
])
def test_a_field_that_can_mean_something_else_stays(fields):
    assert _ids(fields) == ["period", "day"]


def test_a_stored_plan_keeps_its_fields_and_an_update_repeats_the_merge():
    fields = [_period("Release date"), _plain("Release date")]
    stored = {field["id"]: field for field in fields}
    assert _ids(fields, previous=stored) == ["period", "day"]
    assert _ids(fields, previous={"period": stored["period"]}) == ["period"]


@pytest.mark.parametrize("fields, expected", [
    (["day"], ["when"]), (["when", "day"], ["when"]), (["why"], ["why"]), (["unknown"], ["unknown"]),
])
def test_the_first_search_follows_a_merged_field(fields, expected):
    from nullion.agent_turn.destinations import _initial_public_discovery_queries
    from nullion.request_outcomes import align_initial_search, apply_scope

    request = "New films with their release date"
    declared = [{"id": "list", "description": request, "itemized": {
        "minimum": 3, "allow_alternative_items": True,
        "timing": [{"id": "when", "label": "Release date", "event": "release", "mode": "window",
                    "role": "required_for_inclusion", "date_window": WINDOW}],
        "answer": {"id": "why", "label": "Why", "kind": "fact", "presentation": "synthesis"},
        "fields": [{"id": "day", "label": "Release date", "kind": "fact", "role": "requested_fact"}]}}]
    outcomes = apply_scope({}, {"required_outcomes": declared}, [], user_message=request)
    assert "day" not in [field["id"] for field in outcomes["list"]["itemized"]["fields"]]
    search = {"query": "new films", "outcome": "list", "fields": fields}
    aligned = align_initial_search([search], declared, outcomes)
    assert aligned == [{**search, "fields": expected}]
    assert align_initial_search(aligned, declared, outcomes) == aligned
    # The search runs either way. Its fields only decide its place among others.
    assert _initial_public_discovery_queries(aligned, outcomes, request=request) == ["new films"]
    # Other shapes of a search plan pass through untouched.
    assert align_initial_search(["new films", None], declared, outcomes) == ["new films", None]
