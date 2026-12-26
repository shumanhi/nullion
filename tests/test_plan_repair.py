"""One detail of a plan that cannot be read never costs its goal, its list or its searches."""
from copy import deepcopy
import logging

import pytest

from nullion.plan_repair import readable_scope, unread_limits_rule
from nullion.workflow_recovery import WorkflowCheckpoint
from test_planned_searches_run import QUERIES, first_pages
from test_search_refusals import clock  # noqa: F401

REQUEST = "Que faire demain soir en ville ?"
NOW = {"accepted_at_utc": "2026-12-25T20:09:17+00:00", "timezone": "America/New_York"}
WINDOW = {"start": "2026-12-26", "end": "2026-12-26", "start_time": "18:00", "end_time": "23:59",
          "timezone": "America/New_York", "match": "schedule"}
GOAL = {"id": "sorties", "kind": "fact", "required": True, "description": "Sorties en ville", "itemized": {
    "allow_alternative_items": True, "requested_count": {"count": 5, "quote": "Que faire"},
    "timing": [{"id": "when", "label": "Quand", "request_excerpt": "demain soir", "event": "schedule", "mode": "window",
                "role": "required_for_inclusion", "precision": "time", "date_window": WINDOW}],
    "answer": {"id": "what", "label": "Quoi", "presentation": "synthesis"},
    "fields": [{"id": "title", "label": "Nom", "role": "requested_fact", "presentation": "item_identity"},
               {"id": "where", "label": "Où", "role": "requested_fact"}],
    "requested_details": [], "requested_kind": [], "named_sources": [], "saved_links": []}}
WRONG = [None, "", [], {}, 0, 7, "7", -1, 3.5, "true", "xyz", "x" * 5000, ["a", {"b": 1}], {"unknown": 1}, [None]]


def observe(goals, *, checkpoint=None, capabilities=("web",), searches=QUERIES, ident="s",
            tools=("browser_read_pages",), request=REQUEST, observed=(), **arguments):
    from nullion.tools import ToolResult

    checkpoint = checkpoint or WorkflowCheckpoint("w", "c", "g")
    result = ToolResult(ident, "request_tool_scope", "completed", {
        "capabilities": list(capabilities), "selected_tool_names": list(tools),
        **({"initial_public_search": list(searches)} if searches else {})})
    checkpoint.observe([result], {ident: {"arguments": {
        "capabilities": list(capabilities), "required_outcomes": deepcopy(goals), **arguments}}}, None,
        user_message=request, request_time_context=NOW, **dict(observed))
    return checkpoint, result


def window(outcomes):
    return next((field["date_window"] for row in outcomes.values() for field in (row.get("itemized") or {}).get("fields", ())
                 if field.get("date_window")), None)


def changed(**values):
    goal = deepcopy(GOAL)
    period = goal["itemized"]["timing"][0]["date_window"]
    for key, value in values.items():
        if value is ...:
            del period[key]
        else:
            period[key] = value
    return goal


@pytest.mark.parametrize("values, expected", [
    ({}, WINDOW),
    ({"start_time": "6:00 PM", "end_time": "11:59 PM"}, WINDOW),
    ({"start_time": "6pm", "end_time": "11.59 p.m."}, WINDOW),
    ({"start_time": "18:00:00", "end_time": "24:00"}, WINDOW),
    ({"start_time": "12:30 AM"}, {**WINDOW, "start_time": "00:30"}),
    ({"start_time": "9:05"}, {**WINDOW, "start_time": "09:05"}),
    ({"start": "2026-12-26T18:00", "end": "2026-12-26T23:59", "start_time": ..., "end_time": ...}, WINDOW),
    # The same moments, written in universal time. The first one is already the next day there.
    ({"start": "2026-12-26T23:00:00Z", "end": "2026-12-27T04:59:00+00:00", "start_time": ..., "end_time": ...}, WINDOW),
    ({"match": "opening hours"}, {**WINDOW, "match": "opening_hours"}),
    ({"end_time": "02:00"}, {**WINDOW, "end": "2026-12-27", "end_time": "02:00"}),
    ({"timezone": None}, WINDOW),
    ({"timezone": "New York"}, WINDOW),
    ({"start": "2026-12-26T00:00:00", "end": "December 26, 2026"}, WINDOW),
    ({"end": ...}, WINDOW),
    ({"note": "x"}, WINDOW),
])
def test_a_period_with_one_meaning_is_corrected(values, expected):
    checkpoint, result = observe([changed(**values)])
    assert window(checkpoint.outcomes) == expected
    assert "outcome_validation_error" not in result.output


@pytest.mark.parametrize("values", [
    {"start_time": "le soir"}, {"end_time": "tard"}, {"start_time": 18, "end_time": 23},
    {"start_time": "25:00"}, {"start_time": "13 PM"}, {"timezone": "Atlantis"},
    # Morning or evening: nothing in the plan says which.
    {"start_time": "6:00", "end_time": "11:00"}])
def test_an_unreadable_time_keeps_the_day_and_the_words(values, caplog):
    with caplog.at_level(logging.WARNING, logger="nullion.plan_repair"):
        checkpoint, _ = observe([changed(**values)])
    assert window(checkpoint.outcomes) == {"start": "2026-12-26", "end": "2026-12-26", "match": "schedule"}
    # The limit is not dropped in silence. The writer has to name it, and the log names the detail alone.
    assert checkpoint.outcomes["sorties"]["unread_limits"] == ["demain soir"]
    assert "demain soir" in unread_limits_rule(checkpoint.outcomes)
    assert "demain soir" in checkpoint.outcomes["sorties"]["description"]
    assert "date_window" in caplog.text and "demain" not in caplog.text


@pytest.mark.parametrize("day", ["4/3/2027", "2026-02-30", "demain", 20261226,
                                 # After the last day: the order can be wrong, or the year.
                                 "2026-12-31",
                                 # Two times for one start, and a midnight that is another day in New York.
                                 "2026-12-26T19:00", "2026-12-26T00:00:00Z"])
def test_a_day_with_two_meanings_or_none_sets_no_period(day):
    checkpoint, _ = observe([changed(start=day)])
    assert checkpoint.outcomes["sorties"]["unread_limits"] == ["demain soir"]
    goal = checkpoint.outcomes["sorties"]
    assert window(checkpoint.outcomes) is None
    assert "demain soir" in goal["description"] and "when" in {field["id"] for field in goal["itemized"]["fields"]}


@pytest.mark.parametrize("excerpt, named, said", [
    (None, "Quand", False), ("seulement gratuit", "seulement gratuit", False), ("en ville", "en ville", False)])
def test_a_lost_limit_is_always_named_and_only_the_persons_words_join_the_goal(excerpt, named, said):
    goal = changed(start_time="le soir")
    goal["itemized"]["timing"][0]["request_excerpt"] = excerpt
    row = observe([goal])[0].outcomes["sorties"]
    assert row["unread_limits"] == [named] and (named in row["description"]) is (named == "en ville")


def test_a_plan_that_was_read_whole_names_no_limit():
    for goal in (GOAL, changed(start_time="6 PM")):
        checkpoint, _ = observe([goal])
        assert "unread_limits" not in checkpoint.outcomes["sorties"] and unread_limits_rule(checkpoint.outcomes) == ""


def test_a_misspelled_condition_still_decides_and_an_unknown_one_is_named():
    goal = deepcopy(GOAL)
    goal["itemized"]["fields"].append({"id": "free", "label": "Gratuit", "role": "required_for_inclusionn"})
    fields = {field["id"]: field for field in observe([goal])[0].outcomes["sorties"]["itemized"]["fields"]}
    assert fields["free"].get("qualifies_item") is True
    goal["itemized"]["fields"][-1]["role"] = "must_have"
    assert observe([goal])[0].outcomes["sorties"]["unread_limits"] == ["Gratuit"]


def test_names_that_do_not_fit_are_reported():
    goal = deepcopy(GOAL)
    names = [f"Lieu {n}" for n in range(14)]
    goal["itemized"]["requested_subjects"] = [{"name": name, "evidence_name": name} for name in names]
    row = observe([goal], request=" ".join(names))[0].outcomes["sorties"]
    assert [subject["name"] for subject in row["itemized"]["requested_subjects"]] == names[:12]
    assert row["unread_limits"] == names[12:]


def places(value, path=()):
    if path:
        yield path
    for key, inner in value.items() if isinstance(value, dict) else enumerate(value) if isinstance(value, list) else ():
        yield from places(inner, (*path, key))


@pytest.mark.parametrize("path", list(places(GOAL)), ids=lambda path: ".".join(map(str, path)))
def test_no_detail_in_any_wrong_form_costs_the_goal_or_a_search(clock, path):
    kind = path == ("kind",)
    for wrong in (*WRONG, ...):
        goal = deepcopy(GOAL)
        *parents, last = path
        inside = goal
        for key in parents:
            inside = inside[key]
        if wrong is not ...:
            inside[last] = deepcopy(wrong)
        elif isinstance(last, str):
            inside[last + "_"] = inside.pop(last)
        checkpoint, result = observe([goal])
        if kind and wrong is not ... and wrong not in (None, "", [], {}):
            # An unknown kind can be something to do. It is refused, with a reason, and never becomes a fact.
            assert not checkpoint.outcomes and result.output["outcome_validation_error"]
            continue
        assert len(checkpoint.outcomes) == 1, (path, wrong, result.output)
        assert len(first_pages(checkpoint.outcomes, request=REQUEST)) == 3, (path, wrong)


@pytest.mark.parametrize("goals", [None, {}, "Sorties", 7, [None], ["a", 1], [], [{**GOAL, "required": False}]])
def test_a_search_plan_always_has_a_goal_to_check(clock, goals):
    checkpoint, result = observe(goals)
    assert [row["required"] for row in checkpoint.outcomes.values()] == [True]
    assert result.output["request_outcomes"]["satisfied"] is False
    assert len(first_pages(checkpoint.outcomes, request=REQUEST)) == 3


def test_a_name_that_is_not_part_of_a_plan_stays_out_of_the_log(caplog):
    goal = changed(start_time="6 PM")
    goal["itemized"]["fields"][1]["Rue Haute 9"] = 1
    with caplog.at_level(logging.WARNING, logger="nullion.plan_repair"):
        _, result = observe([goal])
    notes = result.response_requirements["_plan_repairs"]
    assert "date_window: read" in notes and "unknown part: left out" in notes
    assert "Rue" not in caplog.text and "Rue" not in str(notes)


@pytest.mark.parametrize("kind", ["actions", "Action", "booking", "purchase", "browser_action", "scheduled_job", ["action"], 7])
@pytest.mark.parametrize("tools", [("browser_read_pages",), ("browser_read_pages", "browser_run_task")])
def test_something_to_do_never_becomes_a_fact(kind, tools):
    checkpoint, result = observe([{"id": "table", "kind": kind, "description": "Réserver une table"}], tools=tools)
    assert not checkpoint.outcomes and result.output["outcome_validation_error"]
    assert result.output["request_outcomes"]["satisfied"] is False


@pytest.mark.parametrize("kind, read", [("facts", "fact"), ("source-link", "source_link"), ("Fact", "fact")])
def test_a_kind_that_only_reads_can_be_misspelled(kind, read):
    checkpoint, _ = observe([{"id": "a", "kind": kind, "description": "Sorties"}])
    assert checkpoint.outcomes["a"]["kind"] == read


@pytest.mark.parametrize("kind", ["action", "artifact"])
def test_an_optional_action_stays_optional(kind):
    checkpoint, _ = observe([{**GOAL, "required": False}, {"id": "b", "kind": kind, "description": "Envoyer", "required": False}])
    assert [row["required"] for row in checkpoint.outcomes.values()] == [False, False]


@pytest.mark.parametrize("other", [{"tools": ("browser_read_pages", "browser_run_task")}, {"observed": {"scheduled_producer": True}},
                                   {"observed": {"sourced_report": True}}, {"capabilities": ("web", "connector")}])
def test_only_plain_page_reading_gets_a_goal_of_its_own(other):
    checkpoint, _ = observe([], **other)
    assert not checkpoint.outcomes


def test_a_plan_without_a_goal_is_about_its_searches_not_the_last_message():
    checkpoint, _ = observe([], request="oui")
    assert all(query in checkpoint.outcomes["goal"]["description"] for query in QUERIES)


def test_goals_without_an_id_stay_apart():
    checkpoint, result = observe([{"description": "Sorties"}, {"description": "Métro"}])
    assert [row["description"] for row in checkpoint.outcomes.values()] == ["Sorties", "Métro"]
    assert "outcome_validation_error" not in result.output


def test_two_goals_with_one_id_never_lose_one_in_silence():
    first, second = changed(start_time="6 PM"), {**changed(start_time="6 PM"), "description": "Métro ouvert"}
    checkpoint, result = observe([first, second])
    assert checkpoint.outcomes["sorties"]["description"] == GOAL["description"]
    assert "Use a new ID" in result.output["outcome_validation_error"]


def test_a_wrong_goal_costs_no_other_goal():
    checkpoint, result = observe([{"id": "envoi", "kind": "action", "description": 7}, GOAL,
                                  {**changed(start_time="6 PM"), "id": "autre"}])
    assert list(checkpoint.outcomes) == ["sorties", "autre"]
    # An action is never guessed. The planner hears about it.
    assert [row["id"] for row in result.output["outcome_validation_errors"]] == ["envoi"]


def test_parts_beside_the_list_plan_move_into_it():
    goal = deepcopy(GOAL)
    plan = goal.pop("itemized")
    checkpoint, _ = observe([{**goal, "fields": plan["fields"], "allow_alternative_items": True}])
    itemized = checkpoint.outcomes["sorties"]["itemized"]
    assert itemized["allow_alternative_items"] and [field["id"] for field in itemized["fields"]] == ["title", "where"]


@pytest.mark.parametrize("language, kept", [("fr", "fr"), (None, None), ("f" * 90, None), (7, None)])
def test_the_answer_language_survives_a_correction_and_never_costs_the_plan(clock, language, kept):
    for goal in (GOAL, changed(start_time="6 PM")):
        checkpoint, _ = observe([{**goal, "answer_language": language}])
        assert window(checkpoint.outcomes) == WINDOW
        assert checkpoint.outcomes["sorties"].get("answer_language") == kept
        assert len(first_pages(checkpoint.outcomes, request=REQUEST)) == 3


def test_details_the_compiler_reads_itself_survive_a_correction():
    goal = changed(start_time="6 PM")
    goal["itemized"]["requested_details"] = [{"field_id": "town", "quote": "en ville"}]
    checkpoint, _ = observe([goal])
    assert "town" in {field["id"] for field in checkpoint.outcomes["sorties"]["itemized"]["fields"]}


@pytest.mark.parametrize("change, fields", [
    ({"fields": ["Nom", "Adresse"]}, ["what", "when", "Nom", "Adresse"]),
    ({"fields": {"title": {"label": "Nom"}, "where": {"label": "Où"}}}, ["what", "when", "title", "where"]),
    ({"answer": [GOAL["itemized"]["answer"]]}, ["what", "when", "title", "where"]),
    ({"timing": "demain soir"}, ["what", "demain soir", "title", "where"])])
def test_an_unusual_shape_keeps_its_content(change, fields):
    goal = deepcopy(GOAL)
    goal["itemized"].update(deepcopy(change))
    checkpoint, _ = observe([goal])
    row = checkpoint.outcomes["sorties"]
    assert [field["id"] for field in row["itemized"]["fields"]] == fields
    if "when" not in fields:
        # A time limit without a readable form is still a condition, and nothing confirms it.
        assert "demain soir" in row["description"] and row["unread_times"] == ["demain soir"]
        assert next(field for field in row["itemized"]["fields"] if field["id"] == "demain soir")["qualifies_item"] is True


def test_too_many_fields_are_cut_and_the_list_stays():
    from nullion.request_outcomes import MAX_RESEARCH_FIELDS

    goal = deepcopy(GOAL)
    goal["itemized"]["fields"] += [{"id": f"f{n}", "label": "x", "role": "requested_fact"} for n in range(90)]
    itemized = observe([goal])[0].outcomes["sorties"]["itemized"]
    assert len(itemized["fields"]) == MAX_RESEARCH_FIELDS and itemized["allow_alternative_items"]


def test_an_open_goal_keeps_its_words_and_new_goals_are_added():
    checkpoint, _ = observe([GOAL])
    before = deepcopy(checkpoint.outcomes["sorties"])
    _, result = observe([{**GOAL, "description": "Autre chose"}, {**GOAL, "id": "autre"}], checkpoint=checkpoint, ident="t")
    assert checkpoint.outcomes["sorties"] == before and "autre" in checkpoint.outcomes
    # Other words can mean another goal, so the planner hears that this one was not added.
    assert "Use a new ID" in result.output["outcome_validation_error"]


@pytest.mark.parametrize("change", [{"description": "Envoyer à B"}, {"kind": "fact"}, {"required": False}])
def test_an_open_action_is_never_changed_and_the_refusal_is_reported(change):
    action = {"id": "envoi", "kind": "action", "description": "Envoyer à A", "required": True}
    checkpoint, _ = observe([action], capabilities=("connector",), searches=())
    before = deepcopy(checkpoint.outcomes)
    _, result = observe([{**action, **change}], checkpoint=checkpoint, capabilities=("connector",), searches=(), ident="t")
    assert checkpoint.outcomes == before
    assert "cannot be removed" in result.output["outcome_validation_error"]


@pytest.mark.parametrize("goal", [
    {"id": "a", "kind": "action", "description": "Envoyer", "note": 1}, {"id": "a", "kind": "artifact"},
    {"id": "a", "kind": "actions", "description": "Envoyer"}])
def test_a_plan_that_may_change_something_is_never_guessed_and_never_reads_as_done(goal):
    checkpoint, result = observe([goal], capabilities=("connector",), searches=())
    assert not checkpoint.outcomes and result.output["outcome_validation_error"]
    assert result.output["request_outcomes"]["satisfied"] is False


def test_a_readable_scope_is_untouched_and_a_broken_one_keeps_its_good_parts():
    scope = {"capabilities": ["web"], "initial_public_search": QUERIES, "required_outcomes": [GOAL]}
    assert readable_scope(scope) is scope
    read = readable_scope({"capabilities": "web", "initial_public_search": [*QUERIES, 7, *map(str, range(9))],
                           "tool_names": [None, "browser_read_pages", {}], "tracking_mode": "none",
                           "browser_only": None, "required_outcomes": [GOAL, None]})
    assert read == {"capabilities": ["web"], "initial_public_search": [*QUERIES, "0", "1", "2"],
                    "tool_names": ["browser_read_pages"], "required_outcomes": [GOAL]}
    # Whether the user is asked first is never guessed. An unreadable value is refused as an unknown word is.
    assert readable_scope({"tracking_mode": ["clarify"]}) == {"tracking_mode": "clarify"}
    assert readable_scope({"tracking_mode": {"mode": "clarify"}}) == {"tracking_mode": "unreadable"}
    assert readable_scope({"initial_public_search": "ville"})["initial_public_search"] == ["ville"]


def test_one_address_that_opens_nothing_costs_no_other_page(clock):
    good = "https://www.ville.test/agenda"
    checkpoint, _ = observe([GOAL], searches=())
    for wrong in ("ville/x", "https://127.0.0.1/private"):
        assert first_pages(checkpoint.outcomes, request=REQUEST, searches=None, initial_public_pages=[good, wrong]) == [good]
    more = [f"https://www.ville.test/{n}" for n in range(4)]
    assert first_pages(checkpoint.outcomes, request=REQUEST, searches=None, reads=2, initial_public_pages=more) == more[:2]


@pytest.mark.parametrize("role", ["required_for_exclusion", "not_required_for_inclusion", "not_requested_fact", "must_have"])
def test_another_word_is_never_read_as_the_known_one(role):
    goal = deepcopy(GOAL)
    goal["itemized"]["fields"].append({"id": "paid", "label": "Payant", "role": role})
    row = observe([goal])[0].outcomes["sorties"]
    field = next(field for field in row["itemized"]["fields"] if field["id"] == "paid")
    assert not field.get("qualifies_item") and row["unread_limits"] == ["Payant"]


@pytest.mark.parametrize("kind", ["act", "fac", "factt", "not fact"])
def test_no_spelling_of_a_kind_is_guessed(kind):
    checkpoint, result = observe([{"id": "table", "kind": kind, "description": "Réserver une table"}])
    assert not checkpoint.outcomes and result.output["outcome_validation_error"]


@pytest.mark.parametrize("change", [
    {"start_time": "6 PM", "end": "2026-12-27", "end_time": "12 AM"},
    {"start_time": "6 PM", "end": "2026-12-27", "end_time": "00:00"},
    {"start_time": "6 PM", "end_time": "24:00"}, {"start_time": "6 PM", "end_time": "12 AM"},
    {"start": "2026-12-26T18:00", "end": "2026-12-27T00:00", "start_time": ..., "end_time": ...}])
def test_midnight_ends_the_evening_and_not_the_next_day(change):
    checkpoint, _ = observe([changed(**change)])
    assert window(checkpoint.outcomes) == WINDOW and "unread_limits" not in checkpoint.outcomes["sorties"]


def test_two_midnights_can_mean_one_day_or_two():
    checkpoint, _ = observe([changed(start="2026-12-26T00:00", end="2026-12-27T00:00", start_time=..., end_time=...)])
    assert window(checkpoint.outcomes) is None and checkpoint.outcomes["sorties"]["unread_limits"] == ["demain soir"]


def test_a_night_on_several_days_keeps_the_days_and_the_list():
    checkpoint, _ = observe([changed(end="2026-12-28", start_time="8 PM", end_time="2 AM", time_match="daily")])
    kept = window(checkpoint.outcomes)
    assert (kept["start"], kept["end"]) == ("2026-12-26", "2026-12-28") and "start_time" not in kept
    assert checkpoint.outcomes["sorties"]["unread_times"] == ["when"]


@pytest.mark.parametrize("change, named", [
    ({"itemized": "demain soir, gratuit"}, "demain soir, gratuit"), ({"itemized": 7}, "the details of the list"),
    ({"itemized": [1, 2]}, "the details of the list"), ({"timing": 7}, "time"), ({"timing": {"x": 3}}, "time"),
    ({"timing": [7]}, "time"), ({"timing": [{"label": "Quand", "start": "2026-12-26"}]}, "Quand"),
    ({"timing": [{"label": "Quand", "mode": "window"}]}, "Quand")])
def test_a_part_that_is_left_out_whole_is_still_named(change, named):
    goal = deepcopy(GOAL)
    (goal if "itemized" in change else goal["itemized"]).update(change)
    row = observe([goal])[0].outcomes["sorties"]
    assert row["unread_limits"] == [named] and ("itemized" in change or len(row["unread_times"]) == 1)
    if "itemized" not in change:
        assert row["unread_times"][0] in {field["id"] for field in row["itemized"]["fields"] if field.get("qualifies_item")}


def test_the_same_plan_sent_again_is_no_error():
    checkpoint = observe([changed(start_time="le soir")])[0]
    first = deepcopy(checkpoint.outcomes)
    _, result = observe([changed(start_time="le soir")], checkpoint=checkpoint, ident="again")
    assert checkpoint.outcomes == first and "outcome_validation_error" not in result.output


def test_a_follow_up_keeps_the_limits_that_were_not_checked():
    from nullion.request_outcomes import snapshot, unfinished_event_outcomes
    from nullion.workflow_recovery import checkpoint_for_state
    from nullion.tools import ToolRegistry

    before = observe([changed(start_time="le soir")])[0].outcomes
    rows = unfinished_event_outcomes({"response_fulfilled": False, "tool_results": [
        {"tool_name": "request_tool_scope", "output": {"request_outcomes": snapshot(before)}}]})
    after = checkpoint_for_state({"tool_flow_context": {"selected_request_context": {"required_outcomes": rows}},
        "cleanup_scope": "c", "principal_id": "p", "conversation_id": "x", "user_message": "oui",
        "tool_registry": ToolRegistry()}).outcomes
    assert after["sorties"]["unread_limits"] == ["demain soir"] and after["sorties"]["unread_times"] == ["when"]
    assert "demain soir" in unread_limits_rule(after)


def test_a_long_id_still_marks_its_field():
    goal = changed(start_time="le soir")
    goal["itemized"]["timing"][0]["id"] = "w" * 100
    row = observe([goal])[0].outcomes["sorties"]
    assert row["unread_times"][0] in {field["id"] for field in row["itemized"]["fields"]}


def test_the_holiday_of_a_visit_survives_a_repair():
    from nullion.plan_repair import _window

    asked = {"start": "2026-12-25", "end": "2026-12-25", "match": "opening-hours", "special_day": " Jour  férié "}
    assert _window(asked, {})[0]["special_day"] == "Jour férié"
    assert "special_day" not in _window({**asked, "match": "schedule"}, {})[0] and "special_day" not in _window({**asked, "special_day": 3}, {})[0]


def test_every_plan_says_whether_the_day_is_a_holiday():
    from nullion.plan_repair import _window
    from nullion.request_outcomes import _research_plan_schema

    windows = [timing["properties"]["date_window"] for timing in _research_plan_schema(True)["properties"]["timing"]["items"]["oneOf"]
               if "date_window" in timing["properties"]]
    assert windows and all("special_day" in window["required"] and {"type": "null"} in window["properties"]["special_day"]["anyOf"]
                           for window in windows)
    # A plan without it, or with none, is still read.
    asked = {"start": "2026-12-22", "end": "2026-12-22", "match": "opening_hours"}
    assert _window({**asked, "special_day": None}, {}) == _window(asked, {}) == (asked, True)
