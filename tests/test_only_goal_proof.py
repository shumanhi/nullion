"""A simple answer proves its only goal from the one result behind it. No extra model step is needed."""
from types import SimpleNamespace
from zoneinfo import ZoneInfo

import pytest

from nullion.agent_turn.prepare import _without_settled_updates
from nullion.request_outcomes import _prove_only_goal, apply_scope, ground_research_links, satisfied
from nullion.stated_values import stated_fields
from nullion.tools import ToolRegistry, ToolResult, ToolRiskLevel, ToolSideEffectClass, ToolSpec

FORECAST = {"location": {"name": "Köln"}, "source_url": "https://weather.test/v1?days=77", "daily": [
    {"date": "2026-12-26", "high": 44.3, "low": 31.8, "rain": 1}, {"date": "2026-12-27", "high": 48.1, "low": 32.1, "rain": 5}],
    "sunrise": "2026-12-27T07:12"}


@pytest.mark.parametrize("answer, fields", [
    ("Höchstens 48 °C, nachts 32 °C, am 27. 5 % Regen", {"/daily/1/high", "/daily/1/low", "/daily/1/rain", "/daily/1/date"}),
    ("Sunrise is at 7:12 AM", {"/sunrise"}),
    ("48.1° [77](https://weather.test/99)\n\n1. More\n2. Less", None),
    ("It will be 55 degrees", None),
    ("48° at 9 PM", None),
    ("Sunny all day", None),
    ("48°, see https://weather.test/12345", {"/daily/1/high"}),
    ("48F on 12/27", {"/daily/1/high", "/daily/1/date"}),
    ("Sunday, December 27 at 7:12 AM", {"/sunrise"}),
    # Parts of a date are no measurement, and a sign counts.
    ("High 27°", None), ("12 °C", None), ("Wind 27 km/h", None), ("27F", None), ("-48°", None), ("55F and 48°", None),
])
def test_every_stated_number_must_stand_in_the_result(answer, fields):
    found = stated_fields(answer, FORECAST)
    assert (found if found is None else set(found) or None) == fields


def test_a_sign_is_part_of_the_value():
    assert stated_fields("High 5°", {"high": -5.0}) is None
    assert stated_fields("High −5°", {"high": -5.2}) == {"/high": -5.2}
    assert stated_fields("5-7 Uhr", {"from": 5, "to": 7}) == {"/from": 5, "/to": 7}


def test_another_clock_or_free_text_proves_nothing():
    zone = ZoneInfo("America/New_York")
    saved = {"due_at": "2026-12-27T14:00:00+00:00", "due_at_local": "2026-12-27T09:00:00-05:00", "text": "Room 5 at 17:00"}
    assert stated_fields("Dec 27 at 9:00 AM", saved, zone=zone) == {"/due_at_local": saved["due_at_local"]}
    for wrong in ("2:00 PM", "14:00", "17:00", "5 meetings"):
        assert stated_fields(wrong, saved, zone=zone) is None
    assert stated_fields("2:00 PM", saved, zone=ZoneInfo("UTC"))
    # A text repeated word for word is no claim of its own, and a request cannot prove itself that way.
    assert stated_fields("„Room 5 at 17:00“, 9:00 AM", saved, zone=zone).keys() == {"/text", "/due_at_local"}
    assert stated_fields("Room 5 at 17:00", saved, zone=zone, hours=True) is None
    assert stated_fields("Room 5 at 17:00, but no time was readable", saved, zone=zone) == {}
    call = {"text": "call mom at 9", "due_at_local": "2026-12-27T09:00:00-05:00"}
    assert stated_fields("Reminder set: call mom at 9 PM", call, zone=zone) is None
    assert stated_fields("call mom at 9, 9:00 AM", call, zone=zone)


@pytest.mark.parametrize("text, found", [
    ("Quedó para el 4 de marzo de 2031 a las 10:00 AM", True), ("4. März 2031 um 10:00", True),
    ("4 мая 2031", False), ("5 de marzo de 2031 a las 10:00", False), ("4 apples at 10:00", False), ("4 hours at 10:00", False),
])
def test_a_day_before_its_month_is_read_in_any_language(text, found):
    saved = {"due_at_local": "2031-03-04T10:00:00-05:00"}
    assert bool(stated_fields(text, saved, zone=ZoneInfo("America/New_York"))) is found


@pytest.mark.parametrize("text", ["a las 9 de la mañana", "alle 9 di mattina", "à 9 h du matin", "9 de la mañana"])
def test_an_hour_of_the_day_names_no_month(text):
    saved = {"due_at_local": "2026-12-27T09:00:00-05:00"}
    assert stated_fields(text, saved, zone=ZoneInfo("America/New_York"), hours=True)


def test_a_month_with_two_letters_is_still_read():
    assert stated_fields("9 मई 10:00", {"due_at_local": "2031-05-09T10:00:00-04:00"}, zone=ZoneInfo("America/New_York"))
    assert not stated_fields("9 मई 10:00", {"due_at_local": "2031-06-09T10:00:00-04:00"}, zone=ZoneInfo("America/New_York"))


def _state(result, *, text_tool=False, **extra):
    registry = ToolRegistry()
    for name, effect, view in (("forecast", ToolSideEffectClass.READ, lambda row: None),
                               ("page", ToolSideEffectClass.READ, None), ("save", ToolSideEffectClass.WRITE, None)):
        registry.register(ToolSpec(name, name, ToolRiskLevel.LOW, effect, False, 5, read_presentation=view), lambda call: None)
    return {"tool_registry": registry, "tool_results": result if isinstance(result, list) else [result], **extra}


def _proven(kind, state, answer="48 Grad", *, goals=1, **fields):
    rows = [{"id": f"goal{n}", "description": "天気", "kind": kind, **fields} for n in range(goals)]
    checkpoint = SimpleNamespace(outcomes=apply_scope({}, {"required_outcomes": rows}, []), open_issues={}, revision=0)
    _prove_only_goal(state, checkpoint, answer)
    return satisfied(checkpoint.outcomes)


def _read(name="forecast", status="completed", **extra):
    return ToolResult("read-1", name, status, {**FORECAST, **extra})


def _scope(*names):
    return ToolResult("scope-1", "request_tool_scope", "completed", {"selected_tool_names": list(names)})


def test_one_structured_read_proves_the_only_fact():
    assert _proven("fact", _state(_read()))
    assert _proven("fact", _state([_scope("forecast"), _read()]))


@pytest.mark.parametrize("state, options", [
    (_state(_read("page")), {}), (_state(_read(status="failed")), {}), (_state([_read(), _read()]), {}),
    (_state(_read(), response_presentation={"needs_input": True}), {}),
    (_state(_read(), tool_flow_context={"scheduled_task_run": True}), {}),
    (_state([_scope("forecast", "page"), _read()]), {}), (_state(_read(truncated=True)), {}), (_state(_read(has_more=True)), {}),
    (_state(_read(window_complete=False)), {}),
    (_state(_read()), {"goals": 2}), (_state(_read()), {"answer": "55 Grad"}), (_state(_read()), {"answer": ""}),
])
def test_everything_else_keeps_the_models_own_proof(state, options):
    assert not _proven("fact", state, **options)


def _saved(**extra):
    return ToolResult("save-1", "save", "completed", {**extra, "action_receipt": {
        "type": "action_receipt", "action": "scheduled", "object_id": "r-1"}})


def test_a_program_or_a_lookup_before_the_only_action_changes_nothing():
    program = ToolResult("p-1", "code_mode", "completed", {"value": 1})
    assert _proven("fact", _state([_read(), program]))
    assert _proven("action", _state([_read("page"), _saved(), program]), "Gespeichert")
    assert not _proven("action", _state([_saved(), _saved()]), "Gespeichert")
    assert not _proven("action", _state([_read("page", "failed"), _saved()]), "Gespeichert")


def test_a_write_receipt_proves_the_only_action_unless_a_part_is_open():
    assert _proven("action", _state(_saved()), "Gespeichert")
    assert not _proven("action", _state(_saved(not_done=[{"id": "2", "reason": "missing"}])), "Gespeichert")
    assert not _proven("action", _state(_read()), "Gespeichert")
    assert not _proven("action", _state([_scope("save", "page"), _saved()]), "Gespeichert")


@pytest.mark.parametrize("request_text, answer, proven", [
    ("um 9:00", "Gespeichert für 9:00", True), ("um 9:00", "Gespeichert", True), ("später", "Gespeichert", True),
    ("um 9", "Gespeichert für 9:00", True), ("um 9 und 5", "Gespeichert", False),
    ("um 9:00 und 17:00", "Gespeichert", False), ("um 9:00", "Gespeichert für 9:00 und 17:00", False),
])
def test_an_action_must_cover_the_times_of_the_request_and_the_answer(request_text, answer, proven):
    state = _state(_saved(due="2026-12-27T09:00"), user_message=request_text)
    assert _proven("action", state, answer) is proven


def test_a_goal_that_creates_several_jobs_stays_open():
    assert _proven("action", _state(_saved()), "Gespeichert", new_jobs=1)
    assert not _proven("action", _state(_saved()), "Gespeichert", new_jobs=2)


@pytest.mark.parametrize("results, last, offered", [
    ([_saved()], {"type": "tool_result"}, False), ([_saved()], {"type": "text", "text": "Request completion state"}, True),
    ([_saved(), _saved()], {"type": "tool_result"}, True), ([_read("page")], {"type": "tool_result"}, True),
])
def test_goal_updates_are_offered_only_while_a_goal_needs_them(results, last, offered):
    state = _state(results, messages=[{"role": "user", "content": [last]}])
    goals = apply_scope({}, {"required_outcomes": [{"id": "g", "description": "天気", "kind": "action"}]}, [])
    turn = SimpleNamespace(state=state, checkpoint=SimpleNamespace(outcomes=goals, open_issues={}, revision=0))
    scope = {"name": "request_tool_scope", "input_schema": {"properties": {"capabilities": {}, "outcome_updates": {}}}}
    found, other = _without_settled_updates(turn, [scope, {"name": "save"}])
    assert ("outcome_updates" in found["input_schema"]["properties"]) is offered
    assert other == {"name": "save"} and "outcome_updates" in scope["input_schema"]["properties"]


def test_a_link_to_a_mark_that_is_removed_keeps_its_words():
    marked = "[Wetterdienst]([[E0123456789abcdef]]) sagt 5 % [[E0123456789abcdef]]"
    assert ground_research_links(marked, (), lambda _: False) == "Wetterdienst sagt 5 %"
    assert ground_research_links(marked, (), lambda _: False, preserve_citation_markers=True) == marked


@pytest.mark.parametrize("enabled, saved, extra, done", [
    (False, {}, [], True),
    # The plan and the saved job agree, but the request or the answer names another time.
    (False, {"schedule_description": "At 7:00 AM"}, [], False),
    (True, {}, [], False),
    (False, {"schedule": "0 7 * * *"}, [], False),
    (False, {}, [ToolResult("n", "create_cron", "completed", {"id": "c2", "enabled": False})], False),
    (False, {}, [ToolResult("n", "toggle_cron", "failed", {}, "timeout")], False),
    # Looking through the jobs was not needed. Another unused tool can be a part of the request that is missing.
    (False, {}, [_scope("create_cron", "forecast")], False),
    (False, {}, [_scope("create_cron", "list_crons")], True), (False, {}, [_scope("create_cron", "toggle_cron")], False),
])
def test_a_switched_off_job_is_proven_once_by_its_own_receipt(enabled, saved, extra, done):
    from nullion.request_outcomes import only_goal_call, refresh

    registry = ToolRegistry()
    for name, effect in (("create_cron", "WRITE"), ("toggle_cron", "WRITE"), ("list_crons", "READ"), ("forecast", "READ")):
        registry.register(ToolSpec(name, name, ToolRiskLevel.LOW, ToolSideEffectClass[effect], False, 5), lambda call: None)
    fields = {"name": "天気", "schedule": "0 6 * * *", "task": "天気を送る", "enabled": False}
    outcomes = apply_scope({}, {"required_outcomes": [
        {"id": "off", "description": "停止のまま", "kind": "schedule_disabled"},
        {"id": "job", "description": "保存", "kind": "action", "new_jobs": 1, "cron_write": {"fields": fields}}]}, [], registry=registry)
    job = ToolResult("w", "create_cron", "completed", {"id": "c1", **fields, "schedule_description": "At 6:00 AM", "enabled": enabled, **saved, "action_receipt": {
        "type": "action_receipt", "action": "created", "object_type": "cron", "object_id": "c1", "summary": "saved"}})
    results = [job, *extra]
    refresh(outcomes, results, registry=registry)
    assert (outcomes["off"]["status"] == "verified") is (not enabled and all(row.tool_name == "request_tool_scope" for row in extra))
    checkpoint = SimpleNamespace(outcomes=outcomes, open_issues={}, revision=0)
    state = {"tool_results": results, "tool_registry": registry, "user_message": "毎朝6時に天気、停止のまま"}
    _prove_only_goal(state, checkpoint, "保存しました。6:00 です。")
    assert satisfied(checkpoint.outcomes) is done


@pytest.mark.parametrize("text, kept", [
    ("6:00", True), ("um 6:00 AM, 5 Zeilen", True), ("毎日", True), ("7:00", False), ("6:00 und 18:00", False),
])
def test_a_job_text_names_only_the_saved_times(text, kept):
    from nullion.request_outcomes import _keeps_saved_times

    assert _keeps_saved_times(text, {"schedule_description": "At 6:00 AM", "next_run_description": ""}) is kept
