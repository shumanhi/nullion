"""Which goals of an earlier question a follow-up still requires. The plan of the new message decides, by ID."""
import pytest

from nullion.tools import ToolRegistry, ToolResult


def goal(name, kind="fact"):
    return {"id": name, "kind": kind, "description": f"質問 {name}"}


@pytest.mark.parametrize("plans,required", [
    ([["C"]], {"C"}),
    ([["A"]], {"A"}),
    ([["A", "C"]], {"A", "C"}),
    ([["A"], ["C"]], {"A", "C"}),
    ([["C"], ["B"]], {"B", "C"}),
    ([["A", "B"]], {"A", "B"}),
    ([[]], {"A", "B"}),
    ([[], ["C"]], {"C"}),
])
def test_the_new_plan_names_what_is_still_asked(plans, required):
    from nullion.workflow_recovery import checkpoint_for_state

    context = {"required_outcomes": [goal("A"), goal("B"), goal("file", "artifact"), goal("send", "action")]}
    checkpoint = checkpoint_for_state({"tool_flow_context": {"selected_request_context": context}, "principal_id": "u",
        "conversation_id": "web:a", "cleanup_scope": "fresh", "user_message": "そして？", "tool_registry": ToolRegistry()})
    results, metadata = [], {}
    for number, names in enumerate(plans):
        results.append(ToolResult(f"plan-{number}", "request_tool_scope", "completed", {}))
        metadata[f"plan-{number}"] = {"arguments": {"required_outcomes": [goal(name) for name in names]} if names else {}}
        checkpoint.observe(results, metadata, ToolRegistry(), carried=("A", "B", "file", "send"))
    # Open files and actions stay required, whatever the new question is.
    assert {name for name, row in checkpoint.outcomes.items() if row["required"]} == required | {"file", "send"}
    # The other goals stay as context.
    assert {"A", "B"} <= set(checkpoint.outcomes)


def observed(*plans):
    """Two open goals of an earlier question, one of them a list, and the plans of the new message."""
    from nullion.request_outcomes import apply_scope
    from nullion.workflow_recovery import checkpoint_for_state

    listed = apply_scope({}, {"required_outcomes": [{**goal("tables"), "itemized": {"minimum": 1, "allow_alternative_items": True, "fields": [
        {"id": "ou", "label": "住所", "kind": "fact", "required": True}]}}, goal("A")]}, [])
    checkpoint = checkpoint_for_state({"tool_flow_context": {"selected_request_context": {"required_outcomes": [
        {"id": name, **{key: value for key, value in row.items() if key not in {"status", "evidence"}}} for name, row in listed.items()]}},
        "principal_id": "u", "conversation_id": "web:a", "cleanup_scope": "fresh", "user_message": "そして？", "tool_registry": ToolRegistry()})
    results, metadata = [], {}
    for number, rows in enumerate(plans):
        results.append(ToolResult(f"plan-{number}", "request_tool_scope", "completed", {}))
        metadata[f"plan-{number}"] = {"arguments": rows if isinstance(rows, dict) else {"required_outcomes": rows}}
        checkpoint.observe(results, metadata, ToolRegistry(), carried=("tables", "A"))
    return {name for name, row in checkpoint.outcomes.items() if row["required"]}, results


def test_an_old_id_for_a_new_question_does_not_bring_the_old_goal_back():
    # The planner names the ID of what is still asked, so its new words count. The checks of the list stay.
    other = {"id": "tables", "kind": "fact", "description": "テラスは暖かい？"}
    required, results = observed([other])
    assert "outcome_validation_errors" not in results[0].output and required == {"tables"}
    row, = (row for row in results[0].output["request_outcomes"]["outcomes"] if row["id"] == "tables")
    assert row["description"] == other["description"] and row["itemized"]["fields"][0]["id"] == "ou"
    # After another goal was planned, an old ID with other words is refused and stays aside.
    assert observed([goal("C"), other])[0] >= {"C"}
    assert observed([goal("C")], [other])[0] == {"C"}


@pytest.mark.parametrize("again", [{}, {"required": True}])
def test_a_goal_that_was_set_aside_can_be_asked_for_again(again):
    required, results = observed([goal("C")], [{**goal("A"), **again}])
    assert required == {"C", "A"} and "outcome_validation_errors" not in results[1].output
    # The same ID for something else is refused, and the old goal stays aside.
    assert observed([goal("C")], [{"id": "tables", "kind": "fact", "description": "別の質問"}])[0] == {"C"}


def test_a_status_report_about_an_old_goal_is_no_question():
    assert observed({"required_outcomes": [goal("C")], "outcome_updates": [{"id": "A", "status": "pending"}]})[0] == {"C"}


def listing(name, description, label, **extra):
    return {"id": name, "kind": "fact", "description": description, "itemized": {"minimum": 2, "allow_alternative_items": True,
        "fields": [{"id": "ou", "label": label, "kind": "fact", "required": True}]}, **extra}


def follow(*plans, day=None, **stored):
    """The open list of an earlier message, and the plans of the message that narrows it."""
    from nullion.workflow_recovery import checkpoint_for_state

    earlier = listing("soirees", "Cinq soirées", "Lieu")
    earlier["itemized"].update(stored)
    if day:
        earlier["itemized"]["fields"].append(when(day))
    context = {"required_outcomes": [earlier, goal("send", "action")], "original_request": "Cinq soirées sur Eventbrite et chez Dice"}
    checkpoint = checkpoint_for_state({"tool_flow_context": {"selected_request_context": context}, "principal_id": "u",
        "conversation_id": "web:a", "cleanup_scope": "fresh", "user_message": "1", "tool_registry": ToolRegistry()})
    results, metadata = [], {}
    for number, rows in enumerate(plans):
        results.append(ToolResult(f"plan-{number}", "request_tool_scope", "completed", {}))
        metadata[f"plan-{number}"] = {"arguments": {"required_outcomes": rows}}
        checkpoint.observe(results, metadata, ToolRegistry(), carried=("soirees", "send"))
    return checkpoint.outcomes, results


def test_a_new_message_can_narrow_the_open_list_under_its_own_id():
    outcomes, results = follow([listing("soirees", "Soirées gratuites", "Prix")])
    assert "outcome_validation_errors" not in results[0].output
    row = outcomes["soirees"]
    assert (row["description"], row["required"], row["status"]) == ("Soirées gratuites", True, "pending")
    assert [field["label"] for field in row["itemized"]["fields"]] == ["Prix"]
    assert outcomes["send"]["required"] and outcomes["send"]["description"] == "質問 send"


def test_more_items_than_a_list_holds_become_one_table_that_keeps_the_day():
    longer = listing("soirees", "Une table sous 150 euros", "Prix")
    del longer["itemized"]["minimum"]
    longer["itemized"].update(requested_count={"count": 50, "quote": "50"}, named_sources=[])
    outcomes, results = follow([longer], day=DAY, named_sources=[
        {"quote": "Eventbrite", "name": "Eventbrite"}, {"quote": "chez Dice", "name": "Dice"}])
    assert "outcome_validation_errors" not in results[0].output
    assert "itemized" not in outcomes["soirees"] and outcomes["soirees"]["required"]
    for words in ("Une table", "(50, ", "Prix", DAY["start"], "Eventbrite", "Dice"):
        assert words in outcomes["soirees"]["description"]


@pytest.mark.parametrize("changed", [
    listing("soirees", "Autre", "Prix", required=False),
    {"id": "send", "kind": "action", "description": "Envoyer ailleurs"},
])
def test_a_new_message_never_drops_checks_or_changes_an_action(changed):
    before, _ = follow([])
    after, results = follow([changed])
    assert results[0].output["outcome_validation_errors"][0]["id"] == changed["id"] and after == before


def test_a_later_plan_of_the_same_message_cannot_change_the_goal_again():
    first = listing("soirees", "Soirées gratuites", "Prix")
    once, _ = follow([first])
    twice, results = follow([first], [listing("soirees", "Une seule", "Nom")])
    assert "outcome_validation_errors" in results[1].output and once == twice


DAY = {"start": "2026-12-26", "end": "2026-12-26", "match": "schedule", "timezone": "America/New_York"}


def when(day, name="wann"):
    return {"id": name, "label": "Heure", "kind": "fact", "event": "schedule", "date_window": day, "required": True, "qualifies_item": True}


def narrowed(old, new):
    from nullion.workflow_recovery import WorkflowCheckpoint

    plan = {"required_outcomes": [{"id": "soirees", "itemized": new}]}
    kept, lost, _ = WorkflowCheckpoint._keep_unmentioned_limits(
        "soirees", {"itemized": old}, {"itemized": {"minimum": 3, **{k: v for k, v in new.items() if k != "requested_count"}}}, plan)
    return kept["itemized"], lost


def test_a_narrowed_list_keeps_the_day_the_number_the_sources_and_the_format():
    place, price = ({"id": name, "label": name, "kind": "fact", "required": True} for name in ("ou", "prix"))
    old = {"minimum": 10, "named_sources": ["Eventbrite"], "exact_format_excerpt": "en tableau", "fields": [
        when(DAY), {**place, "qualifies_item": True}]}
    row, lost = narrowed(old, {"fields": [price]})
    assert row["fields"] == [price, when(DAY)] and lost == 1
    assert (row["minimum"], row["named_sources"], row["exact_format_excerpt"]) == (10, ["Eventbrite"], "en tableau")
    # A time without a day does not take the day away.
    assert narrowed(old, {"fields": [{**place, "id": "wann"}, price]})[0]["fields"] == [when(DAY), price]


def test_what_the_new_form_says_itself_wins():
    old = {"minimum": 10, "named_sources": ["Eventbrite"], "fields": [when(DAY)]}
    other = when({**DAY, "start": "2026-12-27", "end": "2026-12-27"}, "demain")
    row, lost = narrowed(old, {"minimum": 4, "named_sources": ["Dice"], "fields": [other]})
    assert (row["minimum"], row["named_sources"], row["fields"], lost) == (4, ["Dice"], [other], 1)
    assert narrowed(old, {"requested_count": {"count": 3, "quote": "3"}, "fields": [other]})[0]["minimum"] == 3


@pytest.mark.parametrize("extra", [{"allow_alternative_items": False}, {"item_sources": ["https://a.test/"]},
                                   {"requested_subjects": [{"name": "Perle", "evidence_name": "Perle"}]}])
def test_items_that_the_person_named_are_no_list_to_narrow(extra):
    from nullion.workflow_recovery import WorkflowCheckpoint

    def strict(outcomes, scope):
        if "soirees" in outcomes:
            raise ValueError("redefined")

    row = listing("soirees", "Cinq", "Lieu")
    checkpoint = WorkflowCheckpoint.__new__(WorkflowCheckpoint)
    checkpoint.outcomes = {"soirees": {**row, "status": "pending", "evidence": []}}
    plan = {"required_outcomes": [listing("soirees", "Autre", "Prix")]}
    assert checkpoint._changed_carried_goals(("soirees",), plan, strict)
    checkpoint.outcomes["soirees"]["itemized"] = {**row["itemized"], **extra}
    assert not checkpoint._changed_carried_goals(("soirees",), plan, strict)


def test_a_form_that_needs_repair_leaves_the_earlier_list_open():
    before, _ = follow([])
    broken = listing("soirees", "Autre", "Prix")
    broken["itemized"]["fields"].append({"id": "x"})
    after, results = follow([broken])
    assert after == before and "outcome_validation_errors" in results[0].output


def test_the_same_narrowed_plan_can_be_sent_again_without_naming_the_day():
    plan = [listing("soirees", "Soirées gratuites", "Prix")]
    once, _ = follow(plan, day=DAY)
    twice, results = follow(plan, plan, day=DAY)
    assert not any("outcome_validation_errors" in result.output for result in results), results[-1].output
    assert once == twice and set(twice) == {"soirees", "send"}
    assert [field["id"] for field in twice["soirees"]["itemized"]["fields"] if field.get("date_window")] == ["wann"]
    # Another list under the same ID is still refused, also without a day.
    other, results = follow(plan, [listing("soirees", "Soirées gratuites", "Nom")], day=DAY)
    assert "outcome_validation_errors" in results[1].output and other == once


def test_a_new_day_replaces_the_earlier_one_through_a_whole_plan():
    plan = listing("soirees", "Soirées de demain", "Prix")
    plan["itemized"]["fields"].append(when({**DAY, "start": "2026-12-27", "end": "2026-12-27"}, "demain"))
    outcomes, results = follow([plan], [plan], day=DAY)
    assert not any("outcome_validation_errors" in result.output for result in results)
    assert [field["date_window"]["start"] for field in outcomes["soirees"]["itemized"]["fields"] if field.get("date_window")] == ["2026-12-27"]


def test_the_record_shows_how_many_conditions_a_narrowed_list_lost(monkeypatch):
    from types import SimpleNamespace

    from nullion import latency_tracing
    from nullion.agent_turn.telemetry import _record_agent_tool_timing
    from nullion.tools import ToolInvocation

    monkeypatch.setattr(latency_tracing, "keeps_detailed_records", lambda: True)
    events = []
    result = ToolResult("plan", "request_tool_scope", "completed", {},
                        response_requirements={"_outcome_field_decisions": {"narrowed_list_conditions_gone": 2, "Eventbrite": 1}})
    _record_agent_tool_timing(SimpleNamespace(add_conversation_event=events.append), conversation_id="web:a", iteration=1,
        invocation=ToolInvocation("plan", "request_tool_scope", "u", {}), result=result, duration_ms=1.0, artifact_count=0)
    assert events[0]["outcome_field_decisions"] == {"narrowed_list_conditions_gone": 2}


def test_new_words_for_an_open_list_count_and_keep_its_checks():
    before, _ = follow([], day=DAY)
    plan = [{"id": "soirees", "kind": "fact", "description": "Soirées moins chères"}]
    once, results = follow(plan, day=DAY)
    assert "outcome_validation_errors" not in results[0].output
    assert once["soirees"] == {**before["soirees"], "description": "Soirées moins chères"}
    twice, results = follow(plan, plan, day=DAY)
    assert twice == once and "outcome_validation_errors" not in results[1].output
    # Within the message the words then stay as they are.
    assert "outcome_validation_errors" in follow(plan, [{**plan[0], "description": "Autre"}], day=DAY)[1][1].output


def test_a_day_that_was_only_taken_over_can_be_corrected_once():
    tomorrow = {**DAY, "start": "2026-12-27", "end": "2026-12-27"}
    words = {"id": "soirees", "kind": "fact", "description": "Soirées de demain"}
    dated = listing("soirees", "Soirées de demain", "Prix")
    dated["itemized"]["fields"].append(when(tomorrow, "demain"))
    outcomes, results = follow([words], [dated], day=DAY)
    assert not any("outcome_validation_errors" in result.output for result in results), results[-1].output
    days = [field["date_window"]["start"] for field in outcomes["soirees"]["itemized"]["fields"] if field.get("date_window")]
    assert days == ["2026-12-27"]
    # From then on the day stays.
    later = listing("soirees", "Soirées de demain", "Prix")
    later["itemized"]["fields"].append(when({**DAY, "start": "2026-12-28", "end": "2026-12-28"}, "demain"))
    again, results = follow([words], [dated], [later], day=DAY)
    assert again == outcomes and "outcome_validation_errors" in results[2].output
