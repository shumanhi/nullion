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
    other = {"id": "tables", "kind": "fact", "description": "テラスは暖かい？"}
    required, results = observed([other])
    assert results[0].output["outcome_validation_errors"][0]["id"] == "tables" and required == {"tables", "A"}
    # The planner sends the same question again under an ID of its own.
    assert observed([other], [{**other, "id": "terrace"}])[0] == {"terrace"}
    assert observed([goal("C"), other])[0] == {"C"}


@pytest.mark.parametrize("again", [{}, {"required": True}])
def test_a_goal_that_was_set_aside_can_be_asked_for_again(again):
    required, results = observed([goal("C")], [{**goal("A"), **again}])
    assert required == {"C", "A"} and "outcome_validation_errors" not in results[1].output
    # The same ID for something else is refused, and the old goal stays aside.
    assert observed([goal("C")], [{"id": "tables", "kind": "fact", "description": "別の質問"}])[0] == {"C"}


def test_a_status_report_about_an_old_goal_is_no_question():
    assert observed({"required_outcomes": [goal("C")], "outcome_updates": [{"id": "A", "status": "pending"}]})[0] == {"C"}
