from copy import deepcopy

from nullion.agent_turn.plan_form import form_without


def test_a_shorter_form_leaves_the_shared_schema_alone():
    tool = {"name": "request_tool_scope", "description": "Plan", "input_schema": {
        "type": "object", "additionalProperties": False, "properties": {"a": {"type": "string"}, "b": {}, "c": {}}}}
    before = deepcopy(tool)
    shorter = form_without(tool, "b", "missing")
    assert list(shorter["input_schema"].pop("properties")) == ["a", "c"]
    assert shorter == {**before, "input_schema": {"type": "object", "additionalProperties": False}} and tool == before


def test_a_form_that_has_none_of_the_fields_is_returned_as_it_is():
    for tool in ({"name": "a"}, {"name": "a", "input_schema": {"properties": {"x": {}}}}):
        assert form_without(tool, "b") is tool
