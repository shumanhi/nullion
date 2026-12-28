"""A program sees a tool result under `output`. A path with that extra step still finds the field."""
import pytest
from hypothesis import given, settings, strategies as st

from nullion.request_outcomes import apply_scope, refresh, satisfied
from nullion.retained_work_context import inspect_retained
from nullion.source_json_pointer import captured_pointer, resolve_source_pointer
from nullion.tools import ToolRegistry, ToolResult, ToolRiskLevel, ToolSideEffectClass, ToolSpec


def look(output, *pointers):
    return inspect_retained({"requests": [{"invocation_id": "read-1", "json_pointer": pointer} for pointer in pointers]},
                            [ToolResult("read-1", "browser_read_pages", "completed", output)])


def test_a_saved_page_opens_with_and_without_the_extra_step():
    page = {"documents": [{"url": "https://library.test/new", "text": "Geöffnet bis 21 Uhr."}]}
    found = look(page, "/output/documents/0/text", "/documents/0/text", "/content/documents/0/text")
    assert "request_errors" not in found
    assert [window["content"] for window in found["windows"]] == ["Geöffnet bis 21 Uhr."] * 3
    # Later steps and evidence use the real path.
    assert {window["json_pointer"] for window in found["windows"]} == {"/documents/0/text"}


def test_a_field_named_output_is_never_replaced():
    own = {"output": {"text": "inner"}, "text": "outer"}
    assert look(own, "/output/text")["windows"][0]["content"] == "inner"
    with pytest.raises(ValueError):
        look({"output": {}, "text": "outer"}, "/output/text")
    assert look({"content": {"text": "inner"}, "text": "outer"}, "/content/text")["windows"][0]["content"] == "inner"
    with pytest.raises(ValueError):
        look({"content": {}, "text": "outer"}, "/content/text")


@pytest.mark.parametrize("pointer", ["/output/missing", "/content/missing", "/contents/text", "/output/documents/4/text", "/value/output/text", "/outputs/text"])
def test_an_unknown_field_is_still_refused(pointer):
    with pytest.raises(ValueError):
        look({"documents": [], "text": "outer"}, pointer)


@pytest.mark.parametrize("identity", [["read-1"], {"id": "read-1"}, None])
def test_one_unusable_id_leaves_the_other_lookups_answered(identity):
    found = inspect_retained({"requests": [{"invocation_id": identity, "json_pointer": "/output/text"},
                                           {"invocation_id": "read-1", "json_pointer": "/output/text"}]},
                             [ToolResult("read-1", "browser_read_pages", "completed", {"text": "open"})])
    assert [window["content"] for window in found["windows"]] == ["open"]
    assert [error["request_index"] for error in found["request_errors"]] == [0]


KEYS = st.text(min_size=1, max_size=6)
VALUES = st.recursive(st.integers() | st.text(max_size=5) | st.none(),
                      lambda inner: st.lists(inner, max_size=3) | st.dictionaries(KEYS, inner, max_size=3), max_leaves=8)


@settings(max_examples=60, deadline=None)
@given(st.dictionaries(KEYS, VALUES, max_size=4), st.text(alphabet="/output01~a", max_size=14))
def test_a_path_that_works_keeps_its_meaning(output, tail):
    for pointer in (tail, "/" + tail):
        try:
            value = resolve_source_pointer(output, pointer)
        except (IndexError, KeyError, ValueError):
            continue
        assert captured_pointer(output, pointer) == pointer
        if "output" not in output:
            assert resolve_source_pointer(output, captured_pointer(output, "/output" + pointer)) == value
        if "content" not in output:
            assert resolve_source_pointer(output, captured_pointer(output, "/content" + pointer)) == value


def _saved(status="completed"):
    receipt = {"persisted": True, "action_receipt": {"type": "action_receipt", "action": "send_note"}}
    return ToolResult("save-1", "send_note", status, receipt if status == "completed" else {"reason": "approval_required"})


def _registry():
    registry = ToolRegistry()
    registry.register(ToolSpec("send_note", "Send", ToolRiskLevel.LOW, ToolSideEffectClass.WRITE, False, 5), lambda call: None)
    return registry


def _update(pointer, value, status="verified"):
    return {"outcome_updates": [{"id": "save", "status": status, "evidence": [
        {"invocation_id": "save-1", "json_pointer": pointer, "value": value}]}]}


PLAN = {"required_outcomes": [{"id": "save", "description": "Ladegerät merken", "kind": "action"}]}


def test_a_finished_save_closes_its_goal():
    rows = apply_scope(apply_scope({}, PLAN, []), _update("/output/action_receipt/type", "action_receipt"),
                       [_saved()], registry=_registry())
    assert satisfied(rows)
    assert rows["save"]["evidence"][0]["json_pointer"] == "/action_receipt/type"


def test_a_wrong_value_stays_refused():
    rows = apply_scope({}, PLAN, [])
    with pytest.raises(ValueError):
        apply_scope(rows, _update("/output/persisted", False), [_saved()], registry=_registry())


def test_a_goal_that_waited_for_approval_closes_afterwards():
    rows = apply_scope(apply_scope({}, PLAN, []), _update("/output/action_receipt/type", "action_receipt", "pending"),
                       [_saved("denied")], registry=_registry())
    refresh(rows, [_saved("denied")], registry=_registry())
    assert not satisfied(rows)
    refresh(rows, [_saved()], registry=_registry())
    assert satisfied(rows)


@pytest.mark.parametrize("step", ["", "/output"])
def test_a_part_that_was_left_out_blocks_its_goal(step):
    partly = ToolResult("save-1", "send_note", "completed", {"not_done": [{"id": "second", "reason": "missing"}]})
    rows = apply_scope(apply_scope({}, PLAN, []), _update(step + "/not_done/0/reason", "missing", "blocked"),
                       [partly], registry=_registry())
    assert rows["save"]["status"] == "blocked"
    assert rows["save"]["evidence"][0]["json_pointer"] == "/not_done/0/reason"
