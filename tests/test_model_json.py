import pytest
from hypothesis import given, strategies as st

from nullion.model_json import parse_model_json


@pytest.mark.parametrize("raw", [
    '{"destino": "会場"}',
    'Resultado\n```json\n{"destino": "会場"}\n```\n完了',
    'Resultado {"destino": "会場"} 完了',
])
def test_complete_model_json_can_be_decoded(raw):
    assert parse_model_json(raw, container=dict) == {"destino": "会場"}


def test_wrapped_json_preserves_nested_values_and_literal_brackets():
    raw = 'Resultado {"destino": "会場", "extra": {"bracket": "}"}} 完了'
    assert parse_model_json(raw, container=dict) == {"destino": "会場", "extra": {"bracket": "}"}}


@pytest.mark.parametrize("raw", [
    '```json\n{"tasks": [{"name": "未完了"}]\n```',
    '```json\n{"action_input": "dos\nlíneas"}\n```',
    '[{"destino": "会場"}]',
    '{"a": 1} {"b": 2}',
])
def test_incomplete_invalid_or_wrong_container_does_not_get_repaired(raw):
    assert parse_model_json(raw, container=dict) is None


def test_planner_can_read_one_complete_payload_followed_by_prose():
    assert parse_model_json('[{"destino": "会場"}] 完了', allow_trailing=True) == [{"destino": "会場"}]


@given(st.sampled_from(["路線", "تأكيد", "Έλεγχος"]), st.integers(0, 3), st.booleans(), st.booleans())
def test_named_and_any_tool_have_one_decision_decoder(name, count, malformed, error):
    from nullion.model_json import structured_tool_call, structured_tool_payload

    call = {"type": "tool_use", "name": name, "input_error": error, "input": [] if malformed else {"id": "a"}}
    response = {"content": [{"type": "text", "text": "無視"}, *[call] * count]}
    if not count:
        assert structured_tool_call(response) is None
        assert structured_tool_payload(response, name) is None
    elif count == 1 and not malformed and not error:
        assert structured_tool_call(response) == (name, {"id": "a"})
        assert structured_tool_payload(response, name) == {"id": "a"}
        with pytest.raises(ValueError):
            structured_tool_payload(response, name + "x")
    else:
        with pytest.raises(ValueError):
            structured_tool_call(response)
        with pytest.raises(ValueError):
            structured_tool_payload(response, name)
