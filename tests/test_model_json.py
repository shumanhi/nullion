import pytest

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
