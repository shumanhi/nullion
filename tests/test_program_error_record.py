"""The timing record says why a program failed, and never what it held."""
import json

import pytest

from nullion.agent_turn.telemetry import _program_error


@pytest.mark.parametrize('code, kind, words, message', [
    ("x['Rechnung von Ana']", 'KeyError', 'KeyError: Rechnung von Ana', None),
    ("raise TypeError('Rechnung von Ana')", 'TypeError', 'TypeError: Rechnung von Ana', None),
    ("assert ok, 'Rechnung von Ana'", 'NameError', 'NameError: Rechnung von Ana', None),
    ("int(text)", 'ValueError', "ValueError: invalid literal for int() with base 10: 'Rechnung'", None),
    ("a.foo", 'AttributeError', "AttributeError: 'str' object has no attribute 'Rechnung'",
     "AttributeError: 'str' object has no attribute […]"),
    ("f'{x:Rechnung}'", 'SyntaxError', "Invalid format specifier 'Rechnung", 'Invalid format specifier '),
    ("f(1,2)", 'TypeError', 'TypeError: f() takes 1 positional argument but 23 were given',
     'TypeError: f() takes # positional argument but # were given'),
])
def test_only_pythons_own_words_are_kept(code, kind, words, message):
    row = _program_error({'kind': kind, 'message': 'Traceback\n' + words, 'frames': [{'line': 4}],
                          'source_line': {'line': 4, 'text': code}, 'remaining_corrections': 2}, code)['error']
    assert row['kind'] == kind and row['line'] == 4 and row.get('message') == message
    assert 'Rechnung' not in json.dumps(row, ensure_ascii=False)


def test_a_program_without_an_error_adds_nothing():
    assert _program_error(None, 'x = 1') == {}


def test_a_failed_program_leaves_its_cause_in_the_record(monkeypatch):
    from types import SimpleNamespace

    from nullion import latency_tracing
    from nullion.agent_turn.telemetry import record_program_timing
    from tests.test_code_mode import run

    monkeypatch.setattr(latency_tracing, 'keeps_detailed_records', lambda: True)
    code = "html = '<a href='geheim'>'"
    result = run(code, monkeypatch)['tool_results'][-1]
    rows = []
    record_program_timing({'runtime_store': SimpleNamespace(add_conversation_event=rows.append)}, result, {'code': code}, duration_ms=1)
    error = rows[0]['program']['error']
    assert error['kind'] == 'SyntaxError' and error['executed'] is False and error['line'] == 1 and error['message']
    assert 'geheim' not in json.dumps(rows)


def test_a_failure_on_the_runtimes_side_names_only_its_type():
    row = _program_error({'kind': 'host_execution_failure', 'error_type': 'TypeError', 'message': 'Rechnung von Ana'}, 'x')['error']
    assert row['type'] == 'TypeError' and 'message' not in row and 'Ana' not in json.dumps(row)
