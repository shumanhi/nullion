"""The whole-program check stops sure mistakes before any tool runs, and nothing else. Group receipts stay in order."""
import pytest
from hypothesis import HealthCheck, given, settings
from hypothesis import strategies as st

from nullion import code_mode
from nullion.tools import ToolResult, ToolRiskLevel, ToolSideEffectClass, ToolSpec
from tests.test_code_mode import execute, registry


class Session:
    def __init__(self, monkeypatch, executor=execute):
        monkeypatch.setenv('NULLION_CODE_MODE', 'read_only')
        self.calls = []
        reg = registry()
        reg.register(ToolSpec('lookup', 'lookup', ToolRiskLevel.LOW, ToolSideEffectClass.READ, False, 5,
            input_schema={'type': 'object'}, code_mode_allowed=True, concurrent_read=True),
            lambda i: self.calls.append(dict(i.arguments)) or ToolResult(
                i.invocation_id, i.tool_name, 'completed', dict(i.arguments)))
        self.executor = executor
        self.state = {'tool_registry': reg, 'messages': [], 'principal_id': 'test'}

    def run(self, code, **kwargs):
        reg = self.state['tool_registry']
        code_mode.offer_code_mode(reg.list_tool_definitions(), reg, state=self.state)
        self.state = {**self.state, **code_mode.execute_if_selected(self.state, [{'type': 'tool_use',
            'name': code_mode.TOOL_NAME, 'id': f'p{len(self.state["messages"])}-{abs(hash(code))}',
            'input': {'code': code, 'tool_names': ['lookup', 'read']}}], execute=self.executor, **kwargs)}
        return self.state['tool_results'][-1].output


@pytest.mark.parametrize('mistake, detail', [
    ("call_tool('lookup')", 'arguments'),
    ("call_tool('lookup', {}, retries=2)", 'retries'),
    ("call_tool('lookup', {}, 'return')", 'positional'),
    ("first.output", 'output'),
])
def test_a_misused_host_function_is_reported_before_any_tool_runs(monkeypatch, mistake, detail):
    session = Session(monkeypatch)
    output = session.run("first = call_tool('lookup', {'q': 1})\n" + mistake)
    error = output['execution_error']
    assert error['kind'] == 'program_check' and error['program_executed'] is False
    assert error['message'].startswith('line 2: ') and detail in error['message']
    assert error['session_usable'] and error['remaining_corrections'] == 2
    assert session.calls == [] and output['operations'] == []
    fixed = session.run("first = call_tool('lookup', {'q': 1})\nfirst['output']['q']")
    assert fixed['value'] == 1 and session.calls == [{'q': 1}]


@pytest.mark.parametrize('program, value', [
    ("return call_tool('lookup', {'q': 1})['output']", {'q': 1}),
    ("x = 1\nif x:\n    return 7\nreturn 8", 7),
    ("from urllib.parse import quote\nquote('a b')", 'a%20b'),
    ("quote_plus('a b')", 'a+b'),
    ("r = call_tool('lookup', {'q': 1})\n[r['status'], r['error'], r.get('anything'), bool(r['invocation_id'])]",
     ['completed', None, None, True]),
    ("rows = []\nfor n in range(2):\n    rows.append(call_tool('lookup', {'q': n}))\n[r['output']['q'] for r in rows]", [0, 1]),
    # Reported by review: correct programs the first version refused.
    ("try:\n    found = absent\nexcept NameError:\n    found = 3\nfound", 3),
    ("try:\n    found = call_tool('lookup', {})['absent']\nexcept KeyError:\n    found = 4\nfound", 4),
    ("r = call_tool('lookup', {'q': 1})\ntry:\n    found = r.output\nexcept AttributeError:\n    found = 5\nfound", 5),
    ("def read(r):\n    return r.output\ntry:\n    found = read(call_tool('lookup', {}))\nexcept AttributeError:\n    found = 6\nfound", 6),
    ("if False:\n    absent\n7", 7),
    ("r = call_tool('lookup', {'q': 8})\nif False:\n    r['absent']\nr['output']['q']", 8),
    ("r = call_tool('lookup', {'q': 9})\n[r[key] for key in ['status']]", ['completed']),
    ("key: str = 'status'\ncall_tool('lookup', {})[key]", 'completed'),
    ("mode: str = 'return'\ncall_tool('lookup', {'q': 2}, on_error=mode)['output']['q']", 2),
])
def test_programs_the_sandbox_accepts_are_never_blocked(monkeypatch, program, value):
    output = Session(monkeypatch).run(program)
    assert output['value'] == value, output


def test_names_saved_by_any_earlier_program_stay_usable(monkeypatch):
    session = Session(monkeypatch)
    session.run("early = 5\nreturn early")
    session.run("partial = 6\ncall_tool('lookup', {})['output']['absent']")
    assert session.run("early + partial")['value'] == 11


@settings(max_examples=40, deadline=None, suppress_health_check=[HealthCheck.function_scoped_fixture])
@given(statuses=st.lists(st.sampled_from(['completed', 'failed']), min_size=2, max_size=8)
           .filter(lambda rows: rows.count('failed') <= 3), seed=st.randoms(use_true_random=False))
def test_group_receipts_always_match_their_call(monkeypatch, statuses, seed):
    """Whatever order and mix of outcomes come back, item N answers call N."""
    def grouped(state, content):
        rows = [ToolResult(f'inv-{b["id"]}', b['name'], statuses[b['input']['q']], {'q': b['input']['q'], 'reason': 'x'},
            None if statuses[b['input']['q']] == 'completed' else 'unavailable') for b in content]
        seed.shuffle(rows)
        return {'tool_results': [*state.get('tool_results', []), *rows], 'invocation_metadata': {
            **(state.get('invocation_metadata') or {}), **{f'inv-{b["id"]}': {'tool_use_id': b['id'],
                'arguments': b['input']} for b in content}}}
    output = Session(monkeypatch, grouped).run("rows = call_tools([{'name': 'lookup', 'arguments': {'q': n}} "
        f"for n in range({len(statuses)})], on_error='return')\n[[r['status'], r['output']['q']] for r in rows]", grouped_reads=True)
    assert output['value'] == [[status, index] for index, status in enumerate(statuses)], output
    assert output['executed_calls'] == statuses.count('completed')


@pytest.mark.parametrize('calls', [
    "[]", "{'name': 'lookup'}", "[{'name': 'lookup'}]", "[{'name': 'lookup', 'arguments': []}]",
    "[{'name': 'lookup', 'arguments': {}}, {'name': 'read', 'arguments': {}}]",
])
def test_a_wrong_group_is_correctable_and_runs_nothing(monkeypatch, calls):
    session = Session(monkeypatch)
    output = session.run(f'call_tools({calls})')
    assert output['execution_error']['kind'] == 'TypeError' and output['operations'] == []
    assert session.calls == [] and output['execution_error']['session_usable']


def test_an_executor_without_group_support_gets_one_call_at_a_time(monkeypatch):
    sizes = []

    def single(state, content):
        sizes.append(len(content))
        return execute(state, content)
    output = Session(monkeypatch, single).run(
        "[r['output']['q'] for r in call_tools([{'name': 'lookup', 'arguments': {'q': n}} for n in range(3)])]")
    assert output['value'] == [0, 1, 2] and sizes == [1, 1, 1]


def test_group_calls_count_toward_the_program_limit(monkeypatch):
    session = Session(monkeypatch)
    output = session.run("rows = call_tools([{'name': 'lookup', 'arguments': {'q': n}} for n in range(10)])\n"
        "call_tools([{'name': 'lookup', 'arguments': {'q': n}} for n in range(10, 20)])")
    assert output['reason'] == 'code_mode_call_limit'


def test_only_declared_lookups_are_advertised_for_grouping(monkeypatch):
    session = Session(monkeypatch)
    reg = session.state['tool_registry']
    program = next(row for row in code_mode.offer_code_mode(reg.list_tool_definitions(), reg) if row['name'] == 'code_mode')
    assert 'independent lookups with lookup, use call_tools(' in program['description']
    plain = registry()
    program = next(row for row in code_mode.offer_code_mode(plain.list_tool_definitions(), plain) if row['name'] == 'code_mode')
    assert 'call_tools(' not in program['description']


@pytest.mark.parametrize('status, output, said', [
    ('failed', {'reason': 'approval_required'}, 'Nothing was changed'),
    ('failed', {'requires_approval': True}, 'Nothing was changed'),
    ('denied', {'reason': 'boundary_denied'}, 'Nothing was changed'),
    ('failed', {'executed': False}, 'Nothing was changed'),
    ('failed', {'reason': 'timeout'}, 'may or may not have happened'),
    ('completed', {'status': 'ok'}, 'already run'),
])
def test_a_stopped_program_reports_only_steps_that_may_have_run(status, output, said):
    from nullion.tools import ToolRegistry
    rows = [ToolResult('w', 'run_command', status, output, None if status == 'completed' else 'x'),
            ToolResult('p', 'code_mode', 'failed', {'reason': 'code_mode_worker_lost'})]
    assert said in code_mode.stopped_program_reply(rows, ToolRegistry())


@pytest.mark.parametrize('program, value', [
    ("next(x for x in [4, 7] if x > 5)", 7),
    ("next((x for x in [4, 7] if x > 9), 'keiner')", 'keiner'),
    ("next(\n  (x for x in ['東京', '大阪'] if x == '大阪'),\n  None)", '大阪'),
    ("'価格' + next(str(next(y for y in [x, 9])) for x in [3])", '価格3'),
    ("[next((c for c in row if c), 0) for row in [[0, 2], [0]]]", [2, 0]),
    ("def next(values):\n    return 'eigene'\nnext(x for x in [1])", 'eigene'),
])
def test_the_first_match_of_a_generator_needs_no_second_program(monkeypatch, program, value):
    from tests.test_code_mode import run

    result = run(program, monkeypatch)['tool_results'][-1]
    assert result.status == 'completed', result.output
    assert result.output['value'] == value


def test_a_program_without_it_is_sent_as_it_is():
    from nullion.code_mode_check import for_sandbox

    for program in ("a = [x for x in y]\r\nnext(iter(a), None)", "next(a, b)", "x = (", "it.next(x for x in y)", "'next(x for x in y)'"):
        assert for_sandbox(program) == program
    assert for_sandbox("a = '\x0c'\nnext(x for x in y)") == "a = '\x0c'\nnext(iter(x for x in y))"
    assert for_sandbox("é = 1\nnext(x for x in y)") == "é = 1\nnext(iter(x for x in y))"
