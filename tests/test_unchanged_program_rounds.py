"""A job stops when its programs only show again what they showed before."""
import pytest
from hypothesis import given, settings, strategies as st

from nullion.retained_work_context import unchanged_program_rounds
from nullion.tools import ToolResult


def rows(*items):
    made = []
    for index, (tool, output, status) in enumerate(items):
        made.append(ToolResult(str(index), tool, status, output, None if status == 'completed' else 'Failed'))
    return made


def program(value, status='completed', operations=()):
    return 'code_mode', {'value': value, 'operations': list(operations)}, status


def test_only_repeated_output_counts():
    same = program({'views': 'views 47', 'site': 'site GitHub'})
    assert unchanged_program_rounds(rows(same)) == 0
    assert unchanged_program_rounds(rows(same, same, program('GitHub views 47 site'))) == 2
    # New facts, a silent preparation step, a bare status and any other tool end the series.
    for other in (program('views 48'), program(None), program(True), program('ok'), program(47), ('file_write', {'path': '/r.html'}, 'completed'),
                  program('47', operations=[{'tool_name': 'browser_read_pages'}])):
        assert unchanged_program_rounds(rows(same, same, same, other)) == 0
    # A new scope or a program that never ran changes nothing.
    for between in (('request_tool_scope', {}, 'completed'), program(None, 'failed')):
        assert unchanged_program_rounds(rows(same, same, between, same)) == 2


def test_cutting_the_same_text_again_is_not_a_finding():
    text = ' '.join(f'word{number}' for number in range(60))
    assert unchanged_program_rounds(rows(program(text), program({'part': text[:201]}), program({'again': [text[5:300]]}))) == 2
    assert unchanged_program_rounds(rows(program(text), program(text + ' ' + text.replace('word', 'new')))) == 0


@settings(max_examples=200, deadline=None)
@given(st.lists(st.sampled_from(['件数は 47', 'views 47', 'GitHub open', True, 'ok', '', None]), max_size=12))
def test_the_count_never_exceeds_the_programs_that_added_nothing(values):
    count = unchanged_program_rounds(rows(*map(program, values)))
    tail = values[len(values) - count:]
    before = values[:len(values) - count]
    facts = {'件数は 47', 'views 47', 'GitHub open'}
    assert all(value in facts and value in before for value in tail)
    if values and values[-1] in facts and values[-1] in values[:-1]:
        assert count >= 1


@pytest.mark.parametrize('research, closes', [
    ({'active': True, 'completed_sources': {'site_read'}, 'attempted_sources': {'site_read'}}, True),
    ({'active': False, 'completed_sources': {'site_read'}, 'attempted_sources': {'site_read'}}, False),
    ({'active': True, 'attempted_sources': {'site_read'}}, False),
    ({'active': True, 'completed_sources': {'site_read'}, 'attempted_sources': {'site_read'},
      'required_sources': {'site_read', 'mail_search'}}, False),
])
def test_only_research_that_happened_is_closed(monkeypatch, research, closes):
    from nullion import research_budget
    from nullion.agent_turn import model_step

    budget = research_budget.ResearchBudget(**research)
    monkeypatch.setattr(research_budget, 'current_budget', lambda: budget)
    monkeypatch.setattr(model_step, '_state_is_scheduled_task_run', lambda state: True)
    same = program({'views': 47, 'site': 'GitHub'})
    repeats = model_step._close_repeating_research({'tool_results': rows(*[same] * 4)})
    assert (repeats, budget.reason) == ((3, 'no_new_evidence') if closes else (0, research_budget.ResearchBudget().reason))
    assert budget.active is research['active']


@pytest.mark.parametrize('kind, required, closes', [('fact', True, True), ('action', True, True), ('artifact', True, False), ('artifact', False, True)])
def test_a_chat_with_something_left_to_do_goes_on(monkeypatch, kind, required, closes):
    """An open change does not keep repeated reading going: its own tools stay available."""
    from types import SimpleNamespace
    from nullion import research_budget
    from nullion.agent_turn import model_step

    budget = research_budget.ResearchBudget(active=True, completed_sources={'site_read'}, attempted_sources={'site_read'})
    monkeypatch.setattr(research_budget, 'current_budget', lambda: budget)
    monkeypatch.setattr(model_step, '_turn_has_artifact_delivery_contract', lambda state: False)
    checkpoint = SimpleNamespace(outcomes={'a': {'required': required, 'kind': kind}})
    model_step._close_repeating_research({'workflow_checkpoint': checkpoint,
                                          'tool_results': rows(*[program('leaves 8:38 arrives 9:52')] * 4)})
    assert (budget.reason == 'no_new_evidence') == closes


def test_a_chat_writes_after_cutting_public_pages_into_ever_new_pieces(monkeypatch):
    from types import SimpleNamespace
    from nullion import research_budget
    from nullion.agent_turn import model_step
    from nullion.retained_work_context import programs_since_a_source

    page, look = ('browser_read_pages', {'documents': []}, 'completed'), ('inspect_retained_evidence', {'windows': ['x']}, 'completed')
    cuts = [program(f'stop{number} leaves {number}:14 arrives {number}:29 zone{number}') for number in range(5)]
    cuts[1] = program(None, operations=[{'tool_name': 'inspect_retained_evidence'}])
    assert programs_since_a_source(rows(page, *cuts)) == 5
    assert programs_since_a_source(rows(*cuts, page, cuts[0])) == 1
    assert programs_since_a_source(rows(*cuts, program(None, operations=[{'tool_name': 'browser_read_pages'}]))) == 0
    assert programs_since_a_source(rows(page, *[program(None, 'failed')] * 5, cuts[0])) == 1  # They never ran.
    # Only public pages reach the writer like that, so other sources keep their own rules.
    assert programs_since_a_source(rows(page, ('email_search', {}, 'completed'), *cuts)) is None

    monkeypatch.setattr(model_step, '_turn_has_artifact_delivery_contract', lambda state: False)
    checkpoint = SimpleNamespace(outcomes={'a': {'required': True, 'kind': 'fact'}})
    for scheduled, steps, closes in ((False, [page, look, *cuts], True), (False, [page, look, *cuts[:4]], False),
                                     (False, [page, ('email_search', {}, 'completed'), *cuts], False), (True, [page, look, *cuts], False)):
        budget = research_budget.ResearchBudget(active=True, completed_sources={'site_read'}, attempted_sources={'site_read'})
        monkeypatch.setattr(research_budget, 'current_budget', lambda: budget)
        monkeypatch.setattr(model_step, '_state_is_scheduled_task_run', lambda state: scheduled)
        model_step._close_repeating_research({'workflow_checkpoint': checkpoint, 'tool_results': rows(*steps)})
        assert (budget.reason == 'no_new_evidence') is closes
