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
    same = program({'views': 47, 'site': 'GitHub'})
    assert unchanged_program_rounds(rows(same)) == 0
    assert unchanged_program_rounds(rows(same, same, program('GitHub views 47 site'))) == 2
    # New facts, a silent preparation step, a bare status, a failure and any other tool end the series.
    for other in (program('views 48'), program(None), program(True), program('ok'), program(47), program('', 'failed'), ('file_write', {'path': '/r.html'}, 'completed'),
                  program('47', operations=[{'tool_name': 'browser_read_pages'}])):
        assert unchanged_program_rounds(rows(same, same, same, other)) == 0
    assert unchanged_program_rounds(rows(same, same, ('request_tool_scope', {}, 'completed'), same)) == 2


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
    repeats = model_step._close_repeating_job({'tool_results': rows(*[same] * 4)})
    assert (repeats, budget.reason) == ((3, 'no_new_evidence') if closes else (0, research_budget.ResearchBudget().reason))
    assert budget.active is research['active']
