"""Page-bound prerequisites use the shared numbered clarification contract."""
import asyncio
from collections import deque
from types import SimpleNamespace

import pytest

from nullion.chat_text import render_tool_user_choice
from nullion.plugins.browser_plugin.browser_policy import BrowserPolicy
from nullion.plugins.browser_plugin.browser_use_adapter import BrowserReport, PageEvidence
from nullion.tools import ToolResult


def captured_evidence():
    state = SimpleNamespace(url='https://example.com/form', title='Selection', dom_state=None, screenshot=None)
    current = {'url':state.url, 'text':'Choose an exact destination',
               'controls':[{'label':'Destination', 'value':'10024 Martense Ave'}], 'frames':[]}
    async def capture(): return current
    evidence = PageEvidence('operator', BrowserPolicy(), text_capture=capture)
    asyncio.run(evidence.capture(state))
    return evidence, state, current


def report(question='Which exact destination?', options=None, **updates):
    fields = dict(goal_status='blocked', next_action='user_input', observations=[],
        blocker='The current selection conflicts with the supplied area.',
        user_input={'reason':'constraint_mismatch', 'source_id':0, 'control_index':0,
                    'evidence_quote':'10024 Martense Ave', 'question':question,
                    'options':options or ['Provide a destination', 'Leave the task unchanged']})
    fields.update(updates)
    return BrowserReport(**fields)


@pytest.mark.parametrize('question,options', [
    ('Which exact destination?', ['Provide a destination', 'Leave unchanged']),
    ('どの場所ですか？', ['場所を指定', '変更しない']),
    ('¿Qué destino?', ['Indicar destino', 'Dejar sin cambios']),
])
def test_grounded_prerequisite_returns_shared_choice_without_continuation(question, options):
    evidence, _, _ = captured_evidence()
    evidence.retain(report(question, options))
    for done in (False, True):
        output = evidence.result(error=None, elapsed=.1, steps=1, done=done)
        assert output['requires_user_choice'] is True and output['continuation'] is None
        text = render_tool_user_choice(output)
        assert question in text and all(f'{i}. {label}' in text for i,label in enumerate(options, 1))
        assert output['captured_documents'] and not output['observations']


@pytest.mark.parametrize('invalid', ['source', 'url', 'quote', 'control', 'answered', 'question', 'option'])
def test_invalid_or_stale_prerequisite_cannot_become_user_choice(invalid):
    evidence, state, current = captured_evidence()
    value = report().model_dump()
    if invalid == 'source': value['user_input']['source_id'] = 99
    if invalid == 'quote': value['user_input']['evidence_quote'] = 'invented evidence'
    if invalid == 'control': value['user_input']['control_index'] = 99
    if invalid == 'answered': value['goal_status'] = 'answered'
    if invalid == 'question': value['user_input']['question'] = '  '
    if invalid == 'option': value['user_input']['options'][0] = '  '
    if invalid == 'url':
        state.url = current['url'] = 'https://example.com/other'
        asyncio.run(evidence.capture(state))
    evidence.retain(BrowserReport(**value))
    output = evidence.result(error=None, elapsed=.1, steps=1, done=True)
    assert not output.get('requires_user_choice')
    assert {'reason':'user_input_not_grounded_in_current_page'} in evidence.last_rejections


def test_changed_control_cannot_be_grounded_in_old_capture_and_partial_facts_survive():
    evidence, state, current = captured_evidence()
    evidence.retain(BrowserReport(goal_status='partial', next_action='report', observations=[
        {'source_id':0, 'control_index':0, 'label':'Selected destination',
         'value':'10024 Martense Ave', 'quote':'10024 Martense Ave'}]))
    current['controls'] = [{'label':'Destination', 'value':'New destination'}]
    asyncio.run(evidence.capture(state))
    evidence.retain(report())
    assert not evidence.user_choice and evidence.observations
    assert not evidence.result(error=None, elapsed=.1, steps=2, done=True).get('requires_user_choice')
    fresh = report().model_dump()
    fresh['user_input'].update(source_id=1, evidence_quote='New destination')
    evidence.retain(BrowserReport(**fresh))
    result = evidence.result(error=None, elapsed=.1, steps=3, done=True)
    assert result['requires_user_choice'] and result['observations']
    assert not evidence.result(error='transport lost', elapsed=.1, steps=3, done=True).get('requires_user_choice')


def test_final_capture_revalidates_a_previously_grounded_choice():
    evidence, state, current = captured_evidence()
    evidence.retain(report())
    assert evidence.user_choice
    current['controls'] = [{'label':'Destination', 'value':'Changed after report'}]
    asyncio.run(evidence.capture(state))
    output = evidence.result(error=None, elapsed=.1, steps=1, done=True)
    assert not output.get('requires_user_choice')
    assert output['next_action'] == 'report'


def test_shared_sanitation_keeps_current_choice_ahead_of_earlier_source_inventory():
    from nullion.response_sanitizer import sanitize_user_visible_reply
    from nullion.chat_text import render_tool_user_choice
    evidence, _, _ = captured_evidence()
    evidence.retain(report())
    output = evidence.result(error=None, elapsed=.1, steps=1, done=True)
    results = [ToolResult('prior', 'personal_tasks_list', 'completed', {'items':[{'title':'Unrelated task','status':'pending'}]}),
               ToolResult('current', 'browser_run_task', 'completed', output)]
    metadata = {}
    text = sanitize_user_visible_reply(user_message='確認して', reply='earlier source inventory', tool_results=results,
                                      presentation_metadata=metadata)
    assert 'Which exact destination?' in text and '1.' in text and '2.' in text
    assert metadata['needs_input'] is True and 'Unrelated task' not in text
    assert render_tool_user_choice({**output,'recovery_options':[{'number':9,'label':'bad'}]}) is None


def visit_with_a_question(**changed):
    """A visit whose next report asks the person something."""
    from nullion.plugins.browser_plugin.adaptive_browser import _Visit
    evidence, _, current = captured_evidence()
    visit = _Visit.__new__(_Visit)

    async def nothing_left(*_): return False
    visit.__dict__.update(evidence=evidence, current={**current, 'actions':[]}, prior={}, question_checked=False, question_open=False,
        review=True, then_report=None, reconsidered=None, stalled_actions=set(), empty_looks=0, done=False, came_from=None,
        progress=lambda *_: None, _keep_findings=lambda: None, _something_left_to_read=nothing_left, started=0, steps=0,
        actions=[], interaction_pending=False, held_presses=[], stopped_action=None, read_only=lambda: True,
        check_cancelled=lambda: None, last_turn=9, repeated_action=False, task=SimpleNamespace(max_steps=1),
        execution_audit=lambda **_: {}, _already_stalled=lambda *_: False,
        model=SimpleNamespace(performance={}, inspection=None, report=None, select_schema=type('Select', (), {})),
        tabs=SimpleNamespace(may_have_committed=False, sent=SimpleNamespace(presses=[], cart_press=None, waited_ms=0)))
    visit.__dict__.update(changed)
    return visit


def ended(visit, error=None, **how):
    from nullion.plugins.browser_plugin.adaptive_browser import _Ending, _visit_result
    return _visit_result(visit, _Ending(error=error, waiting_for_browser=False, **how), shared=False)


def test_a_question_reaches_the_person_only_when_the_model_keeps_it_after_a_second_look():
    visit = visit_with_a_question()
    assert asyncio.run(visit._take_report(report('¿Qué destino?'), False)) is False
    assert visit.prior['question_not_asked_yet'] == '¿Qué destino?' and not visit.done and not visit.review
    assert asyncio.run(visit._take_report(report('¿Qué destino?'), False)) is True
    assert ended(visit)['user_question'] == '¿Qué destino?'


@pytest.mark.parametrize('failure', ['decision', 'timeout'])
def test_the_question_still_stands_if_the_second_look_fails(failure):
    from nullion.plugins.browser_plugin.adaptive_browser import _DecisionError
    error = _DecisionError('unusable') if failure == 'decision' else TimeoutError()
    visit = visit_with_a_question(turns=deque([1, 2]))

    async def decide(index, final):
        if index == 2: raise error
        visit.model.report = report()
    visit._decide = decide
    with pytest.raises(type(error)):
        asyncio.run(visit.run())
    result = ended(visit, 'The model did not answer.', stopped_by={'category': 'x'})
    assert result['requires_user_choice'] is True and 'stopped_by' not in result
    assert result['blocker'] == 'The current selection conflicts with the supplied area.'


def test_a_cancelled_second_look_stays_cancelled():
    from nullion.tools import tool_execution_cancellation_scope
    visit = visit_with_a_question()
    asyncio.run(visit._take_report(report(), False))
    with tool_execution_cancellation_scope(lambda: True):
        result = ended(visit, 'stopped')
    assert not result.get('requires_user_choice') and 'cancelled' in result['blocker']


def test_the_question_is_gone_once_the_model_goes_on_without_it():
    visit = visit_with_a_question(turns=deque([1, 2, 3]))

    async def decide(index, final):
        visit.model.report = report() if index == 1 else None
        if index == 3: raise TimeoutError
        return object() if index == 2 else None

    async def carried(_): pass
    visit._decide, visit._carry_out = decide, carried
    with pytest.raises(TimeoutError):
        asyncio.run(visit.run())
    assert not ended(visit, 'out of time').get('requires_user_choice')


@pytest.mark.parametrize('final,sent', [(True, False), (False, True)])
def test_the_last_turn_and_a_visit_that_may_have_sent_something_ask_at_once(final, sent):
    visit = visit_with_a_question()
    visit.tabs.may_have_committed = sent
    assert asyncio.run(visit._take_report(report(), final)) is True and visit.evidence.user_choice
