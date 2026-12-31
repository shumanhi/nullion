"""An answer that was handed in is never lost to a closing sentence, a limit, an error or passages of a page."""
import pytest

from nullion.agent_turn import held_answer
from nullion.agent_turn.completion import _complete_agent_turn
from nullion.tools import ToolRegistry, ToolResult, ToolRiskLevel, ToolSideEffectClass, ToolSpec
from nullion.workflow_recovery import WorkflowCheckpoint

LINK = 'https://news.example/a'
LIST = '3 mails: rent 1200 due 5/1, gas 80 due 9/1, tax 340 due 15/1'
ANSWERS = [f'裁判所が新しい規則を止めた。[記事]({LINK})', f'El juez frenó la norma el 28 de enero. [Nota]({LINK})']
CLOSING = ['確認が完了しました。', 'La revisión está completa.', 'The check is complete.']
PAGE = ToolResult('page', 'web_fetch', 'completed', {'url': LINK, 'text': 'The proof.'})


def _goal(status='verified', kind='fact', **extra):
    """A goal as a run leaves it. The end checks each proof again, so a proven one needs the page it came from."""
    from nullion.request_outcomes import _receipt

    proof = [{'invocation_id': 'page', 'json_pointer': '/text', 'value': 'The proof.', 'receipt': _receipt(PAGE)}]
    return {'kind': kind, 'description': extra.pop('description', f'Goal {status}'), 'required': True, 'status': status,
            'evidence': proof if status == 'verified' else [], **extra}


def _end(answer, last, goals, *, refused=(), context=None, state=None, preparation_applied=True, **ending):
    checkpoint = WorkflowCheckpoint('held', 'web:held', 'digest', outcomes=goals)
    kept, state = {}, dict(state or {})
    results = [PAGE, *state.pop('tool_results', [])]
    before = {key: {**row, 'status': 'pending'} if key in {'later', 'open'} else row for key, row in goals.items()}
    held_answer.hold(kept, answer, before, refused)
    return _complete_agent_turn({
        'user_message': '確認', 'conversation_id': 'web:held', 'principal_id': 'web:held', 'tool_results': results,
        'tool_registry': _registry('web_fetch'), 'artifacts': [], 'workflow_checkpoint': checkpoint, 'tool_flow_context': context or {},
        **kept, **state}, final_text=last, preparation_applied=preparation_applied, **ending)['result']


ALERT = {'scheduled_task_run': True, 'scheduled_alert_delivery_mode': 'verified_matches_only'}


@pytest.mark.parametrize('answer', ANSWERS)
@pytest.mark.parametrize('last', CLOSING)
def test_a_closing_sentence_never_replaces_the_answer(answer, last):
    alert = _end(answer, last, {'a': _goal()}, context=ALERT)
    assert answer in alert.final_text and last not in alert.final_text and alert.response_fulfilled is not False
    # In a chat the last text can hold a correction, so nothing is thrown away.
    chat = _end(answer, last, {'a': _goal()})
    assert chat.final_text.startswith(answer) and chat.final_text.endswith(last)


@pytest.mark.parametrize('ending', [
    {'model_timed_out': True}, {'model_response_failed': True}, {'reached_iteration_limit': True}, {'research_fallback': True},
    {'state': {'response_presentation': {'empty_answer': True}}}])
@pytest.mark.parametrize('context', [{}, ALERT, {'scheduled_task_run': True}])
def test_a_limit_or_an_error_never_costs_the_answer(ending, context):
    result = _end(ANSWERS[0], 'x' * 20, {'a': _goal()}, context=context, response_fulfilled=False, **ending)
    assert result.final_text.startswith(ANSWERS[0]) and 'x' * 20 not in result.final_text
    assert result.response_fulfilled is not False and not (result.model_timed_out or result.reached_iteration_limit)


def test_the_point_that_was_not_proven_is_marked():
    goals = {'a': _goal(), 'open': _goal('pending')}
    result = _end(ANSWERS[1], '“becomes law Judge blocks”', goals, refused=('open',), research_fallback=True, response_fulfilled=False)
    assert ANSWERS[1] in result.final_text and 'becomes law' not in result.final_text
    assert 'Not confirmed' in result.final_text and 'Goal pending' in result.final_text and result.response_fulfilled is False
    # An alert never sends what is not proven. Once it is, the answer goes out.
    assert ANSWERS[1] not in _end(ANSWERS[1], CLOSING[0], goals, refused=('open',), context=ALERT).final_text
    goals['open'] = _goal()
    assert _end(ANSWERS[1], CLOSING[0], goals, refused=('open',), context=ALERT).final_text == ANSWERS[1]


def test_a_refused_answer_without_one_proven_goal_stays_out():
    result = _end(ANSWERS[0], 'Nothing was confirmed.', {'open': _goal('pending')}, refused=('open',), research_fallback=True,
                  response_fulfilled=False)
    assert ANSWERS[0] not in result.final_text


def test_what_was_proven_later_stands_below_the_answer():
    goals = {'a': _goal(), 'later': _goal(finding={'text': '新しい判決は1月29日'})}
    assert '- 新しい判決は1月29日' in _end(ANSWERS[0], CLOSING[0], goals, context=ALERT).final_text
    goals['later']['nothing_new'] = True
    assert _end(ANSWERS[0], CLOSING[0], goals, context=ALERT).final_text == ANSWERS[0]


@pytest.mark.parametrize('last', [f'新しい版: 規則は残る。[記事]({LINK})'])
@pytest.mark.parametrize('context', [{}, ALERT])
def test_a_newer_version_in_plain_text_stands(last, context):
    result = _end(ANSWERS[0], last, {'a': _goal()}, context=context)
    assert '規則は残る' in result.final_text and ANSWERS[0] not in result.final_text


def test_the_text_after_an_action_stands():
    result = _end(ANSWERS[0], '送信しました。', {'a': _goal(), 'mail': _goal(kind='action')})
    assert ANSWERS[0] not in result.final_text


def test_a_newer_answer_replaces_the_kept_one():
    state = {}
    held_answer.hold(state, ANSWERS[0], {}, ())
    held_answer.hold(state, ANSWERS[1], {}, ())
    assert state[held_answer.FIELD]['text'] == ANSWERS[1]
    held_answer.hold(state, ' ', {}, ())
    assert state[held_answer.FIELD] is None


def _registry(*names):
    registry = ToolRegistry()
    for name in names:
        effect = ToolSideEffectClass.WRITE if name == 'email_send' else ToolSideEffectClass.READ
        registry.register(ToolSpec(name, 'x', ToolRiskLevel.LOW, effect, False, 5,
                                   capability_tags=('account_read',) if name == 'email_read' else ('web',)), lambda call: None)
    return registry


@pytest.mark.parametrize('reason', ['planned_reads_complete', 'proof_refused', 'focused_limit', 'model_call_limit', 'question_limit'])
@pytest.mark.parametrize('context', [{'allow_research_budget_pause': True}, {'scheduled_task_run': True}])
def test_the_open_point_is_named_once_however_the_reading_ended(monkeypatch, reason, context):
    from nullion import research_budget

    budget = research_budget.ResearchBudget(source_names={'web_fetch'})
    budget.activate()
    budget.finish_research(reason)
    monkeypatch.setattr(research_budget, 'current_budget', lambda: budget)
    goals = {'a': _goal(), 'open': _goal('pending', description='Fare of the train')}
    result = _end(ANSWERS[1], 'raw words', goals, refused=('open',), context=context, response_fulfilled=False, research_fallback=True,
                  state={'tool_registry': _registry('web_fetch'),
                         'tool_results': [ToolResult('w', 'web_fetch', 'completed', {'url': LINK, 'text': 'x'})]})
    assert ANSWERS[1] in result.final_text and result.final_text.count('Fare of the train') == 1


def test_a_required_step_that_never_ran_is_not_hidden(tmp_path):
    from nullion.runtime import bootstrap_persistent_runtime

    scope = ToolResult('s', 'request_tool_scope', 'completed', {
        'capabilities': ['web'], 'tool_names': ['web_fetch', 'email_send'], 'required_tool_names': ['web_fetch', 'email_send']})
    read = ToolResult('w', 'web_fetch', 'completed', {'url': LINK, 'text': 'x'})
    result = _end(ANSWERS[0], 'timeout', {'a': _goal()}, response_fulfilled=False, model_timed_out=True, state={
        'tool_registry': _registry('web_fetch', 'email_send'), 'tool_results': [scope, read],
        'runtime_store': bootstrap_persistent_runtime(tmp_path / 'runtime.db').store})
    assert result.response_fulfilled is False


def test_an_action_that_never_ran_is_named_as_not_done():
    goals = {'a': _goal(), 'open': _goal('pending', kind='action', description='Email the fare')}
    text = _end(ANSWERS[0], 'timeout', goals, response_fulfilled=False, model_timed_out=True).final_text
    assert 'Not done: Email the fare' in text and ANSWERS[0] in text and 'Not confirmed' not in text


@pytest.mark.parametrize('kept, last, stands', [
    (LIST, 'All 3 goals are done.', False),
    (LIST, '3 correos: alquiler 1200 el 5/1, gas 80 el 9/1, impuesto 350 el 15/1', True),
    (f'裁判所が1月28日に規則を止めた。{LINK}', f'完了 {LINK}', False),
    (f'Ferry 45.20 at 9:30 ({LINK})', 'The ferry costs 45.20 and leaves at 9:30.', True),
    ('Ferry now 45.20', f'Correction: ferry 45.20, only until May. {LINK}', True),
])
@pytest.mark.parametrize('alert', [True, False])
def test_only_a_newer_version_of_the_answer_takes_its_place(kept, last, stands, alert):
    state, goals = {}, {'a': _goal()}
    held_answer.hold(state, kept, goals, ())
    assert (held_answer.at_the_end(state[held_answer.FIELD], last, goals, stopped=False, alert=alert) is None) is stands


def test_a_stopped_report_over_mail_is_composed_first_and_keeps_the_answer_if_that_fails():
    asked = []

    def composer(*, state, text, review):
        asked.append((state.get('response_presentation') or {}).get('scheduled_account_research_fallback'))
        return None

    result = _end('Rent is due.', 'raw proof', {'a': _goal(), 'open': _goal('pending', description='Clinic bill')}, refused=('open',),
                  context={'scheduled_task_run': True}, response_fulfilled=False, research_fallback=True, state={
                      'tool_registry': _registry('email_read'), 'completion_preparer': composer,
                      'tool_results': [ToolResult('m', 'email_read', 'completed', {'body': 'Rent'})]}, preparation_applied=False)
    assert asked == [True]
    assert 'Rent is due.' in result.final_text and 'Clinic bill' in result.final_text and 'raw proof' not in result.final_text


def test_a_newer_text_that_was_sent_back_is_not_taken_for_our_own_words():
    newer = f'Der Richter hob die Regel am 29. Januar ganz auf. [Bericht]({LINK})'
    result = _end(ANSWERS[1], newer, {'a': _goal(), 'open': _goal('pending')}, response_fulfilled=False,
                  retain_verified_partial=True, last_text_written=True)
    assert newer in result.final_text and ANSWERS[1] not in result.final_text


def test_pages_that_were_read_are_no_finding():
    goals = {'pages': _goal(kind='read_coverage'), 'open': _goal('pending')}
    state = {}
    held_answer.hold(state, ANSWERS[0], goals, ('open',))
    assert held_answer.at_the_end(state[held_answer.FIELD], '', goals, stopped=True, alert=False) is None


@pytest.mark.parametrize('kind', ['fact', 'computation'])
def test_a_confirmed_alert_without_a_link_is_sent_with_its_page(kind):
    import json

    from nullion.cron_delivery import _apply_cron_alert_delivery_policy
    from types import SimpleNamespace
    from nullion.request_outcomes import _receipt

    page = ToolResult('r', 'browser_read_pages', 'completed', {
        'result_kind': 'browser_page_collection', 'items': [], 'details': [],
        'documents': [{'url': LINK, 'document_title': 'Kurs', 'truncated': False, 'text': 'Kurs 101.000'}],
        'pages': [{'status': 'completed', 'requested_url': LINK, 'page_url': LINK, 'read_kind': 'text'}]})
    goal = _goal(kind=kind, evidence=[{'invocation_id': 'r', 'json_pointer': '/documents/0/text', 'value': 'Kurs 101.000',
                                       'receipt': _receipt(page)}])

    class Provider:
        def create(self, **kwargs):
            return {'content': [{'type': 'text', 'text': json.dumps({'decision': 'send', 'reason': 'verified_match'})}]}

    job = SimpleNamespace(id='job', task='Kurs', delivery_channel='telegram', delivery_target='1',
                          artifact_delivery_options={'alert_delivery_mode': 'verified_matches_only'})
    result = {'response_fulfilled': True, '_cron_public_sources_only': True, 'tool_results': [page], 'text': 'Die Prüfung ist fertig.'}
    _apply_cron_alert_delivery_policy(job, result, model_client=Provider(), workflow_checkpoint={'outcomes': {'a': goal}})
    assert result['cron_alert_delivery_decision'] == 'send' and LINK in result['text']


@pytest.mark.parametrize('ending', ['model_timed_out', 'model_response_failed', 'reached_iteration_limit'])
@pytest.mark.parametrize('tool, field, kind', [('web_fetch', 'text', 'fact'), ('web_fetch', 'text', 'action'), ('email_read', 'body', 'fact')])
def test_single_passages_are_no_composed_report(ending, tool, field, kind):
    from types import SimpleNamespace

    from nullion.cron_delivery import _ScheduledCompletionPreparer
    from nullion.request_outcomes import _receipt

    class Down:
        def create(self, **kwargs):
            raise RuntimeError('model down')

    read = ToolResult('w', tool, 'completed', {
        'url': LINK, 'subject': 'Fares', field: 'Menu Home. Fares today: Ferry 45.20 adults, dogs free. Imprint'})
    proof = [{'invocation_id': 'w', 'json_pointer': f'/{field}', 'value': read.output[field], 'receipt': _receipt(read)}]
    goals = {'a': _goal(description='Fare of the ferry', evidence=proof),
             'open': _goal('pending', kind=kind, description='Fare of the train')}
    job = SimpleNamespace(id='j', name='Fares', task='確認', delivery_channel='telegram', delivery_target='1',
                          artifact_delivery_options={}, schedule='0 7 * * *')
    answer = f'The ferry costs 45.20 and is the cheapest way. {LINK}'
    result = _end(answer, 'The time ran out.', goals, refused=('open',) if kind == 'fact' else (), context={'scheduled_task_run': True},
                  response_fulfilled=False, preparation_applied=False, **{ending: True}, state={
                      'tool_registry': _registry(tool), 'tool_results': [read],
                      'completion_preparer': _ScheduledCompletionPreparer(job, 'cron:j', model_client=Down(), record_preflight=None)})
    assert answer in result.final_text and 'Menu Home' not in result.final_text
    assert 'Fare of the train' in result.final_text and result.response_fulfilled is False
    assert not any(key.startswith('report_') for key in result.response_presentation)


@pytest.mark.parametrize('context', [{}, {'scheduled_task_run': True}])
@pytest.mark.parametrize('newer', [True, False])
def test_a_text_composed_after_the_answer_stands(context, newer):
    from nullion.execution_outcome import prepare_answer

    composed = 'Der fertige Bericht.'
    prepared = prepare_answer('確認', composed, [PAGE], [])
    checkpoint_goals, kept = {'a': _goal()}, {} if newer else {'completion_prepared_answer': prepared}
    held_answer.hold(kept, ANSWERS[0], checkpoint_goals, ())
    result = _end(ANSWERS[0], composed, checkpoint_goals, context=context, model_timed_out=True,
                  state={**kept, 'completion_prepared_answer': prepared})
    assert (composed in result.final_text) is newer and (ANSWERS[0] in result.final_text) is not newer


def test_a_withheld_file_is_still_named():
    from nullion.completion_pipeline import CompletionFileConflictError

    def composer(**kwargs):
        raise CompletionFileConflictError('changed')

    result = _end(ANSWERS[1], 'The time ran out.', {'a': _goal(), 'open': _goal('pending')}, context={'scheduled_task_run': True},
                  response_fulfilled=False, model_timed_out=True, preparation_applied=False, state={'completion_preparer': composer})
    assert ANSWERS[1] in result.final_text and 'was withheld' in result.final_text


@pytest.mark.parametrize("text, only", [
    ("Con Edison", True), ("**\u201eCon Edison\u201c**", True), ("- con  edison\n- after:2028/04/01 {bill}", True),
    ("Con Edison: $84 due January 9", False), ("Con Edison: 84", False), ("Con Edison \u671f\u9650", False),
])
def test_an_answer_that_is_only_the_search_is_told_from_one_that_names_it(text, only):
    results = [ToolResult(str(number), "email_search", "completed", {"query": query, "results": []})
               for number, query in enumerate(("Con Edison", "after:2028/04/01 {bill}", ""))]
    assert held_answer.is_only_a_search(text, results) is only
