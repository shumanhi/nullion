"""An alert job that read its pages and then handed in an empty answer: the pages decide, not the empty answer."""
from datetime import UTC, datetime, timedelta
import json
from types import SimpleNamespace

import pytest

from nullion.cron_delivery import _apply_cron_alert_delivery_policy
from nullion.tools import ToolResult

PAGE = 'https://news.example/cuba'
TEXTS = ['El 26 de diciembre, La Habana confirmó nuevas conversaciones. ' + 'Relleno. ' * 1500 + 'FIN-DE-PAGINA',
         '12月26日、協議の再開が発表された。' + 'その他の記事。' * 1500 + 'FIN-DE-PAGINA']


def _job():
    return SimpleNamespace(id='job', task='Report only new developments. Otherwise stay silent.', enabled=True,
                           delivery_channel='telegram', delivery_target='1',
                           artifact_delivery_options={'alert_delivery_mode': 'verified_matches_only'})


def _pages(text, status='completed'):
    return ToolResult('pages', 'browser_read_pages', status, {
        'result_kind': 'browser_page_collection', 'documents': [{'url': PAGE, 'document_title': 'News', 'text': text}],
        'pages': [{'status': 'completed', 'requested_url': PAGE, 'page_url': PAGE, 'read_kind': 'text'}]},
        None if status == 'completed' else 'Blocked')


def _finding(pages=None, passage='', **row):
    from nullion.request_outcomes import _receipt

    evidence = [] if pages is None else [{'invocation_id': 'pages', 'json_pointer': '/documents/0/text', 'offset': 0,
                                          'value': passage, 'receipt': _receipt(pages)}]
    return {'required': True, 'kind': 'fact', 'status': 'verified' if evidence else 'pending',
            'description': 'New developments', 'evidence': evidence, **row}


def _decide(reason, pages, outcomes, **run):
    prompts = []

    class Provider:
        def create(self, **kwargs):
            prompts.append((kwargs['messages'][0]['content'][0]['text'], kwargs['system']))
            return {'content': [{'type': 'text', 'text': json.dumps(
                {'decision': 'send' if reason == 'verified_match' else 'silent', 'reason': reason})}]}

    result = {'response_fulfilled': False, '_cron_public_sources_only': True, 'tool_results': [pages],
              'response_presentation': {'empty_answer': True}, 'cron_report_partial': True,
              'text': 'I couldn’t finish preparing an answer from the sources checked.', **run}
    _apply_cron_alert_delivery_policy(_job(), result, model_client=Provider(),
                                      workflow_checkpoint={'outcomes': outcomes} if outcomes is not None else None)
    return result, prompts


@pytest.mark.parametrize('text', TEXTS)
@pytest.mark.parametrize('reason, silent_ok', [('no_verified_match', True), ('insufficient_evidence', False), ('verified_match', False)])
@pytest.mark.parametrize('planned', [None, {}, 'open'])
def test_without_a_confirmed_finding_the_pages_decide_and_nothing_is_sent(text, reason, silent_ok, planned):
    result, prompts = _decide(reason, _pages(text), {'new': _finding()} if planned == 'open' else planned)
    # The whole page is there, not only its beginning, and the failure line is no draft.
    assert 'FIN-DE-PAGINA' in prompts[0][0] and 'couldn’t finish' not in prompts[0][0]
    assert 'empty answer' in prompts[0][1]
    assert result['cron_alert_delivery_decision'] == 'silent' and result['text'] == ''
    assert result['response_fulfilled'] is silent_ok
    assert result['cron_alert_delivery_reason'] == ('no_verified_match' if silent_ok else 'insufficient_evidence')
    assert bool(result.get('cron_report_failed')) is not silent_ok


@pytest.mark.parametrize('text', TEXTS)
def test_a_confirmed_new_finding_is_sent_as_its_goal_with_its_page_and_never_as_page_text(text):
    pages, passage = _pages(text), text[:20]
    result, _ = _decide('verified_match', pages, {'new': _finding(pages, passage)})
    assert result['cron_alert_delivery_decision'] == 'send' and result['response_fulfilled'] is True
    assert result['text'] == f'- New developments: [News]({PAGE})'
    assert passage.strip() not in result['text']
    assert not result.get('cron_report_partial')


def test_a_goal_without_news_is_not_named():
    text = 'Alt: Konzert am 3. Mai. ' + 'Neu: Konzert am 9. Mai.'
    pages = _pages(text)
    old = _finding(pages, text[:23], nothing_new=True, description='Konzerte im Mai')
    new = _finding(pages, text[24:])
    new['evidence'][0]['offset'] = 24
    result, _ = _decide('verified_match', pages, {'old': old, 'new': new})
    assert 'New developments' in result['text'] and 'Mai' not in result['text']
    # With only such goals there is nothing to send, whatever the decision says.
    result, _ = _decide('verified_match', pages, {'old': old})
    assert result['cron_alert_delivery_decision'] == 'silent' and result['text'] == '' and result['response_fulfilled'] is False


@pytest.mark.parametrize('pages, outcomes, run', [
    (_pages('x', 'failed'), None, {}),
    (_pages('x'), {'read': _finding(kind='read_coverage')}, {}),
    (_pages('x'), {'new': _finding(status='blocked')}, {}),
    # What is open in someone's mail can be a bill, so an empty answer stays a failure there.
    (_pages('x'), None, {'_cron_public_sources_only': False}),
    (_pages('x'), None, {'response_presentation': {}}),
    (_pages('x'), None, {'reached_iteration_limit': True}),
    (_pages('x'), None, {'model_timed_out': True}),
    (_pages('x'), None, {'cron_completion_required': True}),
])
def test_other_failures_stay_failures_without_another_model_call(pages, outcomes, run):
    result, prompts = _decide('no_verified_match', pages, outcomes, **run)
    assert prompts == [] and result['cron_report_failed'] is True and result['response_fulfilled'] is False


@pytest.mark.parametrize('text', TEXTS)
@pytest.mark.parametrize('public, run, outcomes', [
    (True, {'response_fulfilled': True}, None), (True, {}, {'new': _finding()}),
    # A private run keeps to its compact evidence.
    (False, {'response_fulfilled': True}, None)])
def test_every_public_check_is_judged_on_its_pages(text, public, run, outcomes):
    _, prompts = _decide('no_verified_match', _pages(text), outcomes, response_presentation={}, text='Draft',
                         _cron_public_sources_only=public, **run)
    assert ('FIN-DE-PAGINA' in prompts[0][0]) is public
    assert 'Draft' in prompts[0][0] and 'empty answer' not in prompts[0][1]


def test_doctor_names_the_empty_answer(tmp_path):
    from nullion.doctor_crons import ISSUES
    from nullion.tracker_status import finish_check, start_check, tracker_statuses

    now, job, db = datetime(2028, 1, 1, tzinfo=UTC), _job(), tmp_path / 'r.db'
    job.workspace_id, job.schedule, job.name = 'w', '0 * * * *', 'News'
    result, _ = _decide('insufficient_evidence', _pages(TEXTS[0]), None)
    start_check(db, job, 'one', now=now)
    finish_check(db, job, 'one', result, now=now + timedelta(seconds=1))
    status = tracker_statuses(db, [job], now=now + timedelta(seconds=2))[job.id]
    assert status['last_issue'] == 'empty_answer' and 'empty answer' in ISSUES['empty_answer']
    assert status['consecutive_failures'] == 1


@pytest.mark.parametrize('owed, ends', [({}, True), ({'requires_artifact_delivery': True}, False),
                                        ({'required_artifact_extensions': ['.html']}, False)])
def test_a_run_that_owes_a_file_is_not_ended_early(owed, ends):
    from nullion.agent_turn.finalize import _silent_alert_run
    from nullion.tools import ToolRegistry, ToolResult, ToolRiskLevel, ToolSideEffectClass, ToolSpec

    registry = ToolRegistry()
    registry.register(ToolSpec('browser_read_pages', 'Read pages', ToolRiskLevel.LOW, ToolSideEffectClass.READ, False, 5,
                               capability_tags=('web',)), lambda _: None)
    state = {'tool_flow_context': {'scheduled_task_run': True, 'scheduled_alert_delivery_mode': 'verified_matches_only', **owed},
             'tool_registry': registry, 'tool_results': [], 'user_message': 'Avisa.'}
    read = ToolResult('read', 'browser_read_pages', 'completed', {'documents': [{'url': PAGE, 'text': 'x'}]})
    assert _silent_alert_run(state, [read]) is ends
