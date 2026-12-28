"""How an alert job ends when a page it needs can't be opened, and how the person hears of it."""
import json
from dataclasses import replace

import pytest

from nullion.cron_delivery import _apply_cron_alert_delivery_policy
from nullion.crons import CronJob
from nullion.nothing_new import unread_sites
from nullion.request_outcomes import apply_scope, pending
from nullion.tracker_status import finish_check, start_check, tracker_statuses
from test_alert_goal_without_news import JOB, PASSAGES, _goals, _read, _registry, _update

CLOSED = 'https://www.tickets.example/veranstaltung/42'
OPEN = ('https://club.example/agenda', PASSAGES[0])


def _try(identity='read', loaded=(OPEN,), **failure):
    row = _read(identity, loaded=loaded, failed=(CLOSED,))
    row.output['pages'][-1].update(failure)
    return row


def _block(name='goal', identity='read', page=1, value=CLOSED):
    return {'id': name, 'status': 'blocked', 'evidence': [
        {'invocation_id': identity, 'json_pointer': f'/pages/{page}/requested_url', 'value': value}]}


@pytest.mark.parametrize('results', [
    [_try(status_code=403)], [_try(status_code=404)], [_try(failure_reason='source_authentication_required')],
    [_try(), _try('again', loaded=())],
    [_try(failure_reason='source_timeout', failure_scope='invocation'), _try('again', loaded=(), status_code=503)],
])
def test_a_page_that_stays_closed_ends_its_goal(results):
    done = apply_scope(_goals('goal'), {'outcome_updates': [_block()]}, results, registry=_registry())
    assert not pending(done) and done['goal']['status'] == 'blocked'
    assert unread_sites(results, done.values()) == ('tickets.example',)


@pytest.mark.parametrize('results, alert, update, reason', [
    ([_try(status_code=403)], False, _block(), 'not a native blocker'),
    ([_try(status_code=403)], True, _block(page=0, value=OPEN[0]), 'not a native blocker'),
    # Slow once is not closed. The model learns that a second try is due.
    ([_try()], True, _block(), 'once more'),
    # The page opened, but the way of reading it did not fit.
    ([_try(failure_reason='source_scope_missing'), _try('again', failure_reason='source_scope_missing')], True, _block(),
     'not a native blocker'),
    ([_try(failure_reason='browser_connection_unavailable')], True, _block(), 'not a native blocker'),
    # It was read later in the same run.
    ([_try(status_code=403), _read('later', loaded=((CLOSED, PASSAGES[1]),))], True, _block(), 'opened in the same run'),
])
def test_a_page_that_may_still_open_keeps_its_goal_open(results, alert, update, reason):
    goals = _goals('goal')
    with pytest.raises(ValueError, match=reason):
        apply_scope(goals, {'outcome_updates': [update]}, results, registry=_registry(alert))
    assert pending(goals)


def _sites(results, **block):
    return unread_sites(results, [_block(**block)])


def _only(identity, **failure):
    """A call whose only page failed, so the call itself is recorded as failed."""
    row = _try(identity, loaded=(), **{'failure_reason': 'source_timeout', **failure})
    return replace(row, status='failed', error='The requested pages could not be read')


@pytest.mark.parametrize('pointer', ['/pages/0/requested_url', '/result_kind'])
def test_a_call_with_only_this_page_follows_the_same_rule(pointer):
    def close(results):
        value = CLOSED if pointer.startswith('/pages') else 'browser_page_collection'
        update = {'id': 'goal', 'status': 'blocked', 'evidence': [{'invocation_id': 'read', 'json_pointer': pointer, 'value': value}]}
        return apply_scope(_goals('goal'), {'outcome_updates': [update]}, results, registry=_registry())['goal']

    with pytest.raises(ValueError, match='once more'):
        close([_only('read')])
    with pytest.raises(ValueError, match='opened in the same run'):
        close([_only('read'), _read('later', loaded=((CLOSED, PASSAGES[1]),))])
    for results in ([_only('read'), _only('again')], [_only('read', failure_reason='source_error', status_code=404)]):
        goal = close(results)
        assert goal['status'] == 'blocked' and unread_sites(results, [goal]) == ('tickets.example',)
    # Our own browser was down. That is a blocker as before, but no website is to blame.
    results = [_only('read', failure_reason='browser_connection_unavailable')]
    assert not unread_sites(results, [close(results)])


def test_only_the_site_that_blocked_the_goal_is_named():
    slow = _only('slow')
    slow.output['pages'][0]['requested_url'] = 'https://other.example/x'
    result = _decide('insufficient_evidence', [_block()], [_try(status_code=403), slow])
    assert result['cron_unread_sites'] == ('tickets.example',)


class _Browser:
    """A made-up browser that always shows the same text."""

    def __init__(self, text):
        self.text, self.open = text, {}

    async def navigate(self, session, url):
        self.open[session] = url

    async def run_js(self, session, script):
        url = self.open[session]
        return url if script == '() => location.href' else {
            'url': url, 'text': self.text, 'links': [], 'link_coverage': {'scope_found': True}}

    async def close_session(self, session):
        self.open.pop(session, None)


def _open(identity, text, **page):
    """What the real page reader records for this page in a job."""
    from nullion.plugins.browser_plugin.browser_policy import BrowserPolicy
    from nullion.plugins.browser_plugin.browser_reads import read_pages
    from nullion.plugins.browser_plugin.browser_session import BrowserSessionPool
    from nullion.plugins.browser_plugin.browser_tools import BrowserTools
    from nullion.tools import ToolInvocation

    tools = BrowserTools(backend=_Browser(text), pool=BrowserSessionPool(), policy=BrowserPolicy())
    call = ToolInvocation(identity, 'browser_read_pages', 'operator', {'pages': [{'url': CLOSED, 'read_kind': 'text', **page}]},
                          capsule_id='run', flow_context={'scheduled_task_run': True})
    return read_pages(tools, call)


def test_a_page_that_stays_empty_is_closed_after_the_second_try():
    from nullion.nothing_new import failed_page

    first = _open('read', '')
    assert first.output['pages'][0]['failure_reason'] == 'source_empty'
    with pytest.raises(ValueError, match='once more'):
        failed_page(first, '/pages/0/requested_url', [first])
    second = _open('again', '')
    assert failed_page(first, '/pages/0/requested_url', [first, second])
    assert _sites([first, second], page=0) == ('tickets.example',)


def test_an_empty_part_of_a_page_is_not_a_closed_page():
    rows = [_try(failure_reason='source_empty'), _try('again', failure_reason='source_empty')]
    assert _sites(rows) == ('tickets.example',)
    rows = [replace(row, response_requirements={'_native_page_read_constraints': {'1': {'selector': 'main'}}}) for row in rows]
    assert not _sites(rows)
    assert not _sites([_open('part', '', selector='main')], identity='part', page=0)


def _decide(reason, updates, results, **run):
    class Provider:
        def create(self, **kwargs):
            return {'content': [{'type': 'text', 'text': json.dumps(
                {'decision': 'send' if reason == 'verified_match' else 'silent', 'reason': reason})}]}

    outcomes = apply_scope(_goals(*(row['id'] for row in updates)), {'outcome_updates': updates}, results, registry=_registry())
    result = {'response_fulfilled': False, '_cron_public_sources_only': True, 'tool_results': results, 'text': PASSAGES[0], **run}
    _apply_cron_alert_delivery_policy(JOB, result, model_client=Provider(), workflow_checkpoint={'outcomes': outcomes})
    return result


@pytest.mark.parametrize('reason', ['no_verified_match', 'insufficient_evidence'])
def test_a_closed_page_never_counts_as_nothing_new(reason):
    result = _decide(reason, [_block()], [_try(status_code=403)])
    assert result['cron_alert_delivery_decision'] == 'silent' and result['cron_report_failed']
    assert result['cron_alert_delivery_reason'] == 'insufficient_evidence'
    assert result['cron_unread_sites'] == ('tickets.example',)


def test_a_match_elsewhere_is_still_sent():
    found = {key: value for key, value in _update('found').items() if key != 'nothing_new'}
    result = _decide('verified_match', [found, _block('closed')], [_try(status_code=403)])
    assert result['cron_alert_delivery_decision'] == 'send' and not result.get('cron_report_failed')
    assert 'closed の新しい催し' in result['text']


FAILURE_LINE = 'I couldn’t finish preparing an answer from the sources checked.'


@pytest.mark.parametrize('reason', ['verified_match', 'no_verified_match', 'insufficient_evidence'])
def test_the_failure_line_of_an_empty_answer_is_never_an_alert(reason):
    """The answer stayed empty and a page stayed closed. Only a proven match can be sent, in the words of its page."""
    empty = {'response_presentation': {'empty_answer': True}, 'text': FAILURE_LINE}
    result = _decide(reason, [_block()], [_try(status_code=403)], **empty)
    assert result['cron_alert_delivery_decision'] == 'silent' and result['cron_report_failed'] and not result['text']
    assert result['cron_unread_sites'] == ('tickets.example',)
    found = {key: value for key, value in _update('found').items() if key != 'nothing_new'}
    result = _decide(reason, [found, _block('closed')], [_try(status_code=403)], **empty)
    assert FAILURE_LINE not in (result['text'] or '')
    assert (result['cron_alert_delivery_decision'] == 'send') is (reason == 'verified_match')
    if reason == 'verified_match':
        assert 'closed の新しい催し' in result['text'] and not result.get('cron_report_failed')


def test_the_notice_names_the_website_once_until_it_opened_again(tmp_path):
    from datetime import UTC, datetime, timedelta
    from nullion.tracker_status import dispatch_tracker_updates

    path, sent = tmp_path / 'runtime.db', []
    job = CronJob(id='job', name='Ferien', schedule='0 9 * * *', task=JOB.task, enabled=True, workspace_id='w',
                  delivery_channel='telegram', delivery_target='1', artifact_delivery_options=JOB.artifact_delivery_options)
    path.touch()
    bad = {**_decide('insufficient_evidence', [_block()], [_try(status_code=403)]), 'cron_delivery_status': 'silent'}
    good = {'response_fulfilled': True, 'execution_outcome': {'execution_succeeded': True}, 'cron_delivery_status': 'silent',
            'cron_alert_delivery_mode': 'verified_matches_only', 'cron_alert_delivery_decision': 'silent',
            'cron_alert_delivery_reason': 'no_verified_match'}
    now, told = datetime(2026, 12, 27, 9, tzinfo=UTC), []
    for day, result in enumerate((bad, bad, good, bad)):
        at = now + timedelta(days=day)
        start_check(path, job, f'run-{day}', now=at)
        finish_check(path, job, f'run-{day}', result, now=at + timedelta(minutes=1))
        sent.clear()
        dispatch_tracker_updates(path, [job], resolve_route=lambda job: ('telegram', '1'),
                                 send=lambda *args: sent.append(args) or True, now=at + timedelta(minutes=2))
        told.append(['tickets.example' in str(row) for row in sent])
    assert told == [[True], [], [False], [True]]
    assert tracker_statuses(path, [job], now=at)['job']['last_unread_sites'] == ['tickets.example']
