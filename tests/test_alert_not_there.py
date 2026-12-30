"""How an alert job sends its message because something is missing, and never because it did not look to the end."""
import json
from types import SimpleNamespace

import pytest

from nullion.cron_delivery import _UNDECIDED_NOTICE, _apply_cron_alert_delivery_policy
from nullion.cron_execution_tools import CronExecutionToolRegistry, ScheduledDeliveryHistory
from nullion.request_outcomes import apply_scope, pending, research_answer_definition
from nullion.research_budget import _FixedResearchScope
from nullion.tools import ToolRegistry, ToolResult, ToolRiskLevel, ToolSideEffectClass, ToolSpec
from nullion.workflow_reasoning import cursor_page_evidence

TASKS = ('Melde dich, wenn die Rechnung bis Freitag nicht da ist', '金曜日までに請求書が届かなければ知らせて')
JOB = SimpleNamespace(id='job', task=TASKS[0], delivery_channel='telegram', delivery_target='1',
                      artifact_delivery_options={'alert_delivery_mode': 'verified_matches_only'})


def _registry(alert=True):
    tools = ToolRegistry()
    for name, tags in (('browser_read_pages', ('browser',)), ('email_search', ('account_read',)),
                       ('email_read', ('account_read',)), ('calendar_list', ('account_read',))):
        tools.register(ToolSpec(name, name, ToolRiskLevel.LOW, ToolSideEffectClass.READ, False, 30, capability_tags=tags),
                       lambda call: None)
    history = ScheduledDeliveryHistory('run', 'job', 'telegram:1', '2026-12-29', 'America/New_York', True) if alert else None
    return _FixedResearchScope(CronExecutionToolRegistry(tools, scheduled_delivery_history=history))


def _search(*hits, identity='search', query='from:billing@example.org', cursor=None, more=None, **output):
    return ToolResult(identity, 'email_search', 'completed', {
        'query': query, 'provider_id': 'mail', 'result_count': len(hits), 'has_more': bool(more), 'next_page_token': more,
        'results': list(hits), 'source_pagination': cursor_page_evidence(
            scope={'query': query}, cursor=cursor, next_cursor=more, result_count=len(hits)), **output})


def _failed(query='from:billing@example.org', identity='failed', tool='email_search', **scope):
    return ToolResult(identity, tool, 'failed', {**({'query': query} if tool == 'email_search' else {}), **scope}, 'timeout')


def _native(count, **output):
    """The list of a provider that says nothing about further hits."""
    return ToolResult('search', 'email_search', 'completed', {
        'query': 'q', 'result_count': count, 'results': [{**NEWS, 'id': f'n{number}'} for number in range(count)], **output})


def _calendar(complete=True):
    return ToolResult('search', 'calendar_list', 'completed', {
        'provider_id': 'cal', 'start': 'a', 'end': 'b', 'result_count': 0, 'results': [], 'window_complete': complete, 'has_more': not complete})


NEWS = {'id': 'm1', 'threadId': 't1', 'subject': 'Neuigkeiten', 'snippet': 'Unser Angebot im Januar'}
BARE = {'id': 'm2', 'threadId': 't2'}
OPENED = ToolResult('open', 'email_read', 'completed', {
    'message': {**NEWS, 'id': 'm2', 'body': 'Unser Angebot'}, 'evidence_scope': {'kind': 'email_message'}})


def _goal(description=TASKS[0]):
    return apply_scope({}, {'required_outcomes': [{'id': 'goal', 'description': description}]}, ())


def _update(count=0, identity='search', **extra):
    return {'id': 'goal', 'status': 'verified', 'not_there': True, 'evidence': [
        {'invocation_id': identity, 'json_pointer': '/result_count', 'value': count}], **extra}


def _close(results, update=None, registry=None):
    return apply_scope(_goal(), {'outcome_updates': [update or _update()]}, results, registry=registry or _registry())


@pytest.mark.parametrize('results, update', [
    ([_search()], None),
    ([_calendar()], None),
    # A hit that is something else. Its preview, or the opened message, shows that.
    ([_search(NEWS)], _update(1)),
    ([_search(BARE), OPENED], _update(1)),
    # Both pages of the search were read.
    ([_search(NEWS, more='two'), _search(identity='last', cursor='two')], _update(0, 'last')),
    # The search failed once and then worked.
    ([_failed(), _search()], None),
    ([_failed(tool='calendar_list', provider_id='cal', start='a', end='b'), _calendar()], None),
    ([_native(0)], None),
    ([_native(10, has_more=False)], _update(10)),
    # Another search with more pages takes nothing from the exact one.
    ([_search(NEWS, identity='wide', query='newer_than:7d', more='two'), _search()], None),
])
def test_a_complete_search_can_show_that_something_is_not_there(results, update):
    done = _close(results, update)
    assert not pending(done) and done['goal']['not_there'] is True


@pytest.mark.parametrize('results, update, reason', [
    ([_search(NEWS, more='two')], _update(1), 'further page'),
    ([_search(identity='search', cursor='two')], None, 'further page'),
    ([_calendar(complete=False)], None, 'further page'),
    ([_search(BARE)], _update(1), 'Open them first'),
    ([_search(NEWS, result_count=2)], _update(2), 'Open them first'),
    ([_search(), _failed('label:billing')], None, 'failed'),
    ([_search(), _failed(tool='calendar_list')], None, 'failed'),
    # The same search in another mailbox, or another week, repeats nothing.
    ([_failed(provider_id='second'), _search()], None, 'second'),
    ([_failed(tool='calendar_list', provider_id='cal', start='c', end='d'), _calendar()], None, 'failed'),
    # Ten hits at a limit of ten. The next one can be what is missing.
    ([_native(10)], _update(10), 'further page'),
    # The sign-in ran out, so this search says nothing.
    ([_failed(), _search(query='other')], _update(0, 'search'), 'failed'),
    ([_search(BARE), ToolResult('open', 'email_read', 'failed', {'id': 'm2'}, 'timeout')], _update(1), 'failed'),
])
def test_an_incomplete_search_never_shows_it(results, update, reason):
    with pytest.raises(ValueError, match=reason):
        _close(results, update)


def test_only_an_alert_job_may_say_it_and_not_together_with_nothing_new():
    with pytest.raises(ValueError, match='Only an alert job'):
        _close([_search()], registry=_registry(alert=False))
    with pytest.raises(ValueError):
        _close([_search()], _update(nothing_new=True))
    for account_reads in (True, False):
        form = json.dumps(research_answer_definition(SimpleNamespace(outcomes=_goal()), account_reads=account_reads, nothing_new=True))
        assert 'not_there' in form and ('"nothing_new"' in form) is not account_reads
    assert 'not_there' not in json.dumps(research_answer_definition(SimpleNamespace(outcomes=_goal())))


def test_a_website_can_not_show_it():
    page = ToolResult('read', 'browser_read_pages', 'completed', {
        'result_kind': 'browser_page_collection',
        'documents': [{'url': 'https://amt.example/liste', 'source_url': 'https://amt.example/liste', 'text': 'Nr. 1 bis 40, Stand heute'}],
        'pages': [{'status': 'completed', 'requested_url': 'https://amt.example/liste', 'page_url': 'https://amt.example/liste', 'read_kind': 'text'}]})
    with pytest.raises(ValueError, match='mailbox or calendar'):
        _close([page], _update(evidence=[{'invocation_id': 'read', 'json_pointer': '/documents/0/text',
                                          'text_match': 'unique_substring', 'quote': 'Nr. 1 bis 40'}]))


def _deliver(results, outcomes, answer=('send', 'verified_match'), text='Die Rechnung ist nicht da.'):
    calls = []
    client = SimpleNamespace(create=lambda **call: calls.append(call) or {'content': [
        {'type': 'text', 'text': json.dumps(dict(zip(('decision', 'reason'), answer)))}], 'stop_reason': 'end_turn'})
    result = {'text': text, 'final_text': text, 'response_fulfilled': not pending(outcomes), 'tool_results': results}
    _apply_cron_alert_delivery_policy(JOB, result, model_client=client, workflow_checkpoint={'outcomes': outcomes})
    return result, calls


@pytest.mark.parametrize('task', TASKS)
def test_the_message_goes_out_when_it_is_missing(task):
    JOB.task = task
    results = [_search()]
    result, calls = _deliver(results, _close(results))
    assert result['cron_alert_delivery_decision'] == 'send' and result['text'] == 'Die Rechnung ist nicht da.'
    assert 'as not there' in calls[0]['system'] and TASKS[0] in calls[0]['system']
    assert "already said it for this same time" in calls[0]['system']
    # If it can't tell, the person hears that, with the goal. It never ends in silence.
    result, _ = _deliver(results, _close(results), ('silent', 'insufficient_evidence'))
    assert result['text'].startswith(_UNDECIDED_NOTICE) and TASKS[0] in result['text'] and 'ist nicht da.' not in result['text']
    # Before the time has passed, the check is done and stays silent.
    result, _ = _deliver(results, _close(results), ('silent', 'no_verified_match'))
    assert result['cron_alert_delivery_decision'] == 'silent' and not result.get('cron_report_failed')


def test_a_search_that_is_open_again_sends_nothing():
    results = [_search()]
    done = _close(results)
    for later in (_failed(), _search(NEWS, identity='again', more='two')):
        result, _ = _deliver([*results, later], done)
        assert result['cron_alert_delivery_decision'] == 'silent' and result['cron_report_failed'] is True


def test_a_proven_finding_still_goes_out_beside_a_search_that_is_open_again():
    bill = _search({**NEWS, 'subject': '請求書 12月分'}, identity='bill', query='bill')
    results = [bill, _search()]
    goals = apply_scope({}, {'required_outcomes': [{'id': 'goal', 'description': 'Rechnung da?'},
                                                   {'id': 'open', 'description': 'Offene Posten'}]}, ())
    proof = {'id': 'open', 'status': 'verified', 'evidence': [
        {'invocation_id': 'bill', 'json_pointer': '/results/0/subject', 'value': '請求書 12月分'}]}
    done = apply_scope(goals, {'outcome_updates': [_update(), proof]}, results, registry=_registry())
    result, calls = _deliver([*results, _failed('anything')], done)
    assert result['cron_alert_delivery_decision'] == 'send'
    # The draft said that the other thing is missing. Nobody knows that any more.
    assert '請求書 12月分' in result['text'] and 'Rechnung da?' in result['text']
    assert 'ist nicht da' not in result['text'] and 'as not there' not in calls[0]['system']
    assert 'does not apply, and every other proven finding, stays a match' in calls[0]['system']
    # Without a match among the proven ones, the check has no answer.
    result, _ = _deliver([*results, _failed('anything')], done, ('silent', 'no_verified_match'))
    assert result['cron_report_failed'] is True


def test_an_event_proven_only_by_its_start_goes_out_too():
    event = ToolResult('event', 'calendar_list', 'completed', {
        'provider_id': 'cal', 'start': 'a', 'end': 'b', 'result_count': 1, 'window_complete': True, 'has_more': False,
        'results': [{'id': 'e1', 'summary': 'Zahnarzt', 'start': {'dateTime': '2027-01-04T09:00:00-05:00'}}]})
    results = [event, _search()]
    goals = apply_scope({}, {'required_outcomes': [{'id': 'goal', 'description': 'Rechnung da?'},
                                                   {'id': 'open', 'description': '次の予約'}]}, ())
    proof = {'id': 'open', 'status': 'verified', 'evidence': [
        {'invocation_id': 'event', 'json_pointer': '/results/0/start/dateTime', 'value': '2027-01-04T09:00:00-05:00'}]}
    done = apply_scope(goals, {'outcome_updates': [_update(), proof]}, results, registry=_registry())
    result, _ = _deliver([*results, _failed('anything')], done)
    assert result['cron_alert_delivery_decision'] == 'send' and '次の予約: “2027-01-04T09:00:00-05:00”' in result['text']


def _found(goal, pointer, value, identity='found'):
    return {'id': goal, 'status': 'verified', 'evidence': [{'invocation_id': identity, 'json_pointer': pointer, 'value': value}]}


def _beside_an_open_search(results, *proofs):
    """The message when these findings are proven, and the search for the missing thing failed later."""
    goals = apply_scope({}, {'required_outcomes': [{'id': 'goal', 'description': 'Rechnung da?'},
        *({'id': row['id'], 'description': f"目標 {row['id']}"} for row in proofs)]}, ())
    results = [*results, _search()]
    done = apply_scope(goals, {'outcome_updates': [_update(), *proofs]}, results, registry=_registry())
    result, _ = _deliver([*results, _failed('anything')], done)
    assert result['cron_alert_delivery_decision'] == 'send'
    return result['text']


def test_each_proven_goal_has_its_line():
    start = '2027-01-04T09:00:00-05:00'
    event = ToolResult('event', 'calendar_list', 'completed', {
        'provider_id': 'cal', 'start': 'a', 'end': 'b', 'result_count': 1, 'window_complete': True, 'has_more': False,
        'results': [{'id': 'e1', 'summary': 'Zahnarzt', 'start': {'dateTime': start}}]})
    mail = _search(NEWS, {**NEWS, 'id': 'm3'}, identity='found', query='bill')
    text = _beside_an_open_search([mail, event], _found('mail', '/results/0/subject', NEWS['subject']),
                                  _found('twin', '/results/1/subject', NEWS['subject']),
                                  _found('event', '/results/0/start/dateTime', start, 'event'),
                                  _found('flag', '/window_complete', True, 'event'))
    assert f"“{NEWS['subject']}”" in text and f'目標 event: “{start}”' in text
    # The same words in another mail, and a proof without words, are not dropped either.
    assert f"目標 twin: “{NEWS['subject']}”" in text and '目標 flag' in text


def test_more_than_five_proven_mails_are_all_in_the_message():
    subjects = [f'Rechnung 請求書 {number}' for number in range(8)]
    mail = _search(*({**NEWS, 'id': f'b{number}', 'subject': subject} for number, subject in enumerate(subjects)),
                   identity='found', query='bill')
    text = _beside_an_open_search([mail], *(_found(f'g{number}', f'/results/{number}/subject', subject)
                                            for number, subject in enumerate(subjects)))
    assert all(f'“{subject}”' in text for subject in subjects)


def test_zero_hits_count_without_the_mark_only_if_the_search_was_read_to_its_end():
    plain = {key: value for key, value in _update().items() if key != 'not_there'}
    for results, sent in (([_search()], True), ([_search(more='two')], False)):
        result, _ = _deliver(results, _close(results, plain))
        assert (result.get('cron_alert_delivery_decision') == 'send') is sent
        assert (result.get('cron_report_failed') is True) is not sent
