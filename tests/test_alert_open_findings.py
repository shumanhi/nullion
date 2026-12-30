"""When an alert run with open findings may still be decided."""
import json
from types import SimpleNamespace

import pytest

from nullion.cron_delivery import _apply_cron_alert_delivery_policy, _match_beside_unread_mail, _open_alert_findings
from nullion.tools import ToolResult

JOB = SimpleNamespace(artifact_delivery_options={'alert_delivery_mode': 'verified_matches_only'})
OPEN = {'required': True, 'status': 'pending', 'kind': 'fact', 'description': 'New events'}
DONE = {'required': True, 'status': 'verified', 'kind': 'read_coverage', 'description': 'Sources'}
RUN = {'response_fulfilled': False, '_cron_public_sources_only': True}


@pytest.mark.parametrize('run, rows, expected', [
    ({}, [OPEN, DONE], ('New events',)),
    # The saved task still asks for work that the plan's findings don't show.
    ({'cron_completion_required': True, 'cron_remaining_work': ['Update the list']}, [OPEN, DONE], ()),
    ({'cron_completion_continuation_failed': True}, [OPEN, DONE], ()),
    ({'cron_composer_completion_claim': False}, [OPEN, DONE], ()),
    ({'_cron_public_sources_only': False}, [OPEN, DONE], ()),
    ({'_cron_public_sources_only': None}, [OPEN, DONE], ()),
    ({'reached_iteration_limit': True}, [OPEN, DONE], ()),
    ({'model_timed_out': True}, [OPEN, DONE], ()),
    ({'cron_source_verification_required': True}, [OPEN, DONE], ()),
    ({}, [{**OPEN, 'status': 'blocked'}], ()),
    ({}, [OPEN, {**DONE, 'status': 'pending'}], ()),
    ({}, [DONE], ()),
])
def test_only_open_findings_of_a_finished_public_check_are_decided(run, rows, expected):
    checkpoint = {'outcomes': dict(enumerate(rows))}
    assert _open_alert_findings(JOB, {**RUN, **run}, checkpoint) == expected
    assert _open_alert_findings(SimpleNamespace(artifact_delivery_options={}), {**RUN, **run}, checkpoint) == ()


def _mail(unread):
    """Two messages of one group. The second one could not be read."""
    messages = [{'id': 'a', 'status': 'completed', 'output': {'message': {'id': 'a', 'body': '電気代 5,300円 1月9日まで'}}},
                {'id': 'b', 'status': 'failed', 'output': {}}]
    return ToolResult('mail', 'email_read', 'failed' if unread else 'completed',
                      {'result_kind': 'email_message_batch', 'messages': messages if unread else messages[:1]},
                      'Partly read' if unread else None)


def _proof(mail):
    from nullion.request_outcomes import _receipt

    pointer = '/messages/0/output/message/body'
    return {**OPEN, 'evidence': [{'invocation_id': 'mail', 'json_pointer': pointer, 'receipt': _receipt(mail),
                                  'value': mail.output['messages'][0]['output']['message']['body']}]}


@pytest.mark.parametrize('unread, run, extra, expected', [
    (True, {}, [], True),
    (False, {}, [], False),
    # A finding without proof keeps the whole check open.
    (True, {}, [{**OPEN, 'evidence': []}], False),
    (True, {}, [{**DONE, 'evidence': [{}]}], False),
    # Nor is a reference that the plan only noted down.
    (True, {}, [{**OPEN, 'evidence': [{'invocation_id': 'mail', 'json_pointer': '/messages/0/output/message/body',
                                       'value': '電気代 5,300円 1月9日まで'}]}], False),
    (True, {'reached_iteration_limit': True}, [], False),
    (True, {'cron_source_verification_required': True}, [], False),
])
def test_a_match_beside_unread_mail_needs_proof_for_every_finding(unread, run, extra, expected):
    mail = _mail(unread)
    result = {**RUN, '_cron_public_sources_only': False, 'tool_results': [mail], **run}
    assert _match_beside_unread_mail(JOB, result, {'outcomes': dict(enumerate([_proof(mail), *extra]))}) is expected


@pytest.mark.parametrize('reason, sent', [('verified_match', True), ('no_verified_match', False), ('insufficient_evidence', False)])
def test_unread_mail_never_ends_as_nothing_found(reason, sent):
    import json

    mail, prompts = _mail(True), []

    class Provider:
        def create(self, **kwargs):
            prompts.append(kwargs['messages'][0]['content'][0]['text'])
            return {'content': [{'type': 'text', 'text': json.dumps(
                {'decision': 'send' if reason == 'verified_match' else 'silent', 'reason': reason})}]}

    job = SimpleNamespace(id='job', task='未払いの請求', delivery_channel='telegram', delivery_target='1',
                          artifact_delivery_options=JOB.artifact_delivery_options)
    result = {**RUN, '_cron_public_sources_only': False, 'tool_results': [mail], 'text': '電気代 5,300円'}
    _apply_cron_alert_delivery_policy(job, result, model_client=Provider(),
                                      workflow_checkpoint={'outcomes': {'due': _proof(mail)}})
    assert '1月9日まで' in prompts[0].split('Exact source fields selected during this run', 1)[1].split('Verified compact', 1)[0]
    assert result['response_fulfilled'] is sent and bool(result.get('cron_report_failed')) is not sent
    assert (result['cron_alert_delivery_decision'] == 'send') is sent


@pytest.mark.parametrize('reason, goals, sent', [
    # Everything was proven, but the decision can't tell. The person gets what was found, never the run's own "nothing due".
    ('insufficient_evidence', [], True), ('no_verified_match', [], False), ('insufficient_evidence', [OPEN], False),
    # A weaker model can answer in prose, or the call can fail. Neither throws the finished check away.
    ('prose', [], True), ('failed call', [], True)])
def test_a_proven_check_that_stays_undecided_shows_what_it_found(reason, goals, sent):
    mail, prompts = _mail(False), []

    def create(**request):
        prompts.append(request['messages'][0]['content'][0]['text'])
        assert request['system'].startswith('Classify delivery for a scheduled alert whose check is finished.')
        assert 'something missing that should be there' in request['system']
        assert "absence_verified is false, that doesn't mean" in request['system']
        if reason == 'failed call':
            raise TimeoutError
        text = 'たぶん不要です。' if reason == 'prose' else json.dumps({'decision': 'silent', 'reason': reason})
        return {'content': [{'type': 'text', 'text': text}]}

    job = SimpleNamespace(id='job', task='未払いの請求', delivery_channel='telegram', delivery_target='1',
                          artifact_delivery_options=JOB.artifact_delivery_options)
    draft = '本日お支払いはありません。'
    due = {**_proof(mail), 'status': 'verified', 'description': '電気代の支払期限'}
    result = {'response_fulfilled': not goals, 'tool_results': [mail], 'text': draft, 'final_text': draft}
    _apply_cron_alert_delivery_policy(job, result, model_client=SimpleNamespace(create=create),
                                      workflow_checkpoint={'outcomes': dict(enumerate([due, *goals]))})
    assert (result.get('cron_alert_delivery_decision') == 'send') is sent
    assert bool(result.get('cron_report_failed')) is bool(goals)
    if prompts:
        shown = prompts[0].split('Goals of this run', 1)[1].split('Verified compact', 1)[0]
        assert '電気代の支払期限' in shown and '"status": "verified"' in shown
    if sent:
        assert draft not in result['text'] and '電気代の支払期限' in result['text'] and '“電気代 5,300円 1月9日まで”' in result['text']
        assert result['cron_alert_delivery_reason'] == 'insufficient_evidence' and result['response_fulfilled'] is True
        assert not result.get('cron_alert_delivery_policy_failed')
    elif not goals:
        assert result['text'] == ''


def test_the_decision_learns_when_a_proof_is_left_out():
    from nullion.cron_delivery import _cron_alert_selected_evidence, _run_goals, _undecided_alert_text

    mail = _mail(False)
    for shown in (True, False):
        if not shown:  # A text this long is never shown to the decision. One with private data isn't either.
            mail.output['messages'][0]['output']['message']['body'] *= 200
        checkpoint = {'outcomes': {'due': {**_proof(mail), 'status': 'verified'}}}
        goal, = _run_goals(checkpoint, _cron_alert_selected_evidence(checkpoint, [mail]))
        assert goal['proof_shown'] is shown and goal['status'] == 'verified'
        text = _undecided_alert_text(checkpoint, _cron_alert_selected_evidence(checkpoint, [mail]), [mail])
        assert '電気代' in text if shown else 'New events' in text and '電気代' not in text
        assert ('aren’t shown here' in text) is not shown


@pytest.mark.parametrize('quote, shown', [('電気代 5,300円', True), ('fixture-secret-value', False),
                                          ('refresh_token=fixture-secret-value', False)])
def test_a_quote_never_shows_what_is_hidden_in_its_mail(quote, shown):
    from nullion.cron_delivery import _cron_alert_selected_evidence, _undecided_alert_text

    mail, body = _mail(False), '電気代 5,300円\nrefresh_token=fixture-secret-value\n1月9日まで'
    mail.output['messages'][0]['output']['message']['body'] = body
    goal = _proof(mail)
    goal['evidence'][0].update(value=quote, offset=body.index(quote))
    checkpoint = {'outcomes': {'due': {**goal, 'status': 'verified'}}}
    selected = _cron_alert_selected_evidence(checkpoint, [mail])
    text = _undecided_alert_text(checkpoint, selected, [mail])
    assert text and 'fixture-secret-value' not in selected + text
    assert (quote in selected and quote in text) is shown


def test_an_undecided_message_is_no_earlier_alert_and_says_what_it_leaves_out():
    from nullion.cron_delivery import _UNDECIDED_NOTICE, _cron_prior_delivery_context, _open_parts_note

    job = SimpleNamespace(id='j', name='請求', delivery_channel='telegram', delivery_target='1',
                          artifact_delivery_options=JOB.artifact_delivery_options)
    rows = [{'cron_id': 'j', 'event_id': str(index), 'created_at': f'2026-12-2{index}T14:00:00+00:00', 'assistant_reply': text}
            for index, text in enumerate((f'請求\n\n{_UNDECIDED_NOTICE}\n\n“電気代”', '電気代は1月9日まで'))]
    store = SimpleNamespace(list_recent_conversation_events=lambda *_, **__: rows)
    context = _cron_prior_delivery_context(job, SimpleNamespace(store=store), 'telegram:1',
                                           run_context={'current_datetime': '2026-12-20T20:00:00+00:00', 'timezone': 'America/New_York'})
    assert [row['report'] for row in context['receipts']] == ['電気代は1月9日まで']
    assert '電気代”' in context['_undecided_today'][0] and len(context['_undecided_today']) == 1
    note = _open_parts_note([f'請求 {number}' for number in range(7)], heading='Checked')
    assert '請求 4' in note and '請求 5' not in note and 'and 2 more' in note


def test_the_same_undecided_message_goes_out_once_a_day():
    from nullion.cron_delivery import _cron_prior_delivery_context, scheduled_task_delivery_text

    job = SimpleNamespace(**vars(JOB) | {'id': 'j', 'name': '請求', 'delivery_channel': 'telegram', 'delivery_target': '1'})
    client = SimpleNamespace(create=lambda **_: {'content': [{'type': 'text', 'text': 'わかりません'}]})
    rows, sent = [], []
    for day, hour, passage in ((20, 14, None), (20, 15, None), (20, 16, '水道代'), (21, 14, None)):
        now = f'2026-12-{day}T{hour}:00:00+00:00'
        mail = _mail(False)
        if passage:
            mail.output['messages'][0]['output']['message']['body'] = passage
        context = _cron_prior_delivery_context(
            job, SimpleNamespace(store=SimpleNamespace(list_recent_conversation_events=lambda *_, **__: list(rows))), 'telegram:1',
            run_context={'current_datetime': now, 'timezone': 'America/New_York'})
        result = {'text': '下書き', 'response_fulfilled': True, 'tool_results': [mail],
                  '_cron_undecided_today': context.pop('_undecided_today'), 'cron_prior_delivery_history': context}
        _apply_cron_alert_delivery_policy(job, result, model_client=client, workflow_checkpoint={
            'outcomes': {'due': {**_proof(mail), 'status': 'verified'}}})
        sent.append(result['cron_alert_delivery_decision'] == 'send')
        assert bool(result.get('cron_report_failed')) is not sent[-1]
        if sent[-1]:
            rows.append({'cron_id': 'j', 'event_id': now, 'created_at': now,
                         'assistant_reply': scheduled_task_delivery_text(job, result['text']) + '\n\n⏱ 40 s'})
    assert sent == [True, False, True, True]


@pytest.mark.parametrize('case, reason, sent', [
    ('question', 'verified_match', True), ('question', 'no_verified_match', False), ('question', 'insufficient_evidence', False),
    # The run can hand in nothing or other words. Only the saved ones are sent.
    ('empty', 'no_verified_match', False), ('empty', 'verified_match', True), ('other words', 'verified_match', True),
    # A planned finding or a failed read still needs a source, and so does a job that has to find out what to write.
    ('finding', None, False), ('failed read', None, False), ('no field', None, False), ('no fixed words', None, False),
    ('no field, empty', None, False)])
def test_a_job_that_reads_no_source_is_decided_by_its_day(case, reason, sent):
    calls = []

    def create(**request):
        calls.append(request)
        return {'content': [{'type': 'text', 'text': json.dumps(
            {'decision': 'send' if reason == 'verified_match' else 'silent', 'reason': reason or 'insufficient_evidence'})}]}

    words = '今週は何をしますか？'
    condition = {'no fixed words': {'fixed_message': ''}, 'no field': {}, 'no field, empty': {}}.get(case, {'fixed_message': words})
    job = SimpleNamespace(artifact_delivery_options={**JOB.artifact_delivery_options, **condition}, id='j', name='週の予定',
                          task='祝日以外に「今週は何をしますか？」と聞く')
    empty = case.endswith('empty')
    text = 'The run ended without an answer.' if empty else '今日は晴れです。' if case == 'other words' else words
    result = {'text': text, 'final_text': text, 'response_fulfilled': not empty, 'cron_report_partial': True, 'tool_results': (
        [ToolResult('r', 'browser_read_pages', 'failed', {}, 'x')] if case == 'failed read' else []),
        'response_presentation': {'empty_answer': empty}}
    _apply_cron_alert_delivery_policy(job, result, model_client=SimpleNamespace(create=create),
                                      workflow_checkpoint={'outcomes': {'a': OPEN} if case == 'finding' else {}})
    assert len(calls) == (1 if reason or case == 'failed read' else 0)
    assert ('read no source' in str(calls)) is bool(reason)
    assert (result['text'] == words and result['response_fulfilled'] is True and result.get('cron_alert_delivery_decision') == 'send') is sent
    silent = reason == 'no_verified_match'
    assert bool(result.get('cron_report_failed')) is not (sent or silent)
    assert not silent or result['text'] == '' and result['response_fulfilled'] is True
    assert not (empty and reason) or 'cron_report_partial' not in result


@pytest.mark.parametrize('change, kept', [
    ({'schedule': '0 8 * * 1'}, True), ({'task': '店の値段を見る'}, False),
    ({'task': '店の値段を見る', 'artifact_delivery_options': {'requires_attachment_delivery': False}}, False),
    ({'task': '別の質問', 'artifact_delivery_options': {'fixed_message': '何をしますか？'}}, True)])
def test_new_instructions_drop_the_fixed_message_until_it_is_set_again(tmp_path, monkeypatch, change, kept):
    from nullion import crons
    from nullion.tools import _saved_delivery_options

    monkeypatch.setenv('NULLION_HOME', str(tmp_path))
    job = crons.add_cron('週の予定', '0 9 * * 1', '質問', artifact_delivery_options={
        'alert_delivery_mode': 'verified_matches_only', 'fixed_message': '質問'})
    if options := change.get('artifact_delivery_options'):
        change = {**change, 'artifact_delivery_options': {**_saved_delivery_options(job, change), **options}}
    options = crons.update_cron(job.id, **change).artifact_delivery_options
    assert options['alert_delivery_mode'] == 'verified_matches_only' and ('fixed_message' in options) is kept


def test_a_new_job_says_when_it_sends_and_an_update_keeps_what_is_saved():
    from nullion.tools import _default_input_schema_for_tool

    new, changed = (_default_input_schema_for_tool(name) for name in ('create_cron', 'update_cron'))
    # The model is asked for the options. A program may still create a job without them, which then reports on each run.
    from nullion.tool_repair_contract import missing_required_arguments

    assert 'artifact_delivery_options' in new['required'] and missing_required_arguments(new, {}) == ['name', 'schedule', 'task']
    assert set(new['properties']['artifact_delivery_options']['required']) == {'alert_delivery_mode', 'fixed_message'}
    assert 'required' not in changed['properties']['artifact_delivery_options']


def test_the_check_is_told_that_a_match_can_be_something_that_does_not_apply(monkeypatch):
    from nullion import cron_delivery

    monkeypatch.setattr(cron_delivery, '_cron_alert_selected_evidence', lambda *args: '[{"json_pointer":"/pages/0/text","value":"残席あり","source":{}}]')
    calls = []
    client = SimpleNamespace(create=lambda **call: calls.append(call) or {
        'content': [{'type': 'text', 'text': '{"decision":"send","reason":"verified_match"}'}], 'stop_reason': 'end_turn'})
    result = {'text': '残席あり', 'final_text': '残席あり', 'response_fulfilled': True, 'tool_results': []}
    cron_delivery._apply_cron_alert_delivery_policy(JOB, result, model_client=client)
    assert 'something does not apply' in calls[0]['system'] and result['cron_alert_delivery_decision'] == 'send'
