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
