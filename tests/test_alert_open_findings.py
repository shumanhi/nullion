"""When an alert run with open findings may still be decided."""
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
