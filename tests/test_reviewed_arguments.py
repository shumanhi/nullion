"""An approval is bound to the exact arguments, including the parts that its card hides."""
import copy
import json

import pytest

from nullion.redaction import redact_value
from nullion.reviewed_arguments import (FINGERPRINT_KEY, approved_arguments, reviewed_arguments_context,
                                        same_requested_arguments, same_reviewed_arguments)

FIRST = {'command': 'run --password=hunter2222', 'network_mode': 'approved_only', 'approved_targets': ['https://a.example/*']}
SECOND = {**FIRST, 'command': 'run --password=hunter3333'}


def saved(arguments, tool='terminal_exec', salt='orchestrator-1234567'):
    # Approvals are compared again after they were saved and masked once more.
    return redact_value(json.loads(json.dumps(reviewed_arguments_context(tool, arguments, salt=salt))))


def test_the_hidden_part_is_not_saved_but_still_counts():
    context = saved(FIRST)
    assert 'hunter2222' not in json.dumps(context)
    assert redact_value(FIRST) == redact_value(SECOND)
    assert same_reviewed_arguments(context, 'terminal_exec', FIRST)
    for other in (SECOND, context['tool_arguments'], {**FIRST, 'network_mode': 'full'}):
        assert not same_reviewed_arguments(context, 'terminal_exec', other)


def test_a_saved_request_is_found_without_its_network_setting():
    context = saved(FIRST)
    assert same_requested_arguments(context, 'terminal_exec', {'command': FIRST['command']})
    assert not same_requested_arguments(context, 'terminal_exec', {'command': SECOND['command']})


@pytest.mark.parametrize('tool,arguments,original', [
    ('terminal_exec', FIRST, {'command': FIRST['command']}),
    ('email_send', {'to': ['a@example.com'], 'body': 'password: hunter2222'}, None),
    ('other', {'rows': [{'note': 'token=abcdefgh1'}, 'plain'], 'count': 2}, None),
])
def test_the_original_text_is_restored_or_nothing_runs(tool, arguments, original):
    context = saved(arguments, tool)
    assert approved_arguments(context, tool, [original or copy.deepcopy(arguments)]) == arguments
    assert approved_arguments(context, tool) is None
    changed = json.loads(json.dumps(original or arguments).replace('hunter2222', 'hunter3333').replace('abcdefgh1', 'abcdefgh2'))
    assert approved_arguments(context, tool, [changed]) is None


def test_older_masked_approvals_are_refused_and_plain_ones_still_work():
    masked = {'tool_arguments': redact_value(FIRST)}
    assert approved_arguments(masked, 'terminal_exec', [FIRST]) is None
    assert not same_reviewed_arguments(masked, 'terminal_exec', FIRST)
    plain = {'tool_arguments': {'command': 'ls'}}
    assert approved_arguments(plain, 'terminal_exec') == {'command': 'ls'}
    assert FINGERPRINT_KEY not in saved({'command': 'ls'})


def test_text_that_only_looks_masked_can_still_be_approved():
    arguments = {'command': 'printf "[redacted]"'}
    assert approved_arguments(saved(arguments), 'terminal_exec') == arguments


def test_a_refreshed_approval_drops_the_fingerprint_of_the_earlier_draft():
    from nullion.approvals import create_approval_request
    from nullion.tools import _refresh_pending_approval_request
    first = create_approval_request('web:one', 'allow_boundary', 'x', context=saved(FIRST))
    plain = saved({'command': 'ls'})
    updated = _refresh_pending_approval_request(first, context=plain, resource='x')
    assert same_reviewed_arguments(updated.context, 'terminal_exec', {'command': 'ls'})


@pytest.mark.parametrize('mode,revoked', [('once', True), ('always', False)])
def test_a_refusal_runs_nothing_closes_the_scheduled_run_and_ends_a_single_use_approval(tmp_path, monkeypatch, mode, revoked):
    from datetime import UTC, datetime
    from nullion import approval_resume
    from nullion.approvals import ApprovalStatus, create_approval_request, create_permission_grant
    from nullion.chat_operator import execute_approved_tool_call_from_approval_context
    from nullion.runtime import bootstrap_persistent_runtime
    from nullion.tools import ToolRegistry
    from dataclasses import replace
    runtime = bootstrap_persistent_runtime(tmp_path / 'runtime.db')
    approval = replace(create_approval_request('web:one', 'use_tool', 'email_send', context={
        'tool_name': 'email_send', 'approval_invocation_id': 'send', 'decision_mode': mode,
        'tool_arguments': redact_value({'body': 'password: hunter2222'})}), status=ApprovalStatus.APPROVED)
    runtime.store.add_approval_request(approval)
    grant = create_permission_grant(approval_id=approval.approval_id, principal_id='web:one',
        permission='tool:email_send', granted_by='fixture', granted_at=datetime.now(UTC))
    runtime.store.add_permission_grant(grant)
    settled = []
    monkeypatch.setattr(approval_resume, 'settle_scheduled_action', lambda *args, **kwargs: settled.append(args[1:]))
    result = execute_approved_tool_call_from_approval_context(
        runtime, approval.approval_id, tool_registry=ToolRegistry(), resume_claim_owned=True)
    assert result.status == 'failed' and result.output['executed'] is False and 'Ask for it again' in result.error
    assert settled == [(approval, result)]
    assert (runtime.store.get_permission_grant(grant.grant_id).revoked_at is not None) is revoked
