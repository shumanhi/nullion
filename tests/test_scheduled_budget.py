from datetime import UTC, datetime
from dataclasses import replace
from pathlib import Path

import pytest

from nullion import crons
from nullion.agent_orchestrator import TurnResult
from nullion.agent_turn_limits import max_iterations_from_resume_token
from nullion.approval_decisions import approve_request_with_mode
from nullion.cron_execution_tools import CronConnectorScopeDecision
from nullion.runtime import bootstrap_persistent_runtime
from nullion.scheduled_budget import (
    job_binding, store_scheduled_budget_approval, restore_result, resume_scheduled_budget_approval,
)
from nullion.tools import ToolResult


def saved(tmp_path, monkeypatch):
    monkeypatch.setenv('NULLION_HOME', str(tmp_path/'home'))
    monkeypatch.setenv('NULLION_DATA_DIR', str(tmp_path/'data'))
    monkeypatch.setattr(crons, '_RUNTIME_DB_PATH', tmp_path/'runtime.db')
    runtime = bootstrap_persistent_runtime(tmp_path/'runtime.db')
    job = crons.CronJob('selected', '確認', '* * * * *', '残りの記録を確認。',
        delivery_channel='web', delivery_target='web:selected')
    crons.save_crons([job])
    row = ToolResult('source-1', 'opaque_read', 'completed', {'value': 7})
    action = ToolResult('write-1', 'opaque_write', 'completed', {'action_receipt': {'object_id': 'kept'}})
    (tmp_path/'prepared.html').write_text('<!doctype html><html><body>Selected value: 7.</body></html>')
    turn = TurnResult('turn-1', 'Selected value: 7.', tool_results=[row, action], reached_iteration_limit=True,
        response_fulfilled=False, work_usage={'model_calls': 4},
        artifacts=[str(tmp_path/'prepared.html')],
        messages_snapshot=[{'role': 'user', 'content': '選択した記録を確認。'}],
        invocation_metadata={'source-1': {'arguments': {'id': 'selected'}, 'tool_use_id': 'source'}},
        completed_invocation_signatures=['write-signature'], completed_action_results={'write-signature': action},
        completed_read_results={'source-signature': row})
    from nullion.agent_turn.state import _CompletionReviewHandoff
    from nullion.completion_pipeline import capture_recovery
    from nullion.execution_outcome import prepare_answer
    recovery = capture_recovery({'conversation_id': 'web:selected', 'principal_id': 'web:selected',
        'completion_review_count': 2, 'completion_composition_count': 1,
        'completion_review_progress_fingerprints': ['selected-proof']}, job.task)
    turn.completion_review_handoff = _CompletionReviewHandoff({}, recovery_checkpoint=recovery)
    turn.prepared_answer = prepare_answer(job.task, turn.final_text, turn.tool_results, turn.artifacts)
    ident = store_scheduled_budget_approval(runtime, job=job, original_job_binding=job_binding(job),
        conversation_id='web:selected', result=turn, max_iterations=4,
        flow_context={'scheduled_task_run': True, 'browser_session_id': 'saved-tab'},
        connector_scope=CronConnectorScopeDecision(valid=True), tool_names=['opaque_read', 'opaque_write'])
    return runtime, job, ident


def approve(runtime, ident):
    approve_request_with_mode(runtime, approval_id=ident, mode='limit_2x', source='fixture')
    runtime.checkpoint()
    return runtime.store.get_suspended_turn(ident)


@pytest.mark.parametrize('acknowledged', [True, False])
def test_rejected_continuation_status_uses_approval_origin_once(acknowledged):
    from types import SimpleNamespace
    from nullion.delivery_acknowledgement import UnconfirmedDelivery
    from nullion.scheduled_budget import _deliver_continuation_status

    job = crons.CronJob('selected', '確認', '* * * * *', '確認する。',
        delivery_channel='telegram', delivery_target='99')
    sends, events = [], []
    result = {'reason': 'scheduled_continuation_not_started', 'text': 'La tarea cambió.'}

    def send(job, channel, target, text, *, exact_artifact_paths):
        sends.append((channel, target, text, exact_artifact_paths))
        if not acknowledged:
            raise UnconfirmedDelivery()
        return True

    callbacks = SimpleNamespace(send_platform_delivery=send,
        record_event=lambda event, *args, **details: events.append((event, details)))
    status = _deliver_continuation_status(job, 'telegram:42', result, callbacks)
    assert sends == [('telegram', '42', result['text'], ())]
    assert status['cron_failure_notice_sent'] is status['cron_user_output_delivered'] is acknowledged
    assert events == [('cron.continuation.not_started', {'reason': result['reason'], 'notice_delivered': acknowledged})]
    if not acknowledged:
        assert status['cron_delivery_progress']['status'] == 'unknown'


def test_checkpoint_survives_restart_and_retains_actions_reads_and_browser_scope(tmp_path, monkeypatch):
    runtime, job, ident = saved(tmp_path, monkeypatch)
    approve(runtime, ident)
    restarted = bootstrap_persistent_runtime(runtime.checkpoint_path)
    suspended = restarted.store.get_suspended_turn(ident)
    assert max_iterations_from_resume_token(suspended.resume_token) == 4
    checkpoint = suspended.resume_token['scheduled_execution']
    restored = restore_result(checkpoint['result'], suspended.messages_snapshot)
    recovery = restored.completion_review_handoff.recovery_checkpoint
    assert recovery.attempts == 2 and recovery.compositions == 1 and recovery.progress == ('selected-proof',)
    from nullion.execution_outcome import owned_prepared_answer
    assert owned_prepared_answer(restored, job.task) is not None
    assert restored.completed_action_results['write-signature'].output['action_receipt']['object_id'] == 'kept'
    assert restored.completed_read_results['source-signature'].output['value'] == 7
    assert restored.invocation_metadata['source-1']['arguments'] == {'id': 'selected'}
    assert restored.artifacts == [str(tmp_path/'prepared.html')]
    assert Path(restored.artifacts[0]).read_text() == '<!doctype html><html><body>Selected value: 7.</body></html>'
    assert checkpoint['tool_names'] == ['opaque_read', 'opaque_write']
    assert checkpoint['connector_scope']['write_tool_names'] == []
    assert checkpoint['flow_context']['browser_session_id'] == 'saved-tab'
    calls = []
    restarted.scheduled_budget_runner = lambda current, continuation: calls.append(continuation) or {'cron_delivery_status': 'saved'}
    assert resume_scheduled_budget_approval(restarted, suspended) is None
    assert resume_scheduled_budget_approval(restarted, suspended) is None
    assert len(calls) == 1 and calls[0].max_iterations == 4
    assert crons.get_cron(job.id).enabled and crons.get_cron(job.id).schedule == job.schedule
    assert crons.get_cron(job.id).last_result == 'ok'


def test_approved_delivery_keeps_its_acknowledgement_when_terminal_status_is_busy(tmp_path, monkeypatch):
    import sqlite3
    import time

    from nullion.approval_resume import approval_resume_claimed
    from nullion.cron_scheduler_state import leases, load_jobs
    from nullion.runtime_checkpoints import wait_runtime_checkpoints

    runtime, job, identity = saved(tmp_path, monkeypatch)
    suspended = approve(runtime, identity)
    calls = []
    blocking = sqlite3.connect(runtime.checkpoint_path)

    def run(current, continuation):
        calls.append(current.id)
        blocking.execute('BEGIN IMMEDIATE')
        return {'cron_delivery_status': 'sent', 'execution_outcome': {'execution_succeeded': True}}

    runtime.scheduled_budget_runner = run
    try:
        assert resume_scheduled_budget_approval(runtime, suspended) is None
        assert calls == [job.id] and approval_resume_claimed(runtime, identity)
        assert runtime.store.get_suspended_turn(identity) is None
        assert resume_scheduled_budget_approval(runtime, suspended) is None
        assert calls == [job.id]
    finally:
        blocking.rollback()
        blocking.close()

    deadline = time.monotonic() + 5
    while load_jobs(runtime.checkpoint_path)[0].last_result != 'ok' or job.id in leases(runtime.checkpoint_path):
        assert time.monotonic() < deadline
        time.sleep(.03)
    assert wait_runtime_checkpoints(runtime)
    restarted = bootstrap_persistent_runtime(runtime.checkpoint_path)
    assert restarted.store.get_suspended_turn(identity) is None
    assert approval_resume_claimed(restarted, identity)


@pytest.mark.parametrize('mutation', ['task', 'workspace', 'delivery', 'run', 'disabled', 'snapshot', 'evidence', 'budget', 'denied', 'deleted'])
def test_changed_denied_or_superseded_checkpoint_never_executes(tmp_path, monkeypatch, mutation):
    runtime, job, ident = saved(tmp_path, monkeypatch)
    suspended = approve(runtime, ident)
    if mutation == 'task': job.task = 'otro objetivo'
    if mutation == 'workspace': job.workspace_id = 'other'
    if mutation == 'delivery': job.delivery_target = 'web:other'
    if mutation == 'run': job.last_run = datetime.now(UTC).isoformat()
    if mutation == 'disabled': job.enabled = False
    if mutation in {'task', 'workspace', 'delivery', 'run', 'disabled'}: crons.save_crons([job])
    if mutation == 'deleted': crons.save_crons([], allow_empty=True)
    if mutation == 'snapshot': suspended.messages_snapshot.append({'role': 'user', 'content': 'Different scope'})
    if mutation == 'evidence': suspended.resume_token['scheduled_execution']['result']['tool_results'][0]['output']['value'] = 99
    if mutation == 'budget': suspended.resume_token['max_iterations'] = 999
    if mutation == 'denied':
        from nullion.approvals import ApprovalStatus
        runtime.store.add_approval_request(replace(runtime.store.get_approval_request(ident), status=ApprovalStatus.DENIED))
    calls = []
    runtime.scheduled_budget_runner = lambda *a: calls.append(a)
    assert resume_scheduled_budget_approval(runtime, suspended)
    assert not calls


def test_approval_progress_is_public_and_numbered(tmp_path, monkeypatch):
    runtime, _, ident = saved(tmp_path, monkeypatch)
    from nullion.telegram_app import _approval_card_text
    card = _approval_card_text(runtime.store.get_approval_request(ident))
    assert 'Its message was sent first.' in card
    assert '1. Continue' in card and '2. Stop' in card and '3. ' not in card
    assert 'source-1' not in card and 'saved-tab' not in card and 'write-signature' not in card


def test_continue_and_stop_replies_match_the_new_card(tmp_path, monkeypatch):
    from dataclasses import replace
    from nullion import telegram_app, web_app
    from nullion.agent_turn_limits import limit_extension_mode_for_request

    runtime, _, ident = saved(tmp_path, monkeypatch)
    card = runtime.store.get_approval_request(ident)
    older = replace(card, context={key: value for key, value in card.context.items() if key != 'one_portion'})
    assert limit_extension_mode_for_request(card, 'limit_5x') == 'limit_1x'
    assert limit_extension_mode_for_request(older, 'limit_5x') == 'limit_5x'
    for approval, action, mode, expected in ((card, 'approve', 'limit_1x', 'one more portion'), (card, 'deny', None, 'Stopped.'),
                                             (older, 'approve', 'limit_5x', '5X budget')):
        assert expected in web_app._approval_confirmation_text_for_web(approval, action=action, mode=mode)
    assert [label for label, _ in telegram_app._approval_card_actions(card)] == ['Continue', 'Stop']
    assert [label for label, _ in telegram_app._approval_card_actions(older)] == ['2x', '5x', '10x', 'Deny']


@pytest.mark.parametrize('spent,continued,closed', [(1_499_999, 0, False), (1_500_000, 0, True), (2_000_000, 1_500_000, False),
                                                    (3_000_000, 1_500_000, True)])
def test_a_job_closes_when_one_portion_of_tokens_is_used(monkeypatch, spent, continued, closed):
    from nullion.research_budget import ResearchBudget

    monkeypatch.delenv('NULLION_JOB_TOKENS', raising=False)
    for scheduled in (True, False):
        budget = ResearchBudget(scheduled=scheduled, active=True, continued_from={'tokens': continued})
        budget.spent['tokens'] = spent
        assert budget.past_job_tokens() is (scheduled and closed)
        if scheduled:
            budget.activate()
            assert budget.writing() is closed and bool(budget.job_portion()['reason']) is closed and budget.job_reading_closed() is closed


def test_a_new_card_replaces_the_older_one_of_the_same_job(tmp_path, monkeypatch):
    from nullion.scheduled_budget import _close_older_cards

    runtime, job, ident = saved(tmp_path, monkeypatch)
    _close_older_cards(runtime, 'another-job')
    assert runtime.store.get_approval_request(ident).status.value == 'pending'
    _close_older_cards(runtime, job.id)
    assert runtime.store.get_approval_request(ident).status.value == 'denied'
    assert runtime.store.get_suspended_turn(ident) is None


def test_a_card_the_person_has_stays_the_only_one_and_continues_from_the_newest_progress(tmp_path, monkeypatch):
    from nullion.scheduled_budget import ContinuationCard

    runtime, job, ident = saved(tmp_path, monkeypatch)
    card = ContinuationCard(runtime, job.id, lambda state: None)
    card.mark_shown(ident)
    result = restore_result(runtime.store.get_suspended_turn(ident).resume_token['scheduled_execution']['result'],
                            runtime.store.get_suspended_turn(ident).messages_snapshot)
    job = replace(job, last_run=datetime.now(UTC).isoformat())
    crons.save_crons([job])
    result.final_text = 'Neuer Stand'
    newer = store_scheduled_budget_approval(runtime, job=job, original_job_binding=job_binding(job), conversation_id='web:selected',
        result=result, max_iterations=4, flow_context={}, connector_scope=CronConnectorScopeDecision(valid=True), tool_names=['opaque_read'])
    assert newer == ident and card.was_shown(ident)
    # The saved state survives a restart, and Continue starts the newest run.
    restarted = bootstrap_persistent_runtime(runtime.checkpoint_path)
    assert [row.approval_id for row in restarted.store.list_approval_requests() if row.status.value == 'pending'] == [ident]
    calls = []
    restarted.scheduled_budget_runner = lambda job, resume, **kwargs: calls.append(resume.checkpoint['result']['final_text']) or {'cron_delivery_status': 'saved'}
    approve(restarted, ident)
    assert resume_scheduled_budget_approval(restarted, restarted.store.get_suspended_turn(ident)) is None and calls == ['Neuer Stand']


def test_a_delivered_message_closes_an_older_card(tmp_path, monkeypatch):
    from nullion.scheduled_budget import ContinuationCard

    runtime, job, ident = saved(tmp_path, monkeypatch)
    ContinuationCard(runtime, 'another-job', lambda state: None).withdraw()
    assert runtime.store.get_approval_request(ident).status.value == 'pending'
    ContinuationCard(runtime, job.id, lambda state: None).withdraw()
    restarted = bootstrap_persistent_runtime(runtime.checkpoint_path)
    assert restarted.store.get_approval_request(ident).status.value == 'denied' and restarted.store.get_suspended_turn(ident) is None


def test_busy_run_can_retry_without_spending_the_approval(tmp_path, monkeypatch):
    runtime, job, ident = saved(tmp_path, monkeypatch)
    suspended = approve(runtime, ident)
    calls = []
    runtime.scheduled_budget_runner = lambda *a: calls.append(a) or {'cron_delivery_status': 'saved'}
    # A different thread/process owns this lease; do not reenter its thread-local token.
    from nullion.sqlite_connections import sqlite_connection
    from nullion.cron_scheduler_state import expiry, connection
    import os
    with connection(runtime.checkpoint_path) as c:
        c.execute('INSERT INTO cron_execution_leases VALUES (?,?,?)', (job.id, f'manual:{os.getpid()}:fixture', expiry()))
    assert 'already running' in resume_scheduled_budget_approval(runtime, suspended)
    assert not calls
    with sqlite_connection(runtime.checkpoint_path) as c:
        c.execute('DELETE FROM cron_execution_leases')
    assert resume_scheduled_budget_approval(runtime, suspended) is None and len(calls) == 1


def test_checkpoint_failure_never_publishes_a_usable_budget_approval(tmp_path, monkeypatch):
    from nullion.agent_turn_limits import store_budget_approval
    runtime = bootstrap_persistent_runtime(tmp_path/'runtime.db')
    def fail(self):
        raise OSError('fixture disk failure')
    monkeypatch.setattr(type(runtime), 'checkpoint', fail)
    with pytest.raises(OSError, match='disk failure'):
        store_budget_approval(runtime, conversation_id='web:selected', message='確認。',
            messages_snapshot=[], current_max_iterations=4, tool_result_count=2)
    approvals = runtime.store.list_approval_requests()
    assert len(approvals) == 1 and approvals[0].status.value == 'denied'
    assert runtime.store.get_suspended_turn(approvals[0].approval_id) is None


@pytest.mark.parametrize('result,expected', [
    ({'suspended_for_approval': True}, 'waiting_for_approval'),
    ({'cron_run_cancelled': True}, 'cancelled'),
    ({'execution_outcome': {'status': 'partially_succeeded', 'execution_succeeded': False}}, 'partial_success'),
    ({'cron_delivery_failed': True, 'reason': 'platform_rejected'}, 'error: platform_rejected'),
    ({'execution_outcome': {'execution_succeeded': False}}, 'error: scheduled task incomplete'),
    ({'cron_delivery_partial_success': True}, 'partial_success'),
    ({'execution_outcome': {'execution_succeeded': True}}, 'ok'),
    ({'execution_outcome': 'invalid'}, 'error: invalid execution outcome'),
    ({'reached_iteration_limit': True}, 'error: cron_run_reached_iteration_limit'),
])
def test_all_scheduled_entrypoints_share_one_outcome_policy(result, expected):
    from nullion.cron_scheduler_state import execution_result_label
    assert execution_result_label(result) == expected


def test_manual_tool_reports_budget_approval_instead_of_iteration_failure(tmp_path, monkeypatch):
    from nullion.tools import _build_run_cron_handler, ToolInvocation
    runtime, job, ident = saved(tmp_path, monkeypatch)
    result = _build_run_cron_handler(lambda _: {'suspended_for_approval': True,
        'approval_id': ident, 'reached_iteration_limit': True,
        'execution_outcome': {'execution_succeeded': False},
        'cron_delivery_status': 'paused_for_approval'})(
            ToolInvocation('selected-run', 'run_cron', 'workspace:workspace_admin', {'id': job.id}))
    assert result.status == 'denied'
    assert result.output['reason'] == 'approval_required'
    assert result.output['approval_id'] == ident
    assert crons.get_cron(job.id).last_result == 'waiting_for_approval'


def test_manual_tool_keeps_delivered_partial_work_without_marking_it_failed(tmp_path, monkeypatch):
    from nullion.tools import _build_run_cron_handler, ToolInvocation
    runtime, job, _ = saved(tmp_path, monkeypatch)
    result = _build_run_cron_handler(lambda _: {'reached_iteration_limit': True,
        'execution_outcome': {'status': 'partially_succeeded', 'execution_succeeded': False},
        'cron_delivery_status': 'partial_success'})(
            ToolInvocation('selected-run', 'run_cron', 'workspace:workspace_admin', {'id': job.id}))
    assert result.status == 'completed'
    assert crons.get_cron(job.id).last_result == 'partial_success'


def _alert_budget(mode='verified_matches_only', *, scheduled=True, effort='standard'):
    from nullion.research_budget import ResearchBudget, _current, prepare_model

    budget = ResearchBudget(effort=effort)
    budget.activate()
    token = _current.set(budget)
    try:
        prepare_model({'tool_flow_context': {'scheduled_task_run': scheduled, 'scheduled_alert_delivery_mode': mode},
                       'messages': [], 'tool_results': []})
    finally:
        _current.reset(token)
    return budget


@pytest.mark.parametrize('mode,scheduled,effort,reads,calls', [
    ('verified_matches_only', True, 'standard', 128, 16),
    ('verified_matches_only', True, 'focused', 128, 8),
    ('verified_matches_only', True, 'extended', 128, 32),
    ('verified_matches_only', True, 'exhaustive', 192, 64),
    ('report_each_run', True, 'standard', 128, 16),
    ('verified_matches_only', False, 'standard', 48, 16),
])
def test_a_job_gets_the_reads_it_needs_without_more_model_calls(monkeypatch, mode, scheduled, effort, reads, calls):
    monkeypatch.delenv('NULLION_RESEARCH_TOOL_CALLS', raising=False)
    budget = _alert_budget(mode, scheduled=scheduled, effort=effort)
    assert budget.limits() == {'native_calls': reads, 'model_calls': calls}


@pytest.mark.parametrize('mode,reason,required_action,phases', [
    ('verified_matches_only', 'native_call_limit', False, ['final_answer'] * 5),
    ('verified_matches_only', 'model_call_limit', False, ['writing'] * 3 + ['final_answer'] * 2),
    # Model calls alone still leave lookups to finish a report with.
    ('report_each_run', 'model_call_limit', False, ['writing'] * 5),
    # A file or an action that is still owed keeps its tools.
    ('verified_matches_only', 'native_call_limit', True, ['writing'] * 5),
    ('report_each_run', 'native_call_limit', False, ['final_answer'] * 5),
    ('report_each_run', 'native_call_limit', True, ['writing'] * 5),
])
def test_a_job_answers_as_soon_as_its_reading_closed(mode, reason, required_action, phases):
    from nullion.research_budget import prepare_model_request

    budget = _alert_budget(mode)
    budget.finish_research(reason)
    seen = []
    for _ in phases:
        options = {'tools': [{'name': 'code_mode'}], 'system': '', 'timeout': 30}
        attempt = prepare_model_request(options, budget, protect_answer=True, required_action=required_action)
        seen.append(attempt.phase)
        assert bool(options['tools']) is (attempt.phase == 'writing')
    assert seen == phases
    assert not budget.exhausted_writer()
