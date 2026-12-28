"""Exact approval commits do not serialize unrelated history or revive decisions."""
from dataclasses import replace
from datetime import UTC, datetime
import sqlite3

import pytest

from everything_saved import everything_saved
from nullion.approvals import ApprovalStatus, create_approval_request
from nullion.runtime import bootstrap_persistent_runtime
from nullion.runtime_persistence import checkpoint_pending_approvals
from nullion.suspended_turns import SuspendedTurn


def seed(runtime):
    approval = create_approval_request(requested_by='telegram_chat', action='use_tool', resource='terminal_exec',
        request_kind='terminal_destructive_action', context={'command': 'rm fixture', 'tool_arguments': {'command': 'rm fixture'}})
    runtime.store.add_approval_request(approval)
    runtime.store.add_suspended_turn(SuspendedTurn(approval.approval_id, 'telegram:77', '77', '確認',
        'exact-request', '12', datetime.now(UTC),
        messages_snapshot=[{'role': 'user', 'content': '確認'}],
        pending_tool_calls=[{'id': 'exact-invocation', 'name': 'terminal_exec', 'input': {'command': 'rm fixture'}}]))
    return approval


def test_pending_approval_and_exact_continuation_are_atomic_without_full_history(tmp_path, monkeypatch):
    from nullion import runtime_persistence as persistence
    runtime = bootstrap_persistent_runtime(tmp_path/'runtime.db')
    approval = seed(runtime)
    def forbidden(*a, **kw):
        raise AssertionError('Full runtime history entered an approval commit')
    monkeypatch.setattr(persistence, 'build_runtime_store_payload', forbidden)
    checkpoint_pending_approvals(runtime.store, runtime.checkpoint_path, [approval.approval_id])
    monkeypatch.undo()
    reopened = bootstrap_persistent_runtime(runtime.checkpoint_path)
    assert reopened.store.get_approval_request(approval.approval_id) == approval
    assert reopened.store.get_suspended_turn(approval.approval_id) == runtime.store.get_suspended_turn(approval.approval_id)


def test_late_pending_commit_cannot_resurrect_decided_approval_or_continuation(tmp_path):
    runtime = bootstrap_persistent_runtime(tmp_path/'runtime.db')
    approval = seed(runtime)
    checkpoint_pending_approvals(runtime.store, runtime.checkpoint_path, [approval.approval_id])
    fresh = bootstrap_persistent_runtime(runtime.checkpoint_path)
    fresh.store.add_approval_request(replace(approval, status=ApprovalStatus.DENIED, decided_by='user', decided_at=datetime.now(UTC)))
    fresh.store.remove_suspended_turn(approval.approval_id)
    fresh.checkpoint(force=True)
    checkpoint_pending_approvals(runtime.store, runtime.checkpoint_path, [approval.approval_id])
    reopened = bootstrap_persistent_runtime(runtime.checkpoint_path)
    assert reopened.store.get_approval_request(approval.approval_id).status is ApprovalStatus.DENIED
    assert reopened.store.get_suspended_turn(approval.approval_id) is None


def test_research_budget_card_commits_its_own_state_without_a_full_snapshot(tmp_path, monkeypatch):
    from nullion.agent_turn_limits import store_budget_approval

    runtime = bootstrap_persistent_runtime(tmp_path/'runtime.db')
    sibling = bootstrap_persistent_runtime(runtime.checkpoint_path)

    def forbidden(*args, **kwargs):
        raise AssertionError('Full runtime snapshot was invoked while saving a research pause')

    with monkeypatch.context() as patch:
        patch.setattr(type(runtime), 'checkpoint', forbidden)
        approval_id = store_budget_approval(runtime, conversation_id='web:selected',
            message='確認。', messages_snapshot=[], current_max_iterations=4, tool_result_count=2,
            context={'research_budget': {'reason': 'research_deadline'}},
            resume_state={'research_execution': {'fixture': 'observed'}}, doctor_reason='research_deadline')
    reopened = bootstrap_persistent_runtime(runtime.checkpoint_path)
    assert reopened.store.get_approval_request(approval_id).status is ApprovalStatus.PENDING
    assert reopened.store.get_suspended_turn(approval_id).resume_token['research_execution']['fixture'] == 'observed'
    history = everything_saved(runtime.checkpoint_path)
    sibling.checkpoint(force=True)
    after_sibling = bootstrap_persistent_runtime(runtime.checkpoint_path)
    for store, history in ((reopened.store, history), (after_sibling.store, everything_saved(runtime.checkpoint_path))):
        assert any(action['recommendation_code'] == 'research_budget_paused'
                   for action in store.list_doctor_actions())
        assert any(approval_id in row.reason for row in store.list_doctor_signals())
        assert any(row['recommendation_code'] == 'research_budget_paused'
                   for row in store.list_doctor_recommendations())
        assert any(row.event_type == 'doctor.signal_received' and approval_id in row.payload['reason']
                   for row in history.list_events())
        assert any(row.action == 'doctor.signal_received' and approval_id in row.details['reason']
                   for row in history.list_audit_records())

    action, = reopened.store.list_doctor_actions()
    reopened.store.update_doctor_action({**action, 'status': 'completed'})
    reopened.checkpoint(force=True)
    sibling.checkpoint(force=True)
    after_decision = bootstrap_persistent_runtime(runtime.checkpoint_path)
    assert after_decision.store.get_doctor_action(action['action_id'])['status'] == 'completed'


@pytest.mark.parametrize('stop', [False, True])
def test_research_decision_preserves_resume_token_and_diagnostics_against_stale_processes(tmp_path, monkeypatch, stop):
    from nullion.agent_orchestrator import TurnResult
    from nullion.agent_turn_limits import restore_research_budget_approval, store_research_budget_approval
    from nullion.approval_decisions import approve_request_with_mode
    from nullion.tools import ToolRegistry

    monkeypatch.setenv('NULLION_DOCTOR_ENABLED', 'true')
    path = tmp_path / 'runtime.db'
    runtime = bootstrap_persistent_runtime(path)
    result = TurnResult('result', '有効な出典です。', messages_snapshot=[{'role': 'user', 'content': '確認。'}],
        research_budget_pause={'reason': 'research_deadline', 'remaining': ['時刻'],
            'limits': {'seconds': 75., 'native_calls': 48, 'model_calls': 16},
            'scope': None, 'scope_evidence': None, 'allowed_tools': []},
        work_usage={'research_effort_scale': 1, 'research_native_calls': 3, 'research_model_calls': 7})
    approval_id = store_research_budget_approval(runtime, result=result, conversation_id='web:selected',
        principal_id='web:selected', message='確認。', current_max_iterations=4, conversation_turn_id='source')
    assert approval_id
    other_surface = bootstrap_persistent_runtime(path)
    stale_snapshot = bootstrap_persistent_runtime(path)

    def forbidden(*args, **kwargs):
        raise AssertionError('Full snapshot entered the research decision path')

    with monkeypatch.context() as patch:
        patch.setattr(type(runtime), 'checkpoint', forbidden)
        decision = 'denied' if stop else 'approved'
        with sqlite3.connect(path) as conn:
            conn.execute(f"""CREATE TRIGGER prevent_decision_audit BEFORE INSERT ON runtime_audit_records
                WHEN instr(NEW.payload, 'approval.request_{decision}') > 0
                BEGIN SELECT RAISE(ABORT, 'decision audit unavailable'); END""")
        with pytest.raises(sqlite3.IntegrityError, match='decision audit unavailable'):
            if stop:
                runtime.deny_approval_request(approval_id)
            else:
                approve_request_with_mode(runtime, approval_id, mode='limit_2x', source='web UI')
        assert runtime.store.get_approval_request(approval_id).status is ApprovalStatus.PENDING
        assert 'approved_multiplier' not in runtime.store.get_suspended_turn(approval_id).resume_token
        unchanged = bootstrap_persistent_runtime(path).store
        assert unchanged.get_approval_request(approval_id).status is ApprovalStatus.PENDING
        assert unchanged.get_suspended_turn(approval_id) == runtime.store.get_suspended_turn(approval_id)
        assert unchanged.list_doctor_actions()[0]['status'] == 'pending'
        with sqlite3.connect(path) as conn:
            conn.execute('DROP TRIGGER prevent_decision_audit')
        if stop:
            runtime.deny_approval_request(approval_id)
            with pytest.raises(ValueError, match='different decision'):
                approve_request_with_mode(other_surface, approval_id, mode='limit_5x', source='Telegram')
            assert other_surface.store.get_suspended_turn(approval_id) is None
        else:
            approve_request_with_mode(runtime, approval_id, mode='limit_2x', source='web UI')
            for old_button in ('limit_2x', 'limit_5x'):
                assert approve_request_with_mode(other_surface, approval_id, mode=old_button, source='Telegram').mode == 'limit_1x'
            assert other_surface.store.get_suspended_turn(approval_id).resume_token['approved_multiplier'] == 1
            with pytest.raises(ValueError, match='different decision'):
                other_surface.deny_approval_request(approval_id)

    stale_snapshot.checkpoint(force=True)
    reopened, history = bootstrap_persistent_runtime(path), everything_saved(path)
    approval = reopened.store.get_approval_request(approval_id)
    turn = reopened.store.get_suspended_turn(approval_id)
    action, = [row for row in reopened.store.list_doctor_actions()
               if row['recommendation_code'] == 'research_budget_paused' and approval_id in row['source_reason']]
    assert approval.status.value == decision
    assert action['status'] == ('cancelled' if stop else 'completed')
    assert sum(row.event_type == f'approval.request_{decision}' and row.payload.get('approval_id') == approval_id
               for row in history.list_events()) == 1
    assert sum(row.action == f'approval.request_{decision}' and row.details.get('approval_id') == approval_id
               for row in history.list_audit_records()) == 1
    if stop:
        assert turn is None
    else:
        previous, _, principal = restore_research_budget_approval(reopened, turn, ToolRegistry())
        assert principal == 'web:selected'
        assert turn.resume_token['approved_multiplier'] == 1 and turn.resume_token['max_iterations'] == 4
        assert 'research_approved_seconds' not in previous.work_usage
        assert previous.work_usage['research_native_calls'] == 3 and previous.work_usage['research_model_calls'] == 7


def test_research_stop_can_clear_a_pending_approval_when_its_saved_turn_is_missing(tmp_path, monkeypatch):
    from nullion.agent_turn_limits import store_budget_approval
    from nullion.approval_decisions import approve_request_with_mode

    monkeypatch.setenv('NULLION_DOCTOR_ENABLED', 'true')
    runtime = bootstrap_persistent_runtime(tmp_path / 'runtime.db')
    approval_id = store_budget_approval(runtime, conversation_id='web:selected', message='確認。',
        messages_snapshot=[], current_max_iterations=4, tool_result_count=1,
        context={'research_budget': {'reason': 'research_deadline'}},
        resume_state={'research_execution': {'fixture': 'observed'}}, doctor_reason='research_deadline')
    with sqlite3.connect(runtime.checkpoint_path) as conn:
        conn.execute('DELETE FROM runtime_suspended_turns WHERE item_key=?', (approval_id,))

    with pytest.raises(ValueError, match='no matching saved request'):
        approve_request_with_mode(runtime, approval_id, mode='limit_2x', source='Web')
    runtime.deny_approval_request(approval_id)
    reopened = bootstrap_persistent_runtime(runtime.checkpoint_path)
    assert reopened.store.get_approval_request(approval_id).status is ApprovalStatus.DENIED
    assert reopened.store.get_suspended_turn(approval_id) is None
    assert reopened.store.list_doctor_actions()[0]['status'] == 'cancelled'


def test_snapshot_rechecks_disk_if_a_research_pause_committed_while_waiting_for_lock(tmp_path, monkeypatch):
    from contextlib import contextmanager
    from nullion import runtime as runtime_module
    from nullion.agent_turn_limits import store_budget_approval
    from nullion.audit import make_audit_record

    path = tmp_path / 'runtime.db'
    writer = bootstrap_persistent_runtime(path)
    writer.checkpoint()
    sibling = bootstrap_persistent_runtime(path)
    writer = bootstrap_persistent_runtime(path)
    sibling.store.add_audit_record(make_audit_record('fixture.local', 'fixture'))
    lock = runtime_module.runtime_store_file_lock
    approvals = []

    @contextmanager
    def lock_after_pause(target):
        approvals.append(store_budget_approval(writer, conversation_id='web:selected',
            message='確認。', messages_snapshot=[], current_max_iterations=4, tool_result_count=2,
            context={'research_budget': {'reason': 'research_deadline'}},
            resume_state={'research_execution': {'fixture': 'observed'}}, doctor_reason='research_deadline'))
        with lock(target):
            yield

    monkeypatch.setattr(runtime_module, 'runtime_store_file_lock', lock_after_pause)
    sibling.checkpoint()
    approval_id, = approvals
    reopened = bootstrap_persistent_runtime(path)
    assert reopened.store.get_approval_request(approval_id).status is ApprovalStatus.PENDING
    assert reopened.store.get_suspended_turn(approval_id).resume_token['research_execution']['fixture'] == 'observed'
    assert any(approval_id in row.reason for row in reopened.store.list_doctor_signals())



@pytest.mark.parametrize('cleanup_fails', [False, True])
def test_research_pause_storage_failure_records_code_without_retrying_noncontention_error(tmp_path, monkeypatch, cleanup_fails):
    from nullion import agent_turn_limits, runtime_persistence as persistence

    runtime = bootstrap_persistent_runtime(tmp_path/'runtime.db')
    attempts = []

    def write(store, path, identities, **kwargs):
        attempts.extend(identities)
        error = sqlite3.OperationalError('fixture error with a sensitive detail')
        error.sqlite_errorcode = sqlite3.SQLITE_IOERR
        error.sqlite_errorname = 'SQLITE_IOERR'
        raise error

    def cleanup(*_args, **_kwargs):
        raise sqlite3.OperationalError('failed to close the saved program')

    if cleanup_fails:
        monkeypatch.setattr(agent_turn_limits, 'finish_research_budget_notice', cleanup)
    monkeypatch.setattr(persistence, 'checkpoint_pending_approvals', write)
    with pytest.raises(sqlite3.OperationalError, match='fixture error'):
        agent_turn_limits.store_budget_approval(runtime, conversation_id='web:selected', message='確認。',
            messages_snapshot=[], current_max_iterations=4, tool_result_count=2,
            context={'research_budget': {'reason': 'research_deadline'}},
            resume_state={'research_execution': {'fixture': 'observed'}}, doctor_reason='research_deadline')

    approval_id, = attempts
    denied = runtime.store.get_approval_request(approval_id)
    assert denied.status is ApprovalStatus.DENIED and runtime.store.get_suspended_turn(approval_id) is None
    assert denied.context['budget_checkpoint_failure'] == {
        'error_type': 'OperationalError', 'sqlite_errorname': 'SQLITE_IOERR'}
