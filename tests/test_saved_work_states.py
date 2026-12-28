"""What a request found stays in memory. The database only knows which requests are at work."""
from datetime import UTC, datetime, timedelta
import json
import sqlite3
from types import SimpleNamespace

from hypothesis import given, settings, strategies as st
import pytest

from nullion.approval_resume import clean_up_requests
from nullion.runtime import bootstrap_persistent_runtime
from nullion.workflow_recovery import (
    WorkflowCheckpoint, WorkflowCheckpointStore, end_progress, observe_state, persist_state,
)
from tests.test_workflow_recovery import failure, registry


def _rows(path):
    with sqlite3.connect(path) as db:
        return dict(db.execute('SELECT workflow_id, payload FROM workflow_checkpoints'))


def _state(path, scope='run', **more):
    return {'principal_id': 'p', 'conversation_id': 'web:a', 'user_message': 'お願い', 'cleanup_scope': scope,
            'tool_results': [failure()], 'tool_registry': registry(),
            'runtime_store': SimpleNamespace(_memory_checkpoint_path=path), **more}


@settings(max_examples=40, deadline=None)
@given(passage=st.text(min_size=12, max_size=200), revision=st.integers(0, 9))
def test_a_running_request_saves_no_word_of_what_it_read(tmp_path_factory, passage, revision):
    path = tmp_path_factory.mktemp('work') / 'runtime.db'
    proof = {'invocation_id': 'mail', 'json_pointer': '/message/body', 'value': passage, 'receipt': 'r'}
    checkpoint = WorkflowCheckpoint('w', 'web:a', 'digest', revision=revision, outcomes={
        'a': {'kind': 'fact', 'description': passage, 'required': True, 'status': 'verified', 'evidence': [proof]}})
    WorkflowCheckpointStore(path).save(checkpoint)
    assert {key: json.loads(row) for key, row in _rows(path).items()} == {
        'w': {'phase': 'executing', 'revision': revision}}
    # The request itself still has everything.
    assert checkpoint.to_dict()['outcomes']['a']['evidence'] == [proof]


@pytest.mark.parametrize('ending', ['answered', 'crashed', 'continued'])
def test_the_row_goes_with_the_request(tmp_path, ending):
    path = tmp_path / 'runtime.db'
    other, started = _state(path, 'other'), _state(path)
    for state in (other, started):
        observe_state(state)
        persist_state(state)
    assert set(_rows(path)) == {'other', 'run'}
    final = started
    if ending == 'continued':
        # A paused request continues under its first ID, in a run of its own.
        saved = started['workflow_checkpoint'].to_dict()
        started = _state(path, 'second run', workflow_checkpoint_snapshot=saved)
        final = dict(started)
        assert observe_state(final).workflow_id == 'run'
        persist_state(final)
    elif ending == 'crashed':
        started = final = {key: value for key, value in started.items() if key != 'workflow_checkpoint'}
    end_progress(started, final)
    assert set(_rows(path)) == {'other'}


def test_a_plain_chat_turn_never_opens_the_table(tmp_path):
    path = tmp_path / 'runtime.db'
    started = _state(path, tool_results=[])
    end_progress(started, dict(started))
    assert not path.exists()


def test_a_busy_database_does_not_break_the_end_of_a_request(tmp_path, monkeypatch):
    import nullion.workflow_recovery as module

    def busy(path):
        raise sqlite3.OperationalError('database is locked')

    state = _state(tmp_path / 'runtime.db')
    observe_state(state)
    monkeypatch.setattr(module, '_checkpoint_store', busy)
    end_progress(state, state)


def test_doctor_removes_what_a_crash_or_an_earlier_version_left(tmp_path):
    path = tmp_path / 'runtime.db'
    runtime = bootstrap_persistent_runtime(path)
    runtime.checkpoint(force=True)
    store = WorkflowCheckpointStore(path)
    secret, now = 'PASSAGE-FROM-A-MAIL-' * 40, datetime.now(UTC)
    with store.connect() as db:
        db.executemany('INSERT INTO workflow_checkpoints VALUES (?,?,?,?,?)', [
            ('old', 'web:a', 'g', json.dumps({'phase': 'verified', 'outcomes': secret}), (now - timedelta(days=2)).isoformat()),
            ('left', 'web:a', 'g', '{"phase": "executing"}', (now - timedelta(days=2)).isoformat()),
            ('running', 'web:a', 'g', '{"phase": "executing"}', (now - timedelta(hours=2)).isoformat())])
    assert secret.encode() in path.read_bytes()
    clean_up_requests(runtime)
    assert set(_rows(path)) == {'running'}
    # Not only out of the table, also out of the file.
    assert b'PASSAGE-FROM-A-MAIL' not in path.read_bytes()


def test_doctor_leaves_a_json_checkpoint_alone(tmp_path):
    path = tmp_path / 'runtime.json'
    runtime = bootstrap_persistent_runtime(path)
    runtime.checkpoint(force=True)
    before = path.read_bytes()
    clean_up_requests(runtime)
    assert path.read_bytes() == before


@pytest.mark.parametrize('kind', ['approval', 'budget'])
def test_a_paused_request_goes_on_after_a_restart_without_any_row(tmp_path, kind):
    """Its own record holds the goals and their proof, so the table of running requests may be empty."""
    from nullion.agent_orchestrator import TurnResult
    from nullion.agent_turn.state import _serialize_pending_tool_calls
    from nullion.agent_turn_limits import RESEARCH_BUDGET_CHECKPOINT, restore_budget_result, store_research_budget_approval
    from nullion.runtime_persistence import checkpoint_pending_approvals
    from nullion.approvals import create_approval_request
    from nullion.request_outcomes import apply_scope
    from nullion.suspended_turns import SuspendedTurn
    from nullion.tools import ToolResult

    path = tmp_path / 'runtime.db'
    runtime = bootstrap_persistent_runtime(path)
    page = ToolResult('page', 'web_fetch', 'completed', {'url': 'https://club.example', 'text': 'Beitrag 42,50 €'})
    before = observe_state(_state(path, tool_results=[page]))
    goals = {'required_outcomes': [{'id': 'fee', 'description': 'Beitrag'}, {'id': 'open', 'description': 'Frist'}]}
    before.outcomes = apply_scope(apply_scope({}, goals, []), {'outcome_updates': [{'id': 'fee', 'status': 'verified',
        'evidence': [{'invocation_id': 'page', 'json_pointer': '/text', 'value': 'Beitrag 42,50 €'}]}]}, [page])
    persist_state({**_state(path), 'workflow_checkpoint': before})
    assert _rows(path)
    if kind == 'approval':
        approval = create_approval_request(requested_by='web:a', action='use_tool', resource='terminal_exec')
        approval_id = approval.approval_id
        runtime.store.add_approval_request(approval)
        runtime.store.add_suspended_turn(SuspendedTurn(approval_id, 'web:a', None, 'お願い', None, None, datetime.now(UTC),
            messages_snapshot=[], pending_tool_calls=_serialize_pending_tool_calls([page], workflow_checkpoint=before.to_dict())))
        checkpoint_pending_approvals(runtime.store, path, [approval_id])
    else:
        approval_id = store_research_budget_approval(runtime, conversation_id='web:a', principal_id='p', message='お願い',
            current_max_iterations=4, result=TurnResult('turn', '', tool_results=[page], workflow_checkpoint=before.to_dict(),
                messages_snapshot=[{'role': 'user', 'content': 'お願い'}], research_budget_pause={'reason': 'research_deadline',
                    'remaining': ['Frist'], 'limits': {'seconds': 75.}, 'scope': None, 'scope_evidence': None, 'allowed_tools': []}))
    with sqlite3.connect(path) as db:
        db.execute('DELETE FROM workflow_checkpoints')

    turn = bootstrap_persistent_runtime(path).store.get_suspended_turn(approval_id)
    saved = (turn.pending_tool_calls[0]['workflow_checkpoint'] if kind == 'approval' else
             restore_budget_result(turn.resume_token[RESEARCH_BUDGET_CHECKPOINT]['result'], turn.messages_snapshot).workflow_checkpoint)
    after = observe_state(_state(path, 'second run', tool_results=[page], workflow_checkpoint_snapshot=saved))
    assert _rows(path) == {}
    assert after.workflow_id == 'run' and after.outcomes == before.outcomes
    assert [after.outcomes[key]['status'] for key in ('fee', 'open')] == ['verified', 'pending']
