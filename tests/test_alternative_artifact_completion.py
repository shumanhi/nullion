"""Changing an artifact method does not erase independent execution obligations."""
from types import SimpleNamespace

import pytest

from nullion.agent_turn.artifacts import _completed_alternative_artifact_methods
from nullion.runtime_store import RuntimeStore
from nullion.tools import ToolRegistry, ToolResult, ToolRiskLevel, ToolSideEffectClass, ToolSpec
from nullion.turn_context_policy import ScopedTurnToolRegistry, TurnToolEvidence, TurnToolScopeDecision


def state_for_output(tmp_path, monkeypatch, *, effect=ToolSideEffectClass.WRITE,
                     approval=False, source_only=False, old_formats=('.csv',)):
    monkeypatch.setenv('NULLION_HOME', str(tmp_path/'home'))
    monkeypatch.setenv('NULLION_WORKSPACE_STORAGE_ROOT', str(tmp_path/'workspaces'))
    from PIL import Image
    path = tmp_path/'generated.png'
    Image.new('RGB', (120, 80), 'navy').save(path)
    base = ToolRegistry(filesystem_allowed_roots=[tmp_path])
    base.register(ToolSpec('old_method', 'Earlier method', ToolRiskLevel.LOW, effect,
        approval, 5, produced_artifact_extensions=old_formats, source_artifact_only=source_only), lambda inv: None)
    base.register(ToolSpec('new_method', 'Current producer', ToolRiskLevel.LOW,
        ToolSideEffectClass.WRITE, False, 5, produced_artifact_extensions=('.png',)), lambda inv: None)
    registry = ScopedTurnToolRegistry(base, evidence=TurnToolEvidence(requested_extensions=('.png',)),
        tool_scope_decision=TurnToolScopeDecision(valid=True, requested_artifact_extensions=('.png',),
            requested_tool_names=('new_method',), required_tool_names=('old_method',)))
    results = [ToolResult('scope', 'request_tool_scope', 'completed', {
        'artifact_extensions':['.png'], 'required_tool_names':[],
        'unavailable_required_tool_names':['old_method']}),
        ToolResult('producer', 'new_method', 'completed', {'artifact_paths':[str(path)],
            'artifact_descriptors':[{'path':str(path), 'extension':'.png', 'role':'deliverable'}]})]
    return {'tool_registry':registry, 'tool_results':results, 'artifacts':[str(path)],
        'runtime_store':RuntimeStore(), 'principal_id':'web:fixture', 'conversation_id':'web:fixture',
        'user_message':'選択した画像を渡してください。'}


def test_native_output_retires_only_incompatible_unavailable_local_method(tmp_path, monkeypatch):
    state = state_for_output(tmp_path, monkeypatch)
    assert _completed_alternative_artifact_methods(state, {'old_method'}, {'old_method'}) == {'old_method'}
    assert not state['tool_registry'].can_invoke_tool('old_method'), 'Metadata inspection must not expose a tool'


@pytest.mark.parametrize('case', ['missing', 'empty', 'read_only', 'failed', 'source', 'outside', 'no_format', 'extra_format', 'extra_count'])
def test_no_native_deliverable_cannot_retire_a_method(tmp_path, monkeypatch, case):
    from pathlib import Path
    from dataclasses import replace
    state = state_for_output(tmp_path, monkeypatch)
    path = Path(state['artifacts'][0])
    if case == 'missing': path.unlink()
    if case == 'empty': path.write_bytes(b'')
    if case == 'read_only': state['tool_results'][-1] = replace(state['tool_results'][-1], tool_name='file_read')
    if case == 'failed': state['tool_results'][-1] = replace(state['tool_results'][-1], status='failed')
    if case == 'source': state['tool_results'][-1].output['artifact_descriptors'][0]['role'] = 'source'
    if case == 'outside': state['artifacts'] = [str(tmp_path.parent/'unowned.png')]
    if case == 'no_format':
        state['tool_registry'].turn_tool_scope_decision = replace(state['tool_registry'].turn_tool_scope_decision,
            requested_artifact_extensions=())
        state['tool_results'][0].output['artifact_extensions'] = []
    if case in {'extra_format', 'extra_count'}:
        state['tool_flow_context'] = {'required_artifact_extensions':['.png', '.pdf' if case == 'extra_format' else '.png']}
    assert not _completed_alternative_artifact_methods(state, {'old_method'}, {'old_method'})


@pytest.mark.parametrize('kwargs', [
    {'effect':ToolSideEffectClass.ACCOUNT_WRITE}, {'approval':True}, {'source_only':True},
    {'old_formats':()}, {'old_formats':('.png',)},
])
def test_action_consent_source_and_compatible_methods_remain_required(tmp_path, monkeypatch, kwargs):
    state = state_for_output(tmp_path, monkeypatch, **kwargs)
    assert not _completed_alternative_artifact_methods(state, {'old_method'}, {'old_method'})


def test_other_missing_action_and_explicit_task_tool_obligation_remain_required(tmp_path, monkeypatch):
    from nullion.task_frames import TaskFrameStatus
    state = state_for_output(tmp_path, monkeypatch)
    assert not _completed_alternative_artifact_methods(state, {'old_method', 'account_action'}, {'old_method'})
    frame = SimpleNamespace(status=TaskFrameStatus.ACTIVE,
        finish=SimpleNamespace(required_tool_completion=('old_method',), requires_artifact_delivery=True,
            required_artifact_kind='png'), output=SimpleNamespace(artifact_kind='png'))
    state['runtime_store'] = SimpleNamespace(get_active_task_frame_id=lambda cid:'owned', get_task_frame=lambda fid:frame)
    assert not _completed_alternative_artifact_methods(state, {'old_method'}, {'old_method'})


def test_shared_artifact_guidance_uses_format_capabilities_and_rendered_layout(tmp_path):
    from datetime import UTC, datetime
    from nullion.chat_operator import _chat_delivery_contract_prompt
    from nullion.runtime import PersistentRuntime
    from nullion.reasoning_guidance import ARTIFACT_PRODUCER_SELECTION_GUIDANCE
    runtime = PersistentRuntime(store=RuntimeStore(), checkpoint_path=tmp_path/'runtime.db', started_at=datetime.now(UTC))
    prompt = _chat_delivery_contract_prompt(runtime, principal_id='web:fixture')
    assert 'write it with file_write' not in prompt
    assert ARTIFACT_PRODUCER_SELECTION_GUIDANCE in prompt
    assert 'measure and wrap text within each panel' in prompt
    assert 'actual final rendered pixels' in prompt
    assert 'metadata or dimensions alone are not visual inspection' in prompt


def command_state(tmp_path, monkeypatch, *, kinds=('artifact', 'fact'), attempted=None, status='verified', plans=2):
    state = state_for_output(tmp_path, monkeypatch)
    last = state['tool_results'][0].output
    last['unavailable_required_tool_names'] = ['terminal_exec']
    last.setdefault('selected_tool_names', ['image_generate'])
    if attempted:
        state['tool_results'].insert(1, ToolResult('command', 'terminal_exec', attempted, {}, 'refused'))
    if plans == 2:
        state['tool_results'].insert(0, ToolResult('first-plan', 'request_tool_scope', 'completed', {
            'selected_tool_names': ['terminal_exec'], 'required_tool_names': ['terminal_exec']}))
    state['workflow_checkpoint'] = SimpleNamespace(outcomes={
        str(index): {'kind': kind, 'required': True, 'status': 'pending' if kind == 'artifact' else status}
        for index, kind in enumerate(kinds)})
    return state


def test_a_dropped_command_that_never_ran_does_not_leave_finished_files_unfinished(tmp_path, monkeypatch):
    from nullion.agent_turn.artifacts import _required_delivery_tools
    state = command_state(tmp_path, monkeypatch)
    assert 'terminal_exec' not in _required_delivery_tools(state, state['tool_results'], state['artifacts'])


@pytest.mark.parametrize('changes', [
    {'kinds': ('artifact', 'action')}, {'kinds': ('artifact', 'computation')}, {'kinds': ('fact',)}, {'kinds': ()},
    {'attempted': 'failed'}, {'attempted': 'denied'}, {'status': 'pending'}])
def test_a_command_that_may_still_be_owed_stays_required(tmp_path, monkeypatch, changes):
    from nullion.agent_turn.artifacts import _required_delivery_tools
    state = command_state(tmp_path, monkeypatch, **changes)
    assert 'terminal_exec' in _required_delivery_tools(state, state['tool_results'], state['artifacts'])


@pytest.mark.parametrize('plans', [1, 2])
def test_a_command_no_plan_could_use_is_not_owed_once_the_files_are_there(tmp_path, monkeypatch, plans):
    """The finished files count, not how many plans there were or whether one of them had offered the command."""
    from nullion.agent_turn.artifacts import _required_delivery_tools
    state = command_state(tmp_path, monkeypatch, plans=plans)
    if plans == 2:
        state['tool_results'][0].output['selected_tool_names'] = []
    assert 'terminal_exec' not in _required_delivery_tools(state, state['tool_results'], state['artifacts'])


def test_a_missing_file_keeps_the_dropped_command_required(tmp_path, monkeypatch):
    from pathlib import Path
    from nullion.agent_turn.artifacts import _required_delivery_tools
    state = command_state(tmp_path, monkeypatch)
    Path(state['artifacts'][0]).unlink()
    assert 'terminal_exec' in _required_delivery_tools(state, state['tool_results'], state['artifacts'])


@pytest.mark.parametrize('case', ['unused', 'tried', 'tried in a program', 'fact open', 'calculation', 'action', 'no file', 'no goals', 'job'])
def test_a_planned_command_is_not_needed_once_other_tools_made_the_file(tmp_path, monkeypatch, case):
    from nullion.agent_turn.artifacts import _required_delivery_tools

    state = state_for_output(tmp_path, monkeypatch)
    state['tool_registry']._delegate.register(ToolSpec('terminal_exec', 'Command', ToolRiskLevel.LOW,
        ToolSideEffectClass.DANGEROUS_EXEC, True, 5), lambda inv: pytest.fail('Cannot execute'))
    plan, made = state['tool_results']
    plan.output.update(required_tool_names=['terminal_exec'], selected_tool_names=['terminal_exec'],
                       unavailable_required_tool_names=[])
    outcomes = {} if case == 'no goals' else {'chart': {'kind': 'artifact', 'required': True, 'status': 'verified'}}
    if other := {'fact open': ('fact', 'pending'), 'calculation': ('computation', 'verified'),
                 'action': ('action', 'verified')}.get(case):
        outcomes['more'] = {'required': True, 'kind': other[0], 'status': other[1]}
    tried = {'tried': [ToolResult('c', 'terminal_exec', 'failed', {})],
             'tried in a program': [ToolResult('p', 'code_mode', 'failed', {'failures': [{'tool_name': 'terminal_exec'}]})]}
    results = [plan, made, *tried.get(case, ())]
    if case == 'job':
        state['tool_flow_context'] = {'scheduled_task_run': True}
    state.update(tool_results=results, workflow_checkpoint=SimpleNamespace(outcomes=outcomes))
    left = _required_delivery_tools(state, results, [] if case == 'no file' else state['artifacts'])
    assert ('terminal_exec' in left) is (case != 'unused')


@pytest.mark.parametrize('case', ['proven', 'one plan', 'later plan has it', 'refused', 'fact open', 'other tool', 'changed source',
                                  'half proven', 'calculation', 'action', 'job', 'no goals', 'file owed'])
@pytest.mark.parametrize('note', ['Hafenrundfahrt: 22 Euro, 75 Minuten', '港めぐり：22ユーロ、75分'])
def test_an_answer_proven_by_a_later_plan_does_not_miss_the_command_of_the_first(tmp_path, monkeypatch, case, note):
    from nullion.agent_turn.artifacts import _required_delivery_tools
    from nullion.request_outcomes import _receipt

    state = state_for_output(tmp_path, monkeypatch)
    state['tool_registry'].turn_tool_scope_decision = TurnToolScopeDecision(valid=True)
    read = ToolResult('note', 'file_read', 'completed', {'path': 'boot.txt', 'content': note})
    ref = {'invocation_id': 'note', 'json_pointer': '/content', 'value': note, 'receipt': _receipt(read)}
    goals = {'trip': {'kind': 'fact', 'required': True, 'status': 'verified', 'evidence': [ref]}}
    first = {'selected_tool_names': ['terminal_exec'], 'required_tool_names': ['terminal_exec']}
    later = {'selected_tool_names': ['file_read'], 'required_tool_names': ['terminal_exec', 'file_read']}
    closing = {'selected_tool_names': [], 'required_tool_names': [], 'unavailable_required_tool_names': ['terminal_exec', 'file_read']}
    if case == 'later plan has it': later['selected_tool_names'].append('terminal_exec')
    if case == 'other tool': later['selected_tool_names'] = ['file_search']
    if case == 'fact open': goals['trip']['status'] = 'pending'
    if case == 'changed source': read.output['content'] = note + ' (alt)'
    if case == 'half proven': goals['more'] = {**goals['trip'], 'evidence': [ref, {**ref, 'invocation_id': 'gone'}]}
    if case in {'calculation', 'action'}:
        goals['more'] = {**goals['trip'], 'kind': {'calculation': 'computation', 'action': 'action'}[case]}
    if case == 'no goals': goals = {}
    if case == 'file owed': goals['more'] = {'kind': 'artifact', 'required': True, 'status': 'pending'}
    if case == 'job': state['tool_flow_context'] = {'scheduled_task_run': True}
    plans = [first] if case == 'one plan' else [first, later]
    results = [*(ToolResult(f'plan-{index}', 'request_tool_scope', 'completed', plan) for index, plan in enumerate(plans)),
               *([ToolResult('command', 'terminal_exec', 'denied', {}, 'refused')] if case == 'refused' else []),
               read, ToolResult('closing', 'request_tool_scope', 'completed', closing)]
    state.update(tool_results=results, artifacts=[], workflow_checkpoint=SimpleNamespace(outcomes=goals))
    assert ('terminal_exec' in _required_delivery_tools(state, results, [])) is (case != 'proven')
