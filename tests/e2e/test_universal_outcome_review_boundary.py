"""Real graph/SQLite/Web boundary; only the external model and source are faked."""
import json
import os

import pytest

pytestmark = pytest.mark.skipif(os.environ.get('NULLION_RUN_E2E') != '1', reason='Container E2E')


def text(value):
    return {'stop_reason': 'end_turn', 'content': [{'type': 'text', 'text': value if isinstance(value, str) else json.dumps(value)}]}


class ReasoningProvider:
    """Script the provider protocol, never mock Nullion's review or executor."""
    def __init__(self, name, *, correction=False, needs_input=False):
        self.name = name
        self.correction = correction
        self.needs_input = needs_input
        self.agent_calls = 0
        self.review_calls = 0
        self.contract_calls = 0
        self.systems = []

    def create(self, **kw):
        system = kw.get('system', '')
        if 'material-requirements planner' in system:
            self.contract_calls += 1
            return text({'all_material_requirements_enumerated': True,
                'requested_artifact_extensions': [], 'material_requirements': [{
                'requirement': 'Report the selected resource value', 'requirement_kind': 'fact',
                'evidence_subject_id': 'resource', 'eligible_evidence_tool_names': [self.name]}]})
        if 'semantic completion reviewer' in system:
            self.review_calls += 1
            packet = json.loads(kw['messages'][0]['content'][0]['text'])
            assert packet['original_request'] and packet['current_datetime']
            assert 'mistaken premises' in system
            if self.needs_input:
                return text({'disposition': 'needs_user_input', 'unresolved_requirements': ['The selected target has expired.'],
                    'retry_tool_names': [], 'clarification': {'question': 'That target has expired. Which window should I use?', 'options': ['Upcoming dates', 'Keep the original date']}})
            if self.correction and '8' in packet['draft_final_response']:
                return text({'disposition': 'retry', 'unresolved_requirements': ['Use the observed value 7 in the answer.'],
                    'retry_tool_names': []})
            evidence = next(row for row in packet['tool_evidence'] if row['tool_name'] == self.name and row['status'] == 'completed')
            return text({'disposition': 'complete', 'unresolved_requirements': [], 'retry_tool_names': [],
                'all_material_requirements_enumerated': True, 'material_requirements': [{
                'requirement_id': row['requirement_id'], 'satisfied': True, 'draft_covered': True,
                'evidence_invocation_ids': [evidence['invocation_id']]} for row in packet['material_requirement_contract']]})
        from nullion.workflow_reasoning import WORKFLOW_REASONING_INSTRUCTION
        assert WORKFLOW_REASONING_INSTRUCTION in system
        self.systems.append(system)
        self.agent_calls += 1
        if self.agent_calls == 1:
            return {'stop_reason': 'tool_use', 'content': [{'type': 'tool_use', 'id': 'read', 'name': self.name, 'input': {}}]}
        return text('Observed value: 7.')


def runtime_and_registry(tmp_path, monkeypatch, name):
    from nullion.runtime import bootstrap_persistent_runtime
    from nullion.tools import ToolRegistry, ToolSpec, ToolRiskLevel, ToolSideEffectClass, ToolResult
    monkeypatch.setenv('NULLION_HOME', str(tmp_path / 'home'))
    monkeypatch.setenv('NULLION_MEMORY_ENABLED', '0')
    runtime = bootstrap_persistent_runtime(tmp_path / 'runtime.db')
    registry = ToolRegistry(); calls = []
    def read(inv):
        calls.append(inv)
        return ToolResult(inv.invocation_id, name, 'completed', {'value': 7, 'target': 'resource'})
    registry.register(ToolSpec(name, 'Read selected resource value', ToolRiskLevel.LOW, ToolSideEffectClass.READ, False, 2), read)
    return runtime, registry, calls


def test_preflight_cannot_grant_an_approval_and_approved_resume_writes_once(tmp_path, monkeypatch):
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.tools import ToolSpec, ToolRiskLevel, ToolSideEffectClass, ToolResult
    from nullion.approvals import approve, create_permission_grant
    runtime, registry, _ = runtime_and_registry(tmp_path, monkeypatch, 'resource_read')
    writes = []
    def write(inv):
        writes.append(inv)
        return ToolResult(inv.invocation_id, inv.tool_name, 'completed', {'value': 7})
    registry.register(ToolSpec('guarded_write', 'Change a selected resource after consent', ToolRiskLevel.HIGH,
        ToolSideEffectClass.WRITE, True, 2), write)
    class Provider(ReasoningProvider):
        def create(self, **kw):
            if 'Workflow action preflight.' in kw.get('system', ''):
                return text({'decision': 'proceed', 'issues': []})
            if 'material-requirements planner' in kw.get('system', '') or 'semantic completion reviewer' in kw.get('system', ''):
                return super().create(**kw)
            self.agent_calls += 1
            if self.agent_calls == 1:
                return {'stop_reason': 'tool_use', 'content': [{'type': 'tool_use', 'id': 'guarded', 'name': 'guarded_write', 'input': {}}]}
            return text('Observed value: 7.')
    provider = Provider('guarded_write'); runner = AgentOrchestrator(model_client=provider)
    kwargs = dict(conversation_id='web:approval', principal_id='web:approval', user_message='Apply the selected change.',
        tool_registry=registry, policy_store=runtime.store, approval_store=runtime.store, max_iterations=4)
    first = runner.run_turn(**kwargs, conversation_history=[])
    assert first.suspended_for_approval and first.approval_id and not writes
    request = runtime.store.get_approval_request(first.approval_id)
    approved = approve(request, decided_by='fixture')
    runtime.store.add_approval_request(approved)
    runtime.store.add_permission_grant(create_permission_grant(approval_id=first.approval_id, principal_id='web:approval', permission='tool:guarded_write', granted_by='fixture'))
    final = runner.resume_turn(**kwargs, messages_snapshot=runtime.store.get_suspended_turn(first.approval_id).messages_snapshot,
        previous_result=first)
    assert len(writes) == 1 and final.response_fulfilled is True


def test_cancellation_during_action_review_never_executes_the_write(tmp_path, monkeypatch):
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.tools import ToolSpec, ToolRiskLevel, ToolSideEffectClass, ToolResult
    from threading import Event
    runtime, registry, _ = runtime_and_registry(tmp_path, monkeypatch, 'resource_read')
    cancelled = Event(); writes = []
    registry.register(ToolSpec('resource_write', 'Change resource', ToolRiskLevel.LOW, ToolSideEffectClass.WRITE, False, 2),
        lambda inv: writes.append(inv) or ToolResult(inv.invocation_id, inv.tool_name, 'completed', {'value': 7}))
    class Provider:
        def create(self, **kw):
            if 'Workflow action preflight.' in kw.get('system', ''):
                cancelled.set()
                return text({'decision': 'proceed', 'issues': []})
            cancelled.set()
            return {'stop_reason': 'tool_use', 'content': [{'type': 'tool_use', 'id': 'w', 'name': 'resource_write', 'input': {}}]}
    result = AgentOrchestrator(model_client=Provider()).run_turn(conversation_id='web:cancel', principal_id='web:cancel',
        user_message='Apply the selected change.', conversation_history=[], tool_registry=registry,
        policy_store=runtime.store, approval_store=runtime.store, cancellation_checker=cancelled.is_set)
    assert not writes and result.final_text == 'Stopped by /stop.'


@pytest.mark.parametrize('surface', ['direct', 'web', 'telegram'])
@pytest.mark.parametrize('waiting',[False,True])
def test_mission_approval_resume_retains_actual_pending_batch_and_prior_evidence(tmp_path, monkeypatch, surface, waiting):
    owner = 'telegram:23' if surface == 'telegram' else 'web:mission'
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.missions import MissionRecord, MissionStep, MissionStatus, MissionContinuationPolicy
    from nullion.tools import ToolSpec, ToolRiskLevel, ToolSideEffectClass, ToolResult
    from nullion.approvals import approve, create_permission_grant
    from nullion.runtime import bootstrap_persistent_runtime
    runtime, registry, reads = runtime_and_registry(tmp_path, monkeypatch, 'resource_read')
    writes = []
    def write(inv):
        writes.append(inv)
        return ToolResult(inv.invocation_id, inv.tool_name, 'completed', {'value': 7, 'updated': True})
    registry.register(ToolSpec('guarded_write', 'Change resource after approval', ToolRiskLevel.HIGH,
        ToolSideEffectClass.WRITE, True, 2), write)
    if waiting:
        registry.register(ToolSpec('request_tool_scope', '選択', ToolRiskLevel.LOW, ToolSideEffectClass.READ, False, 2),
            lambda inv: ToolResult(inv.invocation_id, inv.tool_name, 'completed', {
                'source_selection_required': True, 'available_sources': [
                    {'display_name': label, 'read_tools': ['email_read']} for label in ('輸入', 'Local')]}))
    class Provider:
        calls = 0
        def create(self, **kw):
            from tests.workflow_provider_protocol import workflow_provider_reply
            reply = workflow_provider_reply(kw)
            if reply is not None: return reply
            self.calls += 1
            if self.calls == 4 and waiting:
                return {'stop_reason': 'tool_use', 'content': [
                    {'type': 'tool_use', 'id': 'choice', 'name': 'request_tool_scope', 'input': {}}]}
            if self.calls in {1, 3}:
                return {'stop_reason': 'tool_use', 'content': [{'type': 'tool_use', 'id': str(self.calls),
                    'name': 'resource_read' if self.calls == 1 else 'guarded_write', 'input': {}}]}
            return text('Value: 7. The selected change is complete.' if self.calls >= 4 else 'Value: 7.')
    provider = Provider(); runner = AgentOrchestrator(model_client=provider)
    mission = MissionRecord('mission', owner, 'Read then change', 'Report the value and apply the selected change.',
        MissionStatus.PENDING, MissionContinuationPolicy.AUTO_FINISH, steps=(
            MissionStep('first', 'Read selected value', 'pending', 'execute'),
            MissionStep('second', 'Apply selected change', 'pending', 'execute')))
    kw = dict(conversation_id=owner, principal_id=owner, tool_registry=registry,
        policy_store=runtime.store, approval_store=runtime.store, runtime_store=runtime.store)
    from datetime import UTC, datetime
    from nullion.conversation_runtime import ConversationTurn, ConversationTurnDisposition
    ingress = ConversationTurn('user-turn-1', owner, 'branch-id', None, ConversationTurnDisposition.INDEPENDENT,
                               mission.goal, "active", datetime.now(UTC))
    runtime.store.add_conversation_turn(ingress)
    first = runner.run_mission(mission=mission, conversation_turn_id=ingress.turn_id, conversation_history=[], **kw)
    assert first.status == 'suspended' and len(reads) == 1 and not writes
    suspended = runtime.store.get_suspended_turn(first.suspended_approval_id)
    assert suspended.messages_snapshot[-1]['role'] == 'assistant'
    assert any(b.get('name') == 'guarded_write' for b in suspended.messages_snapshot[-1]['content'])
    request = runtime.store.get_approval_request(first.suspended_approval_id)
    runtime.store.add_approval_request(approve(request, decided_by='fixture'))
    runtime.store.add_permission_grant(create_permission_grant(approval_id=request.approval_id,
        principal_id=owner, permission='tool:guarded_write', granted_by='fixture'))
    runtime.checkpoint(force=True)
    reopened = bootstrap_persistent_runtime(tmp_path/'runtime.db')
    kw.update(policy_store=reopened.store, approval_store=reopened.store, runtime_store=reopened.store)
    next_runner = AgentOrchestrator(model_client=provider)
    reopened.active_tool_registry = registry
    if surface != 'direct':
        approval_id = first.suspended_approval_id
        if surface == 'web':
            from nullion.web_app import _resume_web_turn_from_snapshot
            def resume():
                return _resume_web_turn_from_snapshot(reopened, approval_id=approval_id,
                    orchestrator=next_runner, registry=registry)
        else:
            from nullion.chat_operator import resume_approved_telegram_request
            def resume():
                return resume_approved_telegram_request(reopened, approval_id=approval_id, chat_id='23',
                    model_client=provider, agent_orchestrator=next_runner)
        message = resume()
        if waiting:
            from nullion.turn_dispatch_choices import conversation_choice_event, recorded_choice_label
            assert '1. 輸入' in str(message) and '2. Local' in str(message), message
            assert reopened.store.get_mission('mission').status == MissionStatus.WAITING_USER
            event, option = conversation_choice_event(reopened.store, owner, '2')
            assert event.get("needs_input") is True and event.get("response_fulfilled") is not True
            assert event["turn_id"] == ingress.turn_id
            assert recorded_choice_label(event, option).startswith('Local')
        else:
            assert 'selected change is complete' in str(message), message
            assert reopened.store.get_mission('mission').status == MissionStatus.COMPLETED
        assert resume() is None
        assert len(reads) == len(writes) == 1
        return
    final = next_runner.resume_mission(mission_id='mission', **kw)
    assert final.status == ('waiting_user' if waiting else 'completed'), final
    if waiting:
        assert final.response_presentation['needs_input']
        assert len(reads) == len(writes) == 1
        return
    assert len(reads) == len(writes) == 1
    assert {r.tool_name for r in final.tool_results if r.status == 'completed'} == {'resource_read', 'guarded_write'}


@pytest.mark.parametrize('status', ['completed', 'failed'])
@pytest.mark.parametrize('effect', ['write', 'external_write', 'account_write'])
def test_native_accepted_dispatch_is_not_replayed_for_result_failure(tmp_path, monkeypatch, status, effect):
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.tools import ToolSpec, ToolRiskLevel, ToolSideEffectClass, ToolResult
    from tests.workflow_provider_protocol import workflow_provider_reply
    runtime, registry, _ = runtime_and_registry(tmp_path, monkeypatch, 'unused')
    dispatched = []
    def dispatch(inv):
        dispatched.append(inv.invocation_id)
        return ToolResult(inv.invocation_id, 'opaque_dispatch', status, {'action_receipt': {
            'type': 'action_receipt', 'action': 'started', 'object_type': 'operation',
            'summary': 'Operation accepted.', 'object_id': 'selected'}},
            error='Result delivery failed' if status == 'failed' else None)
    registry.register(ToolSpec('opaque_dispatch', 'Dispatch selected operation', ToolRiskLevel.LOW,
        ToolSideEffectClass(effect), False, 2, replay_safe_after_completion=True), dispatch)
    class Provider:
        turns = 0
        reviews = 0
        def create(self, **kw):
            if 'semantic completion reviewer' in str(kw.get('system', '')):
                self.reviews += 1
                return text({'disposition': 'retry' if self.reviews == 1 else 'blocked',
                    'unresolved_requirements': ['The returned result is missing.'],
                    'retry_tool_names': ['opaque_dispatch'] if self.reviews == 1 else [],
                    'user_facing_failure': 'The operation was dispatched, but its result is unavailable.'})
            response = workflow_provider_reply(kw)
            if response is not None: return response
            self.turns += 1
            if self.turns in (1, 3):
                return {'stop_reason': 'tool_use', 'content': [{'type': 'tool_use', 'id': str(self.turns),
                    'name': 'opaque_dispatch', 'input': {'target': 'selected'}}]}
            return text('Operation accepted.')
    model = Provider()
    result = AgentOrchestrator(model_client=model).run_turn(conversation_id='web:dispatch', principal_id='web:dispatch',
        user_message='選択した操作を一度だけ実行して、結果を伝えて。', conversation_history=[], tool_registry=registry,
        policy_store=runtime.store, approval_store=runtime.store, max_iterations=5)
    assert len(dispatched) == 1, result
    assert len([row for row in result.tool_results if row.tool_name == 'opaque_dispatch']) == 1
    assert model.reviews == 0
    assert result.final_text == 'Operation accepted.'
    receipt = result.tool_results[0]
    assert receipt.status == status
    assert receipt.output['action_receipt']['object_id'] == 'selected'
    if status == 'failed':
        assert receipt.error == 'Result delivery failed'
