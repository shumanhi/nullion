"""Real graph/SQLite/Web boundary; only the external model and source are faked."""
import json
import os
import statistics
import time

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


@pytest.mark.parametrize('name', ['sensor_read', 'inventory_read', 'opaque_adapter'])
@pytest.mark.parametrize('prompt', ['Report the selected resource value.', '選択した対象の値を教えて。', 'Indica el valor seleccionado.'])
def test_successful_calls_still_review_and_correct_the_delivered_answer(tmp_path, monkeypatch, name, prompt):
    from nullion.agent_orchestrator import AgentOrchestrator
    runtime, registry, calls = runtime_and_registry(tmp_path, monkeypatch, name)
    provider = ReasoningProvider(name, correction=True)
    result = AgentOrchestrator(model_client=provider).run_turn(conversation_id='web:review', principal_id='web:review',
        user_message=prompt, conversation_history=[], tool_registry=registry,
        policy_store=runtime.store, approval_store=runtime.store, max_iterations=5)
    assert result.final_text == 'Observed value: 7.' and result.response_fulfilled is True
    assert len(calls) == 1 and provider.agent_calls == 2
    assert provider.contract_calls == provider.review_calls == 0
    assert result.outcome_review_receipt is None


def test_unsupported_expiry_opinion_cannot_create_a_clarification_gate(tmp_path, monkeypatch):
    from nullion.agent_orchestrator import AgentOrchestrator
    runtime, registry, calls = runtime_and_registry(tmp_path, monkeypatch, 'resource_read')
    provider = ReasoningProvider('resource_read', needs_input=True)
    result = AgentOrchestrator(model_client=provider).run_turn(conversation_id='web:review', principal_id='web:review',
        user_message='Vérifie cette date.', conversation_history=[], tool_registry=registry,
        policy_store=runtime.store, approval_store=runtime.store, max_iterations=4)
    assert result.response_fulfilled is True
    assert result.final_text == 'Observed value: 7.'
    assert not result.response_presentation.get('needs_input')
    assert len(calls) == 1




def test_plain_turns_reason_in_existing_call_without_review_dependency(tmp_path, monkeypatch):
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.workflow_reasoning import WORKFLOW_REASONING_INSTRUCTION
    import nullion.agent_orchestrator as module
    from nullion.tools import ToolRegistry
    runtime, _, _ = runtime_and_registry(tmp_path, monkeypatch, 'unused')
    calls = []
    class Provider:
        def create(self, **kw):
            calls.append(kw)
            assert WORKFLOW_REASONING_INSTRUCTION in kw['system']
            return text('Bonjour.')
    assert not hasattr(module, "_perform_completion_review")
    runner = AgentOrchestrator(model_client=Provider()); elapsed = []
    for prompt in ['Bonjour', 'こんにちは', 'Hola', '안녕', 'Hello']:
        started = time.monotonic()
        result = runner.run_turn(conversation_id='web:plain', principal_id='web:plain', user_message=prompt,
            conversation_history=[], tool_registry=ToolRegistry(), policy_store=runtime.store, approval_store=runtime.store)
        elapsed.append(time.monotonic() - started)
        assert result.final_text == 'Bonjour.'
    assert len(calls) == 5 and statistics.mean(elapsed) < .1 and max(elapsed) < .2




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


def test_real_web_ui_renders_corrected_outcome_and_stores_review_evidence(tmp_path, monkeypatch):
    from playwright.sync_api import sync_playwright, expect
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion import web_app, chat_store
    from tests.e2e.test_web_surface_contracts import _UvicornThread, _free_port
    runtime, registry, calls = runtime_and_registry(tmp_path, monkeypatch, 'weather_forecast')
    for name, value in {'NULLION_ENV_FILE': str(tmp_path / 'none.env'), 'NULLION_TASK_PLANNER_FEED_MODE': 'off',
                        'NULLION_CHAT_STARTUP_WARMUP': '0', 'NULLION_ACTIVITY_TRACE_ENABLED': '0'}.items():
        monkeypatch.setenv(name, value)
    monkeypatch.setattr(chat_store, '_store', None)
    class Provider(ReasoningProvider):
        def create(self, **kw):
            names = {row['name'] for row in kw.get('tools', [])}
            system = kw.get('system', '')
            if 'select_attachment_format' in names:
                return {'stop_reason': 'tool_use', 'content': [{'type': 'tool_use', 'id': 'format', 'name': 'select_attachment_format',
                    'input': {'extension': None, 'confidence': 1, 'embedded_media_extensions': []}}]}
            if 'relationship' in system and 'target_index' in system:
                return text({'relationship': 'independent', 'effect': 'none', 'confidence': 1, 'target_index': None})
            if 'Return JSON only for a single already-selected read-only tool' in system:
                return text({'use_direct': False, 'arguments': {}})
            if 'request_tool_scope' in names and 'weather_forecast' not in names:
                return {'stop_reason': 'tool_use', 'content': [{'type': 'tool_use', 'id': 'scope', 'name': 'request_tool_scope',
                    'input': {'capabilities': ['weather'], 'tool_names': ['weather_forecast']}}]}
            if not names and not ('material-requirements planner' in system or 'semantic completion reviewer' in system):
                return text({})
            return super().create(**kw)
    provider = Provider('weather_forecast', correction=True)
    runtime.model_client = provider
    app = web_app.create_app(runtime, orchestrator=AgentOrchestrator(model_client=provider), registry=registry)
    with _UvicornThread(app, _free_port()) as server, sync_playwright() as pw:
        browser = pw.chromium.launch(headless=True, args=['--no-sandbox'])
        try:
            context = browser.new_context()
            context.add_init_script('localStorage.setItem("nullion_conv_id", "web:universal-ui");')
            page = context.new_page(); page.goto(server.base_url)
            page.locator('#user-input').fill('/chat 選択した対象の値を教えて。')
            page.locator('#send-btn').click()
            expect(page.locator('#messages')).to_contain_text('Observed value: 7.', timeout=20000)
            assert 'Observed value: 8.' not in page.locator('#messages').inner_text()
            assert len(calls) == 1 and provider.review_calls == 0
            events = runtime.store.list_conversation_events('web:universal-ui')
            assert not any(row.get('event_type') == 'conversation.completion_review' for row in events)
            turn = next(row for row in reversed(events) if row.get('event_type') == 'conversation.chat_turn')
            assert turn['assistant_reply'] == 'Observed value: 7.'
            assert any(row['tool_name'] == 'weather_forecast' and row['status'] == 'completed' for row in turn['tool_results'])
        finally:
            browser.close()


@pytest.mark.asyncio
async def test_real_deep_agent_uses_shared_outcome_repair_before_publishing_context(tmp_path, monkeypatch):
    import asyncio
    from nullion.deep_agent_runner import DeepAgentMiniAgentRunner
    from nullion.mini_agent_runner import MiniAgentConfig
    from nullion.context_bus import ContextBus
    from nullion.task_queue import TaskRecord, TaskStatus, TaskPriority
    runtime, registry, calls = runtime_and_registry(tmp_path, monkeypatch, 'resource_read')
    provider = ReasoningProvider('resource_read', correction=True)
    task = TaskRecord(task_id='child', group_id='group', conversation_id='web:delegated', principal_id='web:delegated',
        title='Read resource', description='選択した対象の値を教えて。', status=TaskStatus.RUNNING,
        priority=TaskPriority.NORMAL, allowed_tools=['resource_read'], dependencies=[], context_key_out='observed')
    context = ContextBus()
    result = await DeepAgentMiniAgentRunner().run(MiniAgentConfig('reader', task, timeout_s=30),
        anthropic_client=provider, tool_registry=registry, policy_store=runtime.store,
        approval_store=runtime.store, context_bus=context, progress_queue=asyncio.Queue())
    assert result.status == 'success', result
    assert result.output == 'Observed value: 7.' and len(calls) == 1
    # Only the dispatcher may publish after acquiring the completion transition.
    assert result.context_out == 'Observed value: 7.'
    assert context.get('observed', group_id='group') is None
    assert provider.review_calls == 0
    assert result.verified_turn_result.response_fulfilled is True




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


@pytest.mark.asyncio
async def test_delegated_timeout_during_preflight_cannot_start_a_late_write(tmp_path, monkeypatch):
    import asyncio
    from threading import Event
    from nullion.deep_agent_runner import DeepAgentMiniAgentRunner
    from nullion.mini_agent_runner import MiniAgentConfig
    from nullion.context_bus import ContextBus
    from nullion.task_queue import TaskRecord, TaskStatus, TaskPriority
    from nullion.tools import ToolSpec, ToolRiskLevel, ToolSideEffectClass, ToolResult
    runtime, registry, _ = runtime_and_registry(tmp_path, monkeypatch, 'resource_read')
    started, release, finished = Event(), Event(), Event()
    writes = []
    registry.register(ToolSpec('resource_write', 'Change resource', ToolRiskLevel.LOW, ToolSideEffectClass.WRITE, False, 2),
        lambda inv: writes.append(inv) or ToolResult(inv.invocation_id, inv.tool_name, 'completed', {'value': 7}))
    class Provider:
        def create(self, **kw):
            if 'Workflow action preflight.' in kw.get('system', ''):
                started.set(); release.wait(5); finished.set()
                return text({'decision': 'proceed', 'issues': []})
            started.set(); release.wait(5); finished.set()
            return {'stop_reason': 'tool_use', 'content': [{'type': 'tool_use', 'id': 'w', 'name': 'resource_write', 'input': {}}]}
    task = TaskRecord('child', 'group', 'web:timeout', 'web:timeout', 'Change resource', 'Apply selected change.',
        TaskStatus.RUNNING, TaskPriority.NORMAL, ['resource_write'], [])
    pending = asyncio.create_task(DeepAgentMiniAgentRunner().run(MiniAgentConfig('writer', task, timeout_s=.3),
        anthropic_client=Provider(), tool_registry=registry, policy_store=runtime.store,
        approval_store=runtime.store, context_bus=ContextBus(), progress_queue=asyncio.Queue()))
    assert await asyncio.to_thread(started.wait, 5)
    result = await asyncio.wait_for(pending, timeout=3)
    assert result.status == 'failure' and not writes
    release.set()
    assert await asyncio.to_thread(finished.wait, 3)
    await asyncio.sleep(.1)
    assert not writes


@pytest.mark.asyncio
@pytest.mark.parametrize('mode', ['malformed', 'missing_task', 'contradictory', 'clarify'])
async def test_combined_delivery_ignores_retired_grade_fields(tmp_path, mode):
    from nullion.result_aggregator import ResultAggregator, GroupState
    from nullion.task_queue import TaskGroup, TaskRegistry, TaskRecord, TaskResult, TaskStatus, TaskPriority
    task = TaskRecord('child', 'g', 'web:g', 'web:g', 'Read value', 'Report value', TaskStatus.COMPLETE,
        TaskPriority.NORMAL, [], [], result=TaskResult('child', 'success', 'Value: 7.'))
    group = TaskGroup('g', 'web:g', 'Report value and unit', tasks=[task])
    class Provider:
        def create(self, **kw):
            if 'You are summarizing the results' not in kw.get('system', ''):
                return text({})
            if mode == 'malformed':
                return text('invalid JSON')
            return text({'status': 'needs_user_input' if mode == 'clarify' else 'complete',
                'answer': 'Value: 7.', 'evaluated_task_ids': [] if mode == 'missing_task' else ['child'],
                'missing_outcomes': ['The unit is missing.'] if mode in {'contradictory', 'clarify'} else [],
                **({'question': 'Which unit should I use?', 'options': ['Metric', 'Imperial']} if mode == 'clarify' else {})})
    registry = TaskRegistry(); await registry.add_group(group)
    wire = []
    async def deliver(_conversation, value, **kw):
        if not kw.get('is_status'): wire.append(value)
        return True
    aggregator = ResultAggregator(deliver_fn=deliver, task_registry=registry, model_client=Provider(),
        outbox_path=tmp_path/'outbox.db')
    await aggregator._on_group_complete(GroupState('g', 'web:g', group.original_message), group)
    assert group.planner_metadata['delivery_status'] == 'completed'
    assert aggregator._outbox.get('g')['work_complete'] is True
    assert wire
    if mode == 'clarify': assert '1. Metric\n2. Imperial' in wire[-1]
    else:
        assert 'Value: 7.' in wire[-1] and 'Review warning:' not in wire[-1]
        assert group.planner_metadata['outcome_verified'] is True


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




def test_review_receipt_survives_temporary_tool_scope_and_delivery_bookkeeping(tmp_path, monkeypatch):
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.agent_turn.recovery import _FocusedRecoveryToolRegistry
    from nullion.tools import ToolSpec, ToolRiskLevel, ToolSideEffectClass
    runtime, registry, calls = runtime_and_registry(tmp_path, monkeypatch, 'resource_read')
    registry.register(ToolSpec('unrelated_read', 'Read another resource', ToolRiskLevel.LOW,
        ToolSideEffectClass.READ, False, 2), lambda invocation: pytest.fail('Unrelated resource was read'))
    provider = ReasoningProvider('resource_read')
    runner = AgentOrchestrator(model_client=provider)
    focused = _FocusedRecoveryToolRegistry(registry, {'resource_read'})
    kw = dict(conversation_id='web:scope', principal_id='web:scope', user_message='Report the selected value.',
        conversation_history=[], policy_store=runtime.store, approval_store=runtime.store)
    result = runner.run_turn(**kw, tool_registry=focused)
    count = (provider.agent_calls, provider.review_calls, provider.contract_calls)
    result.tool_results[-1].output['artifact_delivery_manifest'] = {'version': 1, 'selected_paths': []}
    same = runner.review_turn_result(result, **kw, tool_registry=registry)
    assert same is result and count == (provider.agent_calls, provider.review_calls, provider.contract_calls)
    assert len(calls) == 1


@pytest.mark.parametrize('postcode', ['A1B2C3', '84205', 'Z-α7'])
@pytest.mark.parametrize('matching', [True, False])
def test_weather_chat_refines_parent_locality_using_structured_postal_evidence(tmp_path, monkeypatch, postcode, matching):
    from fastapi.testclient import TestClient
    from urllib.parse import urlparse, parse_qs
    from nullion import chat_store
    from nullion.web_app import create_app
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.tools import ToolRegistry, register_weather_forecast_tool
    runtime, _, _ = runtime_and_registry(tmp_path, monkeypatch, 'unused')
    monkeypatch.setattr(chat_store, '_store', None)
    monkeypatch.setenv('NULLION_TASK_PLANNER_FEED_MODE', 'off')
    calls = []
    def source(url, timeout):
        calls.append(url)
        query = parse_qs(urlparse(url).query)
        if 'geocoding-api' in url:
            return {'results': [{'name': 'Parent locality', 'latitude': 1, 'longitude': 2,
                'postcodes': [postcode, 'another-code']}]}
        if 'nominatim' in url:
            assert query['q'] == [postcode]
            return [{'lat': '3', 'lon': '4', 'display_name': 'Selected area ' + postcode,
                'address': {'postcode': postcode if matching else 'different-code', 'country': 'Fixture'}}]
        assert query['latitude'] == ['3.0'] and query['longitude'] == ['4.0']
        return {'current': {'temperature_2m': 52, 'weather_code': 0}, 'daily': {}, 'timezone': 'UTC'}
    registry = register_weather_forecast_tool(ToolRegistry(), json_get=source)
    class Provider:
        def create(self, **kw):
            from tests.workflow_provider_protocol import workflow_provider_reply
            reply = workflow_provider_reply(kw)
            if reply is not None: return reply
            if not calls:
                return {'stop_reason': 'tool_use', 'content': [{'type': 'tool_use', 'id': 'forecast',
                    'name': 'weather_forecast', 'input': {'location_text': postcode}}]}
            return text('The selected forecast is 52°F.')
    with TestClient(create_app(runtime, AgentOrchestrator(model_client=Provider()), registry)) as api:
        response = api.post('/api/chat', json={'text': '選択した地域の天気：' + postcode, 'conversation_id': 'web:postal'})
        assert response.status_code == 200, response.text
        value = response.json()
    assert len([url for url in calls if 'nominatim' in url]) == 1
    forecast_calls = [url for url in calls if urlparse(url).netloc == 'api.open-meteo.com']
    assert len(forecast_calls) == int(matching)
    turn = next(row for row in reversed(runtime.store.list_conversation_events('web:postal'))
        if row.get('event_type') == 'conversation.chat_turn')
    result = next(row for row in turn['tool_results'] if row['tool_name'] == 'weather_forecast')
    if matching:
        assert result['output']['location']['postal_code'] == postcode
        assert '52' in value['text']
    else:
        assert result['status'] == 'failed' and '52' not in value['text']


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


@pytest.mark.parametrize('owner,prompt', [('opaque_worker', 'この条件を90秒監視して通知して。'), ('مراقب', 'راقب هذا الشرط لمدة 90 ثانية وأبلغني.')])
def test_accepted_background_setup_finishes_without_waiting_for_future_match(tmp_path, monkeypatch, owner, prompt):
    import sqlite3
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.tools import ToolSpec, ToolResult, ToolRiskLevel, ToolSideEffectClass
    from tests.workflow_provider_protocol import workflow_provider_reply
    runtime, registry, _ = runtime_and_registry(tmp_path, monkeypatch, 'unused')
    registry.register(ToolSpec('collection_read', 'Read selected collection', ToolRiskLevel.LOW,
        ToolSideEffectClass.READ, False, 2), lambda inv: ToolResult(inv.invocation_id, inv.tool_name, 'completed',
            {'items': [{'value': 7}], 'item_count': 1, 'coverage': {'scope_found': True, 'truncated': False},
             'source_record_collections': [{'path': ['items'], 'change_identity_fields': ['value']}]}))
    with sqlite3.connect(runtime.checkpoint_path) as db:
        db.execute('CREATE TABLE accepted_jobs (id TEXT PRIMARY KEY, state TEXT)')
    writes = []
    def accept(inv):
        writes.append(inv.invocation_id)
        with sqlite3.connect(runtime.checkpoint_path) as db:
            db.execute('INSERT INTO accepted_jobs VALUES (?,?)', ('job-a', 'waiting'))
        return ToolResult(inv.invocation_id, inv.tool_name, 'completed', {
            'action_receipt': {'type': 'action_receipt', 'action': 'accepted', 'object_type': 'background_job',
                'object_id': 'job-a', 'summary': 'Configured the requested observation.', 'delivery_required': True},
            'deferred_execution': {'version': 1, 'phase': 'accepted', 'owner': owner, 'handle': 'job-a',
                'configuration': {'duration_seconds': 90, 'condition': 'selected-condition'}}, 'state': 'active'})
    registry.register(ToolSpec('opaque_accept', 'Accept a background observation', ToolRiskLevel.LOW,
        ToolSideEffectClass.WRITE, False, 2), accept)
    class Provider:
        step = 0
        checks = 0
        def create(self, **kw):
            if 'Workflow action preflight.' in str(kw.get('system', '')):
                packet = json.loads(kw['messages'][0]['content'][0]['text'])
                observed = next(row for row in packet['execution_evidence'] if row['tool_name'] == 'collection_read')
                assert observed['output']['item_count'] == 1
                assert observed['output']['coverage'] == {'scope_found': True, 'truncated': False}
                assert observed['output']['source_record_collections'][0]['change_identity_fields'] == ['value']
            if 'material-requirements planner' in str(kw.get('system', '')) or 'semantic completion reviewer' in str(kw.get('system', '')):
                packet = json.loads(kw['messages'][0]['content'][0]['text'])
                assert packet['accepted_background_execution'][0]['owner'] == owner
                assert packet['accepted_background_execution'][0]['configuration']['duration_seconds'] == 90
                self.checks += 1
                if 'material-requirements planner' in str(kw.get('system', '')):
                    contract = {'all_material_requirements_enumerated': True, 'requested_artifact_extensions': [],
                        'material_requirements': [
                            {'requirement': 'Configure the selected background task', 'requirement_kind': 'action',
                             'evidence_subject_id': 'setup', 'eligible_evidence_tool_names': ['opaque_accept']},
                            {'requirement': 'Verify source preparation', 'requirement_kind': 'constraint',
                             'delivery_required': False, 'evidence_subject_id': 'source', 'eligible_evidence_tool_names': ['collection_read']}]}
                    for row in contract['material_requirements']:
                        row.setdefault('completion_owner', 'producer')
                        row.setdefault('delivery_required', True)
                        row['artifact_member_subject_ids'] = []
                    from jsonschema import Draft202012Validator
                    Draft202012Validator(packet['material_requirement_response_schema']).validate(contract)
                    return text(contract)
            reply = workflow_provider_reply(kw, action=True)
            if reply is not None:
                if 'semantic completion reviewer' in str(kw.get('system', '')):
                    coverage = json.loads(reply['content'][0]['text'])
                    for row in coverage['material_requirements']:
                        if row['requirement_id'] == 'r2': row['draft_covered'] = False
                    reply['content'][0]['text'] = json.dumps(coverage)
                return reply
            self.step += 1
            if self.step == 1:
                return {'stop_reason': 'tool_use', 'content': [{'type': 'tool_use', 'id': 'prepare', 'name': 'collection_read', 'input': {}}]}
            if self.step == 2:
                return {'stop_reason': 'tool_use', 'content': [{'type': 'tool_use', 'id': 'start', 'name': 'opaque_accept', 'input': {}}]}
            return text('Configured the requested observation. The background condition is still pending.')
    model = Provider()
    result = AgentOrchestrator(model_client=model).run_turn(conversation_id='web:background', principal_id='web:background',
        user_message=prompt, conversation_history=[], tool_registry=registry, policy_store=runtime.store,
        approval_store=runtime.store, max_iterations=4)
    assert result.response_fulfilled is True and 'still pending' in result.final_text, result
    assert len(writes) == 1 and model.checks == 0
    assert '7' not in result.final_text
    assert result.final_text.count('Configured the requested observation.') == 1
    assert [row.tool_name for row in result.tool_results] == ['collection_read', 'opaque_accept']
    with sqlite3.connect(runtime.checkpoint_path) as db:
        assert db.execute('SELECT state FROM accepted_jobs').fetchone()[0] == 'waiting'
    assert not any(row.get('event_type') == 'conversation.completion_requirement_contract'
        for row in runtime.store.list_conversation_events('web:background'))




@pytest.mark.parametrize('prompt', ['Report the selected resource value.', '選択した対象の値を教えて。'])
def test_recovered_read_plan_does_not_revive_a_blocked_preparatory_step(tmp_path, monkeypatch, prompt):
    from datetime import datetime, timezone
    from nullion.agent_orchestrator import AgentOrchestrator, TurnContinuationEvidence
    from nullion.agent_turn.recovery import _BlockedToolRegistry
    from nullion.tools import ToolInvocation, ToolResult, ToolSpec, ToolRiskLevel, ToolSideEffectClass
    from nullion.turn_context_policy import ScopedTurnToolRegistry, TurnToolScopeDecision, build_turn_tool_evidence
    from nullion.task_frames import (TaskFrame, TaskFrameStatus, TaskFrameOperation, TaskFrameExecutionContract,
        TaskFrameOutputContract, TaskFrameFinishCriteria)
    runtime, registry, reads = runtime_and_registry(tmp_path, monkeypatch, 'resource_read')
    registry.get_spec('resource_read').capability_tags = ('web',)
    registry.register(ToolSpec('browser_navigate', 'Prepare selected source', ToolRiskLevel.LOW,
        ToolSideEffectClass.READ, False, 2, capability_tags=('web',)),
        lambda inv: ToolResult(inv.invocation_id, inv.tool_name, 'failed', {'reason': 'handler_timeout'}, 'Source preparation timed out'))
    cid = 'web:recovered-read'
    failed = registry.invoke(ToolInvocation('preparation', 'browser_navigate', cid, {}))
    scoped = ScopedTurnToolRegistry(registry, evidence=build_turn_tool_evidence(user_message=prompt, conversation_result=None),
        tool_scope_decision=TurnToolScopeDecision(requested_tool_names=('browser_navigate', 'resource_read'),
            required_tool_names=('browser_navigate', 'resource_read'), web_action='live_research', valid=True))
    blocked = _BlockedToolRegistry(scoped, {'browser_navigate'})
    scope, recovered = blocked.apply_scope_request(ToolInvocation('new-plan', 'request_tool_scope', cid,
        {'capabilities': ['web'], 'tool_names': ['resource_read'], 'required_tool_names': ['resource_read']}))
    assert scope.status == 'completed', scope
    assert scope.output['retired_preparatory_read_tools'] == ['browser_navigate']
    observed = recovered.invoke(ToolInvocation('replacement', 'resource_read', cid, {}))
    now = datetime.now(timezone.utc)
    frame = TaskFrame('selected-frame', cid, 'branch', 'parent', None, TaskFrameStatus.ACTIVE,
        TaskFrameOperation.ANSWER_WITH_CONTEXT, None, TaskFrameExecutionContract(), TaskFrameOutputContract(),
        TaskFrameFinishCriteria(required_tool_completion=('browser_navigate', 'resource_read')), prompt, now, now)
    runtime.store.add_task_frame(frame); runtime.store.set_active_task_frame_id(cid, frame.frame_id)
    recovered.turn_continuation_evidence = TurnContinuationEvidence(cid, cid, ('parent',),
        (failed, scope, observed), same_request_retry=True, user_message=prompt)
    class Provider(ReasoningProvider):
        def create(self, **kw):
            if 'material-requirements planner' in str(kw.get('system', '')) or 'semantic completion reviewer' in str(kw.get('system', '')):
                return super().create(**kw)
            self.agent_calls += 1
            return text('Observed value: 7.')
    model = Provider('resource_read')
    result = AgentOrchestrator(model_client=model).run_turn(conversation_id=cid, principal_id=cid,
        user_message=prompt, conversation_history=[], tool_registry=recovered,
        policy_store=runtime.store, approval_store=runtime.store)
    assert result.response_fulfilled is True and '7' in result.final_text, result
    assert len(reads) == 1 and model.agent_calls == 1
    assert result.tool_results[0].status == 'failed'
    runtime.checkpoint(force=True)


def test_invalid_tracker_setup_is_corrected_using_verified_probe_without_retiring_capability(tmp_path, monkeypatch):
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.live_tracking_tools import register_live_tracker_tools, tracker_store_for_registry
    from nullion.tool_repair_contract import tool_repair_kind
    from nullion.tools import ToolSpec, ToolRiskLevel, ToolSideEffectClass, ToolResult
    from tests.workflow_provider_protocol import workflow_provider_reply
    runtime, registry, _ = runtime_and_registry(tmp_path, monkeypatch, 'unused')
    registry.live_tracker_store_path = tmp_path/'live-trackers.db'
    from nullion.turn_context_policy import TurnToolScopeDecision
    registry.turn_tool_scope_decision = TurnToolScopeDecision(tracking_mode='live', required_tool_names=('create_live_tracker',), valid=True)
    registry.register(ToolSpec('probe_read', 'Read selected observation', ToolRiskLevel.LOW,
        ToolSideEffectClass.READ, False, 2, input_schema={'type':'object','properties':{'scope':{'type':'string'}}}),
        lambda inv: ToolResult(inv.invocation_id, inv.tool_name, 'completed', {'value':7}))
    results=[]
    class Provider:
        step=0
        def create(self, **kw):
            if 'material-requirements planner' in str(kw.get('system','')):
                return text({'all_material_requirements_enumerated':True,'requested_artifact_extensions':[],
                    'material_requirements':[{'requirement':'Start the requested observation', 'requirement_kind':'action',
                        'evidence_subject_id':'setup','eligible_evidence_tool_names':['create_live_tracker']}]})
            if 'semantic completion reviewer' in str(kw.get('system','')):
                packet=json.loads(kw['messages'][0]['content'][0]['text'])
                if not any(row['tool_name']=='create_live_tracker' and row['status']=='completed' for row in packet['tool_evidence']):
                    return text({'disposition':'retry','unresolved_requirements':['Correct the prepared probe and start the tracker.'],
                        'retry_tool_names':['create_live_tracker']})
            response=workflow_provider_reply(kw, action=True)
            if response is not None:return response
            self.step+=1
            if self.step==1:
                return {'stop_reason':'tool_use','content':[{'type':'tool_use','id':'read','name':'probe_read','input':{'scope':'selected'}}]}
            if self.step in (2,3):
                if self.step==3:
                    failed=next(row for row in results if row.tool_name=='create_live_tracker' and row.status=='failed')
                    assert tool_repair_kind(failed)=='correct_arguments'
                    assert failed.output['executed'] is False
                    assert not tracker_store_for_registry(registry).list('workspace_admin')
                    probe=next(row for row in failed.output['ready_prepared_probes'] if row['tool_name']=='probe_read')
                else:probe={'tool_name':'probe_read','arguments':{'scope':'different'}}
                return {'stop_reason':'tool_use','content':[{'type':'tool_use','id':'create'+str(self.step),'name':'create_live_tracker',
                    'input':{'name':'Observation correction','duration_seconds':60,'interval_seconds':5,
                        'probe':[probe],'matcher':{'kind':'structured','summary':'The selected threshold was reached.','conditions':[
                            {'step':0,'pointer':'/value','op':'greater_than','value':100}]}}}]}
            return text('The requested tracker is active for 60 seconds, checking every 5 seconds.')
    provider=Provider();register_live_tracker_tools(registry,model_client_getter=lambda:provider)
    result=AgentOrchestrator(model_client=provider).run_turn(conversation_id='web:tracker-arguments',principal_id='web:tracker-arguments',
        user_message='この条件を60秒間、5秒ごとに確認して通知して。',conversation_history=[],tool_registry=registry,
        policy_store=runtime.store,approval_store=runtime.store,tool_result_callback=results.append,max_iterations=6)
    assert result.response_fulfilled is True,(provider.step, [(row.tool_name,row.status,row.error,row.output) for row in result.tool_results])
    creates=[row for row in result.tool_results if row.tool_name=='create_live_tracker']
    assert [row.status for row in creates]==['failed','completed']
    jobs=tracker_store_for_registry(registry).list('workspace_admin');assert len(jobs)==1 and jobs[0]['state']=='active'


@pytest.mark.parametrize('prompt', ['Read my selected account record.', '選択したアカウントの記録を読んで。'])
@pytest.mark.parametrize('contradictory_input', [None, 'source_selection', 'source_resolution'])
def test_review_retains_runtime_validated_read_selection(tmp_path, monkeypatch, prompt, contradictory_input):
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.tools import ToolSpec, ToolRiskLevel, ToolSideEffectClass, ToolResult
    runtime,registry,reads=runtime_and_registry(tmp_path,monkeypatch,'account_record_read')
    selection={'message':'Selected read scope ready', 'source_evidence_verified':True,
        'connector_source_user_requested':True, 'source_selection_required':False,
        'source_resolution_required':False, 'connector_source_evidence':prompt,
        'available_tools':['account_record_read'], 'required_tool_names':['account_record_read']}
    registry.register(ToolSpec('request_tool_scope','Resolve requested read scope',ToolRiskLevel.LOW,
        ToolSideEffectClass.READ,False,2),lambda inv:ToolResult(inv.invocation_id,inv.tool_name,'completed',selection))
    class Provider(ReasoningProvider):
        def create(self,**kw):
            system=kw.get('system','')
            if 'material-requirements planner' in system:
                packet=json.loads(kw['messages'][0]['content'][0]['text'])
                assert packet['source_authorization']['source_evidence_verified'] is True
                assert packet['source_authorization']['source_selection_required'] is False
            if 'semantic completion reviewer' in system:
                packet=json.loads(kw['messages'][0]['content'][0]['text'])
                contract=packet['required_source_and_action_contract']
                assert contract['source_evidence_verified'] is True
                assert contract['connector_source_user_requested'] is True
                assert contract['source_selection_required'] is False
                scope=next(row for row in packet['tool_evidence'] if row['tool_name']=='request_tool_scope')
                assert scope['output']['source_evidence_verified'] is True
                if contradictory_input and self.review_calls == 0:
                    self.review_calls += 1
                    return text({'disposition':'needs_user_input','retry_tool_names':[],
                        'unresolved_requirements':['Choose the source again.'],
                        'user_facing_failure':'Selected source not authorized.',
                        'clarification':{'question':'Which source?', 'options':['Selected source','Cancel'],
                            'input_kind':contradictory_input}})
                if contradictory_input:
                    assert 'clarification_contradicts_verified_source_contract' in packet['review_protocol_validation_errors']
            if 'material-requirements planner' not in system and 'semantic completion reviewer' not in system and self.agent_calls==0:
                self.agent_calls+=1
                return {'stop_reason':'tool_use','content':[{'type':'tool_use','id':'scope','name':'request_tool_scope','input':{}}]}
            if 'material-requirements planner' not in system and 'semantic completion reviewer' not in system and self.agent_calls==1:
                self.agent_calls+=1
                return {'stop_reason':'tool_use','content':[{'type':'tool_use','id':'read','name':self.name,'input':{}}]}
            return super().create(**kw)
    provider=Provider('account_record_read')
    result=AgentOrchestrator(model_client=provider).run_turn(conversation_id='web:selected',principal_id='web:selected',
        user_message=prompt,conversation_history=[],tool_registry=registry,policy_store=runtime.store,
        approval_store=runtime.store,max_iterations=5)
    assert result.response_fulfilled is True and result.final_text=='Observed value: 7.'
    assert len(reads) == 1 and provider.review_calls == 0


@pytest.mark.asyncio
@pytest.mark.parametrize("dependent", [False, True])
async def test_timeout_only_hands_a_completed_input_to_a_real_consumer(tmp_path, monkeypatch, dependent):
    import asyncio
    from pathlib import Path
    from nullion.context_bus import ContextBus
    from nullion.deep_agent_runner import DeepAgentMiniAgentRunner
    from nullion.mini_agent_runner import MiniAgentConfig
    from nullion.task_queue import TaskRecord, TaskStatus, TaskPriority
    from nullion.tools import ToolSpec, ToolRiskLevel, ToolSideEffectClass, ToolResult

    runtime, registry, _ = runtime_and_registry(tmp_path, monkeypatch, "resource_read")
    path = tmp_path/"入力.json"
    path.write_text('{"n":7}')
    reads = []

    def read(invocation):
        reads.append(invocation.invocation_id)
        return ToolResult(invocation.invocation_id, "input_read", "completed",
                          {"path": str(path), "content": path.read_text()})

    class Provider(ReasoningProvider):
        def create(self, **kwargs):
            if reads:
                raise TimeoutError("writer deadline")
            return super().create(**kwargs)

    registry.register(ToolSpec("input_read", "Read data", ToolRiskLevel.LOW,
                               ToolSideEffectClass.READ, False, 2), read)
    task = TaskRecord("input", "group", "web:中", "web:中", "入力", "選択した資料",
                      TaskStatus.RUNNING, TaskPriority.NORMAL, ["input_read"], [])
    result = await DeepAgentMiniAgentRunner().run(
        MiniAgentConfig("input", task, timeout_s=12, has_dependent_consumer=dependent),
        anthropic_client=Provider("input_read"), tool_registry=registry, policy_store=runtime.store,
        approval_store=runtime.store, context_bus=ContextBus(), progress_queue=asyncio.Queue())
    assert len(reads) == 1
    assert not result.artifacts
    if dependent:
        assert result.status == "success", result
        assert Path(result.context_out["workspace_files"][0]["path"]).samefile(path)
    else:
        assert result.status == "failure", result
