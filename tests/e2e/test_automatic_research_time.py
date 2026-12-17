"""Research keeps working across surfaces while there are calls available."""

import asyncio
import json
from contextlib import ExitStack
import os
import time
from types import SimpleNamespace

import pytest

from tests.e2e.test_quoted_reply_review_and_cleanup import call, isolate
from tests.workflow_provider_protocol import workflow_provider_reply


pytestmark = pytest.mark.skipif(os.environ.get('NULLION_RUN_E2E') != '1', reason='Docker E2E')


@pytest.mark.parametrize(('surface', 'outcome', 'prompt'), [
    ('web', 'complete', 'Confirma los horarios de las dos salas.'),
    ('telegram', 'complete', '両方の会場の開館時刻を確認してください。'),
    ('web', 'source_failed', 'تحقق من وقت فتح القاعتين.'),
])
def test_complex_research_continues_without_a_time_approval(tmp_path, monkeypatch, surface, outcome, prompt,
                                                             record_property):
    from nullion import research_budget, telegram_app
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.config import load_settings
    from nullion.tools import ToolRegistry, ToolResult, ToolRiskLevel, ToolSideEffectClass, ToolSpec
    from nullion.web_app import create_app

    runtime = isolate(tmp_path, monkeypatch)
    monkeypatch.setenv('NULLION_TASK_DECOMPOSITION_ENABLED', '0')
    monkeypatch.setenv('NULLION_DOCTOR_ENABLED', 'true')
    monkeypatch.setenv('NULLION_CODE_MODE', 'off')
    monkeypatch.setenv('NULLION_RESEARCH_SECONDS', '75')
    clock = [0.]
    monkeypatch.setattr(research_budget, 'time', SimpleNamespace(monotonic=lambda: clock[0]))
    registry = ToolRegistry()
    runtime.active_tool_registry = registry
    name = 'fixture_source_read'
    values = {'a': '08:30', 'b': '11:45'}
    receipts = {}
    timeouts = []
    partial = 'Sala A: 08:30.'
    final = (partial + ' Sala B: 11:45.' if outcome == 'complete'
             else partial + ' La página de la sala B no respondió.')

    def network(invocation):
        from nullion.tools import tool_execution_remaining_seconds

        key = invocation.arguments['key']
        assert key not in receipts
        receipts[key] = invocation.invocation_id
        timeouts.append(tool_execution_remaining_seconds())
        if key == 'a':
            clock[0] = 310.
        elif outcome == 'source_failed':
            clock[0] = 370.
            return ToolResult(invocation.invocation_id, name, 'failed', {'reason': 'source_timeout'})
        else:
            clock[0] = 390.
        return ToolResult(invocation.invocation_id, name, 'completed', {'time': values[key]})

    registry.register(ToolSpec(name, 'Read the requested opening time', ToolRiskLevel.LOW,
        ToolSideEffectClass.READ, False, 120, capability_tags=('web', 'explicit_scope_only'),
        input_schema={'type': 'object', 'properties': {'key': {'enum': ['a', 'b']}}, 'required': ['key']}), network)

    def outcome_update(key):
        return {'id': key, 'status': 'verified', 'evidence': [{
            'invocation_id': receipts[key], 'json_pointer': '/time', 'value': values[key]}]}

    class Provider:
        phase = 0
        error = None

        def create(self, **kwargs):
            if reply := workflow_provider_reply(kwargs, completion=False):
                return reply
            try:
                self.phase += 1
                if self.phase == 5 and outcome == 'complete':
                    self.time_ref = next(payload['output']['evidence_refs']['/time']
                        for message in kwargs['messages'] for block in message['content']
                        if block.get('type') == 'tool_result'
                        for payload in [json.loads(block['content'][0]['text'])]
                        if payload['invocation_id'] == receipts['b'])
                step = self.propose({row['name'] for row in kwargs['tools']})
                step['content'][0]['id'] += f'-{self.phase}'
                return step
            except Exception as error:
                self.error = error
                raise

        def propose(self, tools):
            if self.phase == 1:
                return call('request_tool_scope', {'capabilities': ['web'], 'tool_names': [name],
                    'required_tool_names': [name],
                    'research_effort': 'exhaustive' if outcome == 'source_failed' else 'standard', 'required_outcomes': [
                        {'id': 'a', 'description': 'Hora de apertura de la sala A'},
                        {'id': 'b', 'description': 'Hora de apertura de la sala B'}]})
            if self.phase == 2:
                return call(name, {'key': 'a'})
            if self.phase == 3:
                return call('request_tool_scope', {'capabilities': [], 'outcome_updates': [outcome_update('a')]})
            if self.phase == 4:
                assert name in tools
                return call(name, {'key': 'b'})
            if self.phase == 5 and outcome == 'source_failed':
                return call('request_tool_scope', {'capabilities': [], 'outcome_updates': [{
                    'id': 'b', 'status': 'blocked', 'evidence': [{
                        'invocation_id': receipts['b'], 'json_pointer': '/reason', 'value': 'source_timeout'}]}]})
            assert self.phase == (5 if outcome == 'complete' else 6)
            assert 'present_research_answer' in tools
            return call('present_research_answer', {'answer': final,
                'outcome_updates': [{'id': 'b', 'status': 'verified', 'evidence': [
                    {'evidence_ref': self.time_ref}]}] if outcome == 'complete' else []})


    model = Provider()
    orchestrator = AgentOrchestrator(model_client=model)
    app = create_app(runtime, orchestrator, registry)
    with ExitStack() as stack:
        if surface == 'web':
            from playwright.sync_api import expect, sync_playwright
            from tests.e2e.test_web_surface_contracts import _UvicornThread, _free_port

            server = stack.enter_context(_UvicornThread(app, _free_port()))
            playwright = stack.enter_context(sync_playwright())
            browser = playwright.chromium.launch(headless=True)
            stack.callback(browser.close)
            page = browser.new_page()
            page.goto(server.base_url, wait_until='domcontentloaded')
            page.wait_for_function('() => ws && ws.readyState === WebSocket.OPEN')
            assert page.locator('#messages .approval-bubble').count() == 0
            page.locator('#user-input').fill(prompt)
            started = time.perf_counter()
            page.locator('#send-btn').click()
            expect(page.locator('#messages')).to_contain_text(final, timeout=12000)
            assert page.locator('#messages .approval-bubble').count() == 0
        else:
            settings = load_settings(env={'NULLION_TELEGRAM_OPERATOR_CHAT_ID': '77',
                'NULLION_TELEGRAM_CHAT_ENABLED': 'true',
                'NULLION_TELEGRAM_BOT_TOKEN': '123456:abcdefghijklmnopqrstuvwxyz'})
            service = telegram_app.ChatOperatorService(runtime=runtime, settings=settings, bot_token='fixture',
                operator_chat_id='77', model_client=model, agent_orchestrator=orchestrator)
            delivered = []

            async def reply_text(value, **kwargs):
                delivered.append(value)
                assert kwargs.get('reply_markup') is None
                return SimpleNamespace(message_id=702)

            async def send_action(**kwargs):
                pass

            message = SimpleNamespace(text=prompt, caption=None, reply_to_message=None, chat_id=77, message_id=701,
                from_user=SimpleNamespace(id=77), chat=SimpleNamespace(id=77, send_action=send_action),
                reply_text=reply_text, edit_text=reply_text)
            started = time.perf_counter()
            asyncio.run(service.on_message(SimpleNamespace(message=message, update_id=701),
                SimpleNamespace(bot=SimpleNamespace(id=888))))
            assert any(final in reply for reply in delivered), delivered
        elapsed = time.perf_counter() - started
    if model.error:
        raise model.error
    assert list(receipts) == ['a', 'b'] and len(set(receipts.values())) == 2
    assert all(119 < timeout <= 120 for timeout in timeouts), timeouts
    turns = runtime.store.list_recent_conversation_events(event_type='conversation.chat_turn')
    turn = next(row for row in turns if row['user_message'] == prompt)
    assert final in turn['assistant_reply']
    assert not runtime.store.list_approval_requests()
    budget_events = runtime.store.list_recent_conversation_events(turn['conversation_id'],
        event_type='conversation.research_budget')
    result = budget_events[-1]
    assert result['usage']['research_native_calls'] == 2
    assert result['usage']['research_elapsed_ms'] >= 370_000
    assert set(result['limits']) == {'model_calls', 'native_calls'}
    assert result['reason'] is None
    record_property('elapsed_seconds', elapsed)
    assert elapsed < 10, elapsed


@pytest.mark.parametrize('conditional', [False, True])
def test_telegram_final_draft_survives_an_unfinished_required_step(tmp_path, monkeypatch, record_property, conditional):
    from nullion import research_budget, telegram_app
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.config import load_settings
    from nullion.tools import ToolRegistry, ToolResult, ToolRiskLevel, ToolSideEffectClass, ToolSpec
    from tests.e2e.test_quoted_reply_review_and_cleanup import text

    runtime = isolate(tmp_path, monkeypatch)
    monkeypatch.setenv('NULLION_CODE_MODE', 'off')
    monkeypatch.setenv('NULLION_TASK_DECOMPOSITION_ENABLED', '0')
    monkeypatch.setenv('NULLION_RESEARCH_TOOL_CALLS', '1' if conditional else '2')
    monkeypatch.setenv('NULLION_RESEARCH_WRITING_SECONDS', '10' if conditional else '1')
    monkeypatch.setenv('NULLION_RESEARCH_WRITING_CALLS', '2' if conditional else '1')
    clock = [10.]
    monkeypatch.setattr(research_budget, 'time', SimpleNamespace(monotonic=lambda: clock[0]))
    registry = ToolRegistry()
    runtime.active_tool_registry = registry
    first, required = 'fixture_read_state', 'fixture_confirm_state'
    attempts = []
    answer = '状態は「審査中」です。手続きの完了は確認できませんでした。'
    prompt = '手続きの状態を調べ、完了したか確認してください。'

    def native_read(invocation):
        name = invocation.tool_name
        attempts.append(name)
        if name == required:
            clock[0] += 1.1
            return ToolResult(invocation.invocation_id, name, 'failed', {'reason': 'source_timeout'})
        if conditional:
            clock[0] += 1.1
        return ToolResult(invocation.invocation_id, name, 'completed', {'status': '審査中'})

    def research_observation(arguments, result):
        return arguments.get('observe') is True

    for name in (first, required):
        registry.register(ToolSpec(name, 'Read the requested workflow state', ToolRiskLevel.LOW,
            ToolSideEffectClass.READ, False, 3, capability_tags=('web', 'explicit_scope_only'),
            research_observation=research_observation if conditional and name == required else None,
            input_schema={'type': 'object', 'properties': {
                'observe': {'type': 'boolean'}, 'record_id': {'type': 'string'}}}), native_read)

    class Provider:
        phases = 0
        final_tools = None

        def create(self, **kwargs):
            if protocol := workflow_provider_reply(kwargs, completion=False):
                return protocol
            self.phases += 1
            if self.phases == 1:
                return call('request_tool_scope', {'capabilities': ['web'], 'tool_names': [first, required],
                    'required_tool_names': [first, required], 'required_outcomes': [
                        {'id': 'completion', 'kind': 'action', 'description': '手続きの完了'}]})
            if self.phases == 2:
                return call(first, {})
            if self.phases == 3:
                return call(required, {'observe': True})
            if self.phases == 4:
                self.final_tools = [row['name'] for row in kwargs['tools']]
                return text(answer)
            raise TimeoutError('A closed request asked for another draft')

    model = Provider()
    settings = load_settings(env={'NULLION_TELEGRAM_OPERATOR_CHAT_ID': '77',
        'NULLION_TELEGRAM_CHAT_ENABLED': 'true', 'NULLION_TELEGRAM_BOT_TOKEN': '123456:abcdefghijklmnopqrstuvwxyz'})
    service = telegram_app.ChatOperatorService(runtime=runtime, settings=settings, bot_token='fixture',
        operator_chat_id='77', model_client=model, agent_orchestrator=AgentOrchestrator(model_client=model))
    delivered = []

    async def reply_text(value, **kwargs):
        delivered.append(value)
        return SimpleNamespace(message_id=702)

    async def send_action(**kwargs):
        pass

    message = SimpleNamespace(text=prompt, caption=None, reply_to_message=None, chat_id=77, message_id=701,
        from_user=SimpleNamespace(id=77), chat=SimpleNamespace(id=77, send_action=send_action),
        reply_text=reply_text, edit_text=reply_text)
    started = time.perf_counter()
    asyncio.run(service.on_message(SimpleNamespace(message=message, update_id=701),
        SimpleNamespace(bot=SimpleNamespace(id=888))))
    elapsed = time.perf_counter() - started
    assert model.phases == 4 and attempts == ([first] if conditional else [first, required]), (
        model.phases, model.final_tools, attempts, delivered)
    assert model.final_tools == []
    assert any(answer in reply for reply in delivered), delivered
    turns = runtime.store.list_recent_conversation_events('telegram:77', event_type='conversation.chat_turn')
    assert answer in turns[-1]['assistant_reply'] and turns[-1]['response_fulfilled'] is False
    if conditional:
        assert any(row['tool_name'] == required and row['output']['reason'] == 'research_budget_exhausted'
                   for row in turns[-1]['tool_results'])
    assert not runtime.store.list_recent_conversation_events('telegram:77', event_type='conversation.model_failure')
    record_property('elapsed_seconds', elapsed)
    assert elapsed < 4, elapsed
