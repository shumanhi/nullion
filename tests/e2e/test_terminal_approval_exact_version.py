"""An approved terminal command runs once, exactly as it was shown."""
from datetime import UTC, datetime, timedelta
import os

import pytest

from tests.e2e.test_approval_resume_delivery_contracts import setup_terminal
from tests.e2e.test_quoted_reply_review_and_cleanup import call, text
from tests.workflow_provider_protocol import workflow_provider_reply

pytestmark = pytest.mark.skipif(os.environ.get('NULLION_RUN_E2E') != '1', reason='Container E2E only')


class Model:
    def __init__(self, arguments):
        self.arguments, self.phase, self.after_denial = arguments, 0, []

    def create(self, **kw):
        protocol = workflow_provider_reply(kw, completion=True)
        if protocol is not None:
            return protocol
        names = {tool['name'] for tool in kw.get('tools', ())}
        if not names:
            return text('{}')
        self.phase += 1
        if self.phase == 1 and 'terminal_exec' not in names:
            return call('request_tool_scope', {'capabilities': ['local_shell'],
                'tool_names': ['terminal_exec'], 'required_tool_names': ['terminal_exec']})
        if self.arguments is not None:
            arguments, self.arguments = self.arguments, None
            return call('terminal_exec', arguments)
        return text('Follow-up answered.')


def runs(runtime):
    return [event for event in runtime.store.list_events() if event.event_type == 'tool.invocation.started'
            and event.payload.get('tool_name') == 'terminal_exec']


def record_commands(registry):
    commands, handler = [], registry._handlers['terminal_exec']

    def observed(invocation):
        commands.append(invocation.arguments['command'])
        return handler(invocation)
    registry._handlers['terminal_exec'] = observed
    return commands


def allow_network(runtime, *selectors):
    from nullion.policy import BoundaryKind, BoundaryPolicyRule, GLOBAL_PERMISSION_PRINCIPAL, PolicyMode
    for selector in selectors:
        runtime.store.add_boundary_policy_rule(BoundaryPolicyRule('network-' + selector, GLOBAL_PERMISSION_PRINCIPAL,
            BoundaryKind.OUTBOUND_NETWORK, PolicyMode.ALLOW, selector, 'fixture', datetime.now(UTC)))


def allow_files(runtime, tmp_path):
    from nullion.policy import BoundaryKind, BoundaryPolicyRule, GLOBAL_PERMISSION_PRINCIPAL, PolicyMode
    runtime.store.add_boundary_policy_rule(BoundaryPolicyRule('files', GLOBAL_PERMISSION_PRINCIPAL,
        BoundaryKind.FILESYSTEM_ACCESS, PolicyMode.ALLOW, '*', 'fixture', datetime.now(UTC)))


@pytest.mark.parametrize('network,shown', [((), 'Network: off'), (('*',), 'Network: all web domains'),
    (('https://b.example/*', 'https://a.example/*'), 'Network: only https://a.example/*, https://b.example/*')])
@pytest.mark.parametrize('requested', [{}, {'network_mode': 'full'}])
@pytest.mark.parametrize('decision', ['approve', 'deny'])
def test_web_delete_pauses_shows_its_network_setting_and_runs_once(tmp_path, monkeypatch, network, shown, requested, decision):
    from fastapi.testclient import TestClient
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.approval_display import approval_display_from_request
    from nullion.web_app import create_app
    runtime, registry = setup_terminal(tmp_path, monkeypatch, None)
    allow_network(runtime, *network)
    allow_files(runtime, tmp_path)
    victim = tmp_path / '資料.txt'
    victim.write_text('keep')
    model = Model({'command': f"rm -f '{victim}'", **requested})
    runtime.model_client = model
    runtime.checkpoint(force=True)
    with TestClient(create_app(runtime, AgentOrchestrator(model_client=model), registry)) as client:
        response = client.post('/api/chat', json={'text': 'ファイルを削除', 'conversation_id': 'web:exact'}).json()
        approval, = runtime.store.list_approval_requests()
        held = runtime.store.get_suspended_turn(approval.approval_id)
        assert response.get('type') == 'approval_required' or approval.approval_id in str(response), response
        assert held is not None and held.messages_snapshot and held.pending_tool_calls
        assert shown in approval_display_from_request(approval).detail
        assert str(victim) in approval_display_from_request(approval).detail
        assert victim.exists() and not runs(runtime)
        if decision == 'deny':
            assert client.post(f'/api/reject/{approval.approval_id}').status_code == 200
            assert victim.exists() and not runs(runtime)
            return
        for _ in range(2):
            reply = client.post(f'/api/approve/{approval.approval_id}', json={'mode': 'once'})
            assert reply.status_code == 200, reply.text
        assert not victim.exists() and len(runs(runtime)) == 1
        # The conversation is not stuck on the old approval, and the approval is spent.
        victim.write_text('new')
        after = client.post('/api/chat', json={'text': '次の質問', 'conversation_id': 'web:exact'}).json()
        assert 'Follow-up answered.' in after['text'], after
        assert victim.exists() and len(runs(runtime)) == 1


def test_ordinary_command_without_a_network_setting_pauses_and_runs_once(tmp_path, monkeypatch):
    from fastapi.testclient import TestClient
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.approval_display import approval_display_from_request
    from nullion.web_app import create_app
    from tests.e2e.test_quoted_reply_review_and_cleanup import isolate
    from nullion.tools import create_core_tool_registry
    monkeypatch.setenv('NULLION_TERMINAL_ENABLED', '1')
    runtime = isolate(tmp_path, monkeypatch)
    registry = create_core_tool_registry(workspace_root=tmp_path)
    runtime.active_tool_registry = registry
    model = Model({'command': 'printf reviewed'})
    runtime.model_client = model
    with TestClient(create_app(runtime, AgentOrchestrator(model_client=model), registry)) as client:
        client.post('/api/chat', json={'text': '確認', 'conversation_id': 'web:plain'})
        approval, = runtime.store.list_approval_requests()
        assert runtime.store.get_suspended_turn(approval.approval_id) is not None
        detail = approval_display_from_request(approval).detail
        assert 'printf reviewed' in detail and 'Network: off' in detail
        assert not runs(runtime)
        for _ in range(2):
            assert client.post(f'/api/approve/{approval.approval_id}', json={'mode': 'once'}).status_code == 200
        assert len(runs(runtime)) == 1


@pytest.mark.parametrize('decision', ['approve', 'deny'])
def test_scheduled_delete_waits_then_runs_once(tmp_path, monkeypatch, decision):
    from fastapi.testclient import TestClient
    from nullion import crons
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.cron_delivery import CronRunDeliveryCallbacks, cron_delivery_block_reason, run_cron_delivery_workflow
    from nullion.web_app import create_app
    runtime, registry = setup_terminal(tmp_path, monkeypatch, None)
    monkeypatch.setattr(crons, '_RUNTIME_DB_PATH', tmp_path / 'runtime.db')
    allow_files(runtime, tmp_path)
    victim = tmp_path / 'personal.txt'
    victim.write_text('keep')
    model = Model({'command': f"rm -f '{victim}'"})
    runtime.model_client = model
    orchestrator = AgentOrchestrator(model_client=model)
    job = crons.add_cron('確認', '0 8 * * *', '定期確認', enabled=False, delivery_channel='web', delivery_target='web:job')
    delivered, turns = [], []

    def run_agent(job, conversation):
        result = orchestrator.run_turn(conversation_id=conversation, principal_id=conversation, user_message=job.task,
            conversation_history=[], tool_registry=registry, policy_store=runtime.store, approval_store=runtime.store,
            tool_flow_context={'scheduled_task_run': True})
        turns.append(result)
        return {'text': result.final_text, 'tool_results': result.tool_results, 'artifacts': result.artifacts,
            'suspended_for_approval': result.suspended_for_approval, 'approval_id': result.approval_id,
            'response_fulfilled': result.response_fulfilled}

    def save(job, conversation, value, artifacts, result):
        delivered.append(value)
        return True
    run_cron_delivery_workflow(job, label='Scheduled task', callbacks=CronRunDeliveryCallbacks(
        effective_channel=lambda job: 'web', delivery_target=lambda job, channel: 'web:job', run_agent_turn=run_agent,
        record_event=lambda *args, **kwargs: None, block_reason=cron_delivery_block_reason,
        save_web_delivery=save, send_platform_delivery=lambda *args: True, health_store_path=tmp_path / 'runtime.db'))
    approval, = runtime.store.list_approval_requests()
    assert turns[-1].suspended_for_approval and turns[-1].approval_id == approval.approval_id
    assert not delivered, 'A task that is waiting must not report a failure'
    assert victim.exists() and not runs(runtime)
    runtime.checkpoint(force=True)
    with TestClient(create_app(runtime, orchestrator, registry)) as client:
        if decision == 'deny':
            assert client.post(f'/api/reject/{approval.approval_id}').status_code == 200
            assert victim.exists() and not runs(runtime)
            return
        for index in range(2):
            reply = client.post(f'/api/approve/{approval.approval_id}', json={'mode': 'once'})
            assert reply.status_code == 200, reply.text
            if index == 0:
                assert 'Deleted 1 path.' in (reply.json().get('resumed_text') or ''), reply.text
        assert not victim.exists() and len(runs(runtime)) == 1


@pytest.mark.parametrize('change', ['same', 'command', 'network', 'timeout', 'expired', 'denied'])
@pytest.mark.parametrize('restart', [False, True])
def test_only_the_reviewed_version_can_use_the_approval(tmp_path, monkeypatch, change, restart):
    from nullion.approval_decisions import approve_request_with_mode
    from nullion.runtime import bootstrap_persistent_runtime, invoke_tool_with_boundary_policy
    from nullion.tools import ToolInvocation
    runtime, registry = setup_terminal(tmp_path, monkeypatch, None)
    allow_files(runtime, tmp_path)
    allow_network(runtime, 'https://a.example/*')
    victim, other = tmp_path / 'a.txt', tmp_path / 'b.txt'
    victim.write_text('keep'), other.write_text('keep')

    def run(identity, **changes):
        return invoke_tool_with_boundary_policy(runtime.store, ToolInvocation(identity, 'terminal_exec', 'web:exact',
            {'command': f"rm -f '{victim}'", 'timeout_seconds': 20, **changes}), registry=registry)
    aid = run('first').output['approval_id']
    if change == 'denied':
        runtime.deny_approval_request(aid, actor='operator')
    else:
        approve_request_with_mode(runtime, aid, mode='once', source='test',
            **({'expires_at': datetime.now(UTC) - timedelta(seconds=1)} if change == 'expired' else {}))
    if restart:
        runtime.checkpoint(force=True)
        runtime = bootstrap_persistent_runtime(tmp_path / 'runtime.db')
    if change == 'network':
        allow_network(runtime, '*')
    result = run('first', **({'command': f"rm -f '{other}'"} if change == 'command' else
                             {'timeout_seconds': 300} if change == 'timeout' else {}))
    if change == 'same':
        assert result.status == 'completed' and not victim.exists()
        victim.write_text('new')
        result = run('first')
    assert result.status == 'denied' and result.output['approval_id'] != aid, result
    assert victim.exists() and other.exists()


@pytest.mark.parametrize('second', ['approve', 'deny'])
@pytest.mark.parametrize('restart', [False, True])
def test_a_newer_review_ends_the_unused_earlier_approval(tmp_path, monkeypatch, second, restart):
    """An approval for an older version can't run later, once the network setting returns to what it was."""
    from nullion.approval_decisions import approve_request_with_mode
    from nullion.runtime import bootstrap_persistent_runtime, invoke_tool_with_boundary_policy
    from nullion.tools import ToolInvocation
    runtime, registry = setup_terminal(tmp_path, monkeypatch, None)
    allow_files(runtime, tmp_path)
    victim = tmp_path / '資料.txt'
    victim.write_text('keep')

    def run(identity, conversation='web:exact'):
        return invoke_tool_with_boundary_policy(runtime.store, ToolInvocation(identity, 'terminal_exec', conversation,
            {'command': f"rm -f '{victim}'"}), registry=registry)
    first = run('first').output['approval_id']
    approve_request_with_mode(runtime, first, mode='once', source='test')
    rules = runtime.store.list_boundary_policy_rules()
    allow_network(runtime, '*')
    newer = run('first').output['approval_id']
    assert newer != first and victim.exists()
    if second == 'deny':
        runtime.deny_approval_request(newer, actor='operator')
    else:
        approve_request_with_mode(runtime, newer, mode='once', source='test')
        assert run('first').status == 'completed' and not victim.exists()
        victim.write_text('new')
    monkeypatch.setattr(type(runtime.store), 'list_boundary_policy_rules', lambda self: rules)
    if restart:
        runtime.checkpoint(force=True)
        runtime = bootstrap_persistent_runtime(tmp_path / 'runtime.db')
    for identity, conversation in (('first', 'web:exact'), ('later', 'web:exact'), ('other', 'web:another')):
        result = run(identity, conversation)
        assert result.status == 'denied' and result.output['requires_approval'] is True, result
        assert result.output['tool_arguments']['network_mode'] == 'none'
    assert victim.exists()


def test_ordinary_approval_with_named_sites_still_works_after_a_restart(tmp_path, monkeypatch):
    from nullion.approval_decisions import approve_request_with_mode
    from nullion.runtime import bootstrap_persistent_runtime, invoke_tool_with_boundary_policy
    from nullion.tools import ToolInvocation, create_core_tool_registry
    from tests.e2e.test_quoted_reply_review_and_cleanup import isolate
    monkeypatch.setenv('NULLION_TERMINAL_ENABLED', '1')
    runtime = isolate(tmp_path, monkeypatch)
    registry = create_core_tool_registry(workspace_root=tmp_path)
    allow_network(runtime, 'https://b.example/*', 'https://a.example/*')

    def run():
        return invoke_tool_with_boundary_policy(runtime.store, ToolInvocation('plain', 'terminal_exec', 'web:plain',
            {'command': 'printf reviewed'}), registry=registry)
    first = run()
    runtime.checkpoint(force=True)
    runtime = bootstrap_persistent_runtime(runtime.checkpoint_path)
    assert run().output['approval_id'] == first.output['approval_id'], 'The same command must not add a second card'
    approve_request_with_mode(runtime, first.output['approval_id'], mode='once', source='test')
    runtime.checkpoint(force=True)
    runtime = bootstrap_persistent_runtime(runtime.checkpoint_path)
    assert run().status == 'completed'


@pytest.mark.parametrize('program', [False, True])
@pytest.mark.parametrize('changed', [False, True])
@pytest.mark.parametrize('secret', ['', ' && printf password=hunter2222'])
def test_delegated_delete_asks_again_when_its_network_setting_changes(tmp_path, monkeypatch, program, changed, secret):
    import asyncio
    from fastapi.testclient import TestClient
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.task_decomposer import DagPlan, DecomposedTask
    from nullion.task_queue import TaskPriority, TaskStatus
    from nullion.web_app import create_app
    runtime, registry = setup_terminal(tmp_path, monkeypatch, None)
    monkeypatch.setenv('NULLION_CODE_MODE', 'on' if program else 'off')
    monkeypatch.delenv('NULLION_DEEP_AGENTS_MODEL', raising=False)
    allow_files(runtime, tmp_path)
    victim = tmp_path / '資料.txt'
    victim.write_text('keep')
    arguments = {'command': f"rm -f '{victim}'{secret}"}
    ran = record_commands(registry)

    class Provider:
        calls = 0

        def create(self, **kw):
            self.calls += 1
            if self.calls > 1:
                return text('承認待ち')
            if program:
                return call('code_mode', {'tool_names': ['terminal_exec'],
                    'code': f"call_tool('terminal_exec', {arguments!r})"})
            return call('terminal_exec', arguments)

    agent = AgentOrchestrator(model_client=Provider())
    agent.set_deliver_fn(lambda *a, **kw: True)
    agent.set_checkpoint_fn(runtime.checkpoint)

    async def joined():
        for members in list((agent._runner_tasks_by_group or {}).values()):
            await asyncio.gather(*list(members.values()))

    def current():
        asyncio.run_coroutine_threadsafe(joined(), agent._dispatcher_loop).result(timeout=40)
        task, = agent.get_status(conversation_id='web:job')
        return task

    try:
        task = DecomposedTask('削除', '削除', ['terminal_exec'], TaskPriority.NORMAL, [], None, 'receipt')
        agent.dispatch_request_sync(conversation_id='web:job', principal_id='web:job', user_message='削除',
            tool_registry=registry, policy_store=runtime.store, approval_store=runtime.store,
            single_task_fast_path=False, dag_plan=DagPlan('sequential_mission', [task]))
        waiting = current()
        assert waiting.status == TaskStatus.WAITING_INPUT, waiting.result
        first = waiting.result.resume_token['approval_id']
        if changed:
            allow_network(runtime, '*')
        with TestClient(create_app(runtime, orchestrator=agent, registry=registry)) as client:
            assert client.post(f'/api/approve/{first}', json={'mode': 'once'}).json()['ok']
            after = current()
            if changed:
                assert after.status == TaskStatus.WAITING_INPUT, after.result
                second = after.result.resume_token['approval_id']
                assert second != first and victim.exists() and not runs(runtime)
                assert client.post(f'/api/approve/{second}', json={'mode': 'once'}).json()['ok']
                after = current()
            assert after.status == TaskStatus.COMPLETE, after.result
            assert not victim.exists() and len(runs(runtime)) == 1
            assert ran == [arguments['command']]
    finally:
        agent.shutdown_dispatcher_sync()


@pytest.mark.parametrize('delete', [False, True])
@pytest.mark.parametrize('lost', [False, True])
def test_a_command_with_a_hidden_password_runs_as_typed_or_not_at_all(tmp_path, monkeypatch, delete, lost):
    from dataclasses import replace
    from fastapi.testclient import TestClient
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.approval_display import approval_display_from_request
    from nullion.tools import create_core_tool_registry
    from nullion.web_app import create_app
    from tests.e2e.test_quoted_reply_review_and_cleanup import isolate
    victim = tmp_path / '資料.txt'
    victim.write_text('keep')
    if delete:
        runtime, registry = setup_terminal(tmp_path, monkeypatch, None)
        allow_files(runtime, tmp_path)
        command = f"rm -f '{victim}' && printf password=hunter2222"
    else:
        monkeypatch.setenv('NULLION_TERMINAL_ENABLED', '1')
        runtime = isolate(tmp_path, monkeypatch)
        registry = create_core_tool_registry(workspace_root=tmp_path)
        runtime.active_tool_registry = registry
        command = 'printf password=hunter2222'
    ran = record_commands(registry)
    model = Model({'command': command})
    runtime.model_client = model
    with TestClient(create_app(runtime, AgentOrchestrator(model_client=model), registry)) as client:
        client.post('/api/chat', json={'text': '確認', 'conversation_id': 'web:hidden'})
        approval, = runtime.store.list_approval_requests()
        aid = approval.approval_id
        detail = approval_display_from_request(approval).detail
        assert 'hunter2222' not in detail and 'Part of this command is hidden' in detail
        if lost:
            held = runtime.store.get_suspended_turn(aid)
            runtime.store.add_suspended_turn(replace(held, pending_tool_calls=[
                {key: value for key, value in row.items() if key != 'arguments'} for row in held.pending_tool_calls]))
            runtime.checkpoint(force=True)
        reply = client.post(f'/api/approve/{aid}', json={'mode': 'once'})
        assert reply.status_code == 200, reply.text
        client.post(f'/api/approve/{aid}', json={'mode': 'once'})
    assert ran == ([] if lost else [command]), (ran, reply.text)
    assert victim.exists() is (lost or not delete)
    if lost:
        assert 'Ask for it again' in reply.text, reply.text
        assert not [grant for grant in runtime.store.list_permission_grants()
                    if grant.approval_id == aid and grant.revoked_at is None]


@pytest.mark.parametrize('delete', [False, True])
def test_commands_that_differ_only_in_the_hidden_part_need_their_own_approval(tmp_path, monkeypatch, delete):
    from nullion.approval_decisions import approve_request_with_mode
    from nullion.runtime import bootstrap_persistent_runtime, invoke_tool_with_boundary_policy
    from nullion.tools import ToolInvocation, create_core_tool_registry
    from tests.e2e.test_quoted_reply_review_and_cleanup import isolate
    victim = tmp_path / 'a.txt'
    victim.write_text('keep')
    if delete:
        runtime, registry = setup_terminal(tmp_path, monkeypatch, None)
        allow_files(runtime, tmp_path)
    else:
        monkeypatch.setenv('NULLION_TERMINAL_ENABLED', '1')
        runtime = isolate(tmp_path, monkeypatch)
        registry = create_core_tool_registry(workspace_root=tmp_path)
    ran = record_commands(registry)
    start = f"rm -f '{victim}' && " if delete else ''

    def run(password):
        return invoke_tool_with_boundary_policy(runtime.store, ToolInvocation('one', 'terminal_exec', 'web:hidden',
            {'command': f'{start}printf password={password}'}), registry=registry)
    first = run('hunter2222')
    assert run('hunter2222').output['approval_id'] == first.output['approval_id']
    approve_request_with_mode(runtime, first.output['approval_id'], mode='once', source='test')
    runtime.checkpoint(force=True)
    runtime = bootstrap_persistent_runtime(runtime.checkpoint_path)
    other = run('hunter3333')
    assert other.status == 'denied' and other.output['approval_id'] != first.output['approval_id']
    assert not ran and victim.exists()
    assert run('hunter2222').status == 'completed'
    assert ran == [f'{start}printf password=hunter2222']
    assert run('hunter2222').status == 'denied' and len(ran) == 1


def test_a_messaging_approval_runs_the_hidden_text_exactly_once(tmp_path, monkeypatch):
    from types import SimpleNamespace
    from nullion.approval_decisions import approve_request_with_mode
    from nullion.chat_operator import resume_approved_telegram_request
    from nullion.runtime import bootstrap_persistent_runtime, invoke_tool_with_boundary_policy
    from nullion.suspended_turns import SuspendedTurn
    from nullion.tools import ToolInvocation, create_core_tool_registry
    from tests.e2e.test_quoted_reply_review_and_cleanup import isolate
    monkeypatch.setenv('NULLION_TERMINAL_ENABLED', '1')
    runtime = isolate(tmp_path, monkeypatch)
    registry = create_core_tool_registry(workspace_root=tmp_path)
    ran = record_commands(registry)
    arguments = {'command': 'printf password=hunter2222'}
    flow = {'conversation_id': 'telegram:123'}
    blocked = invoke_tool_with_boundary_policy(runtime.store, ToolInvocation('one', 'terminal_exec', 'telegram:123',
        arguments, flow_context=flow), registry=registry)
    aid = blocked.output['approval_id']
    runtime.store.add_suspended_turn(SuspendedTurn(aid, 'telegram:123', '123', '/chat 確認', None, None, datetime.now(UTC),
        messages_snapshot=[{'role': 'user', 'content': [{'type': 'text', 'text': '確認'}]}],
        pending_tool_calls=[{'invocation_id': 'one', 'tool_name': 'terminal_exec', 'status': 'denied',
            'output': blocked.output, 'arguments': arguments, 'tool_use_id': 'call'}]))
    approve_request_with_mode(runtime, aid, mode='once', source='telegram')
    runtime.checkpoint(force=True)
    runtime = bootstrap_persistent_runtime(runtime.checkpoint_path)
    runtime.active_tool_registry = registry
    runner = SimpleNamespace(resume_turn=lambda **kwargs: pytest.fail('The approved command runs directly'))
    for _ in range(2):
        resume_approved_telegram_request(runtime, approval_id=aid, chat_id='123', agent_orchestrator=runner)
    assert ran == [arguments['command']]
