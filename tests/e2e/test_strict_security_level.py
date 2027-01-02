"""Strict pauses a chat and a scheduled job before an existing file changes or a command runs, and goes on after the yes."""
import json
import os
from dataclasses import replace

import pytest
from fastapi.testclient import TestClient

from tests.e2e.test_approval_resume_delivery_contracts import setup_terminal
from tests.e2e.test_quoted_reply_review_and_cleanup import call, text
from tests.e2e.test_terminal_approval_exact_version import allow_files
from tests.workflow_provider_protocol import workflow_provider_reply

pytestmark = pytest.mark.skipif(os.environ.get('NULLION_RUN_E2E') != '1', reason='Container E2E only')


class Model:
    def __init__(self, tool, arguments):
        self.tool, self.arguments, self.asked = tool, arguments, False

    def create(self, **kw):
        protocol = workflow_provider_reply(kw, completion=True)
        if protocol is not None:
            return protocol
        names = {tool['name'] for tool in kw.get('tools', ())}
        if not names:
            return text('{}')
        if self.tool not in names and not self.asked:
            self.asked = True
            return call('request_tool_scope', {'capabilities': ['local_shell' if self.tool == 'terminal_exec' else 'local_files'],
                'tool_names': [self.tool], 'required_tool_names': [self.tool]})
        if self.arguments is not None:
            arguments, self.arguments = self.arguments, None
            return call(self.tool, arguments)
        return text('完了しました。')


def setup(tmp_path, monkeypatch, level, tool):
    """A general yes to all commands and all files outside was given earlier."""
    from nullion import preferences

    runtime, registry = setup_terminal(tmp_path, monkeypatch, None)
    allow_files(runtime, tmp_path)
    saved = json.dumps({'approval_strictness': level, 'sentinel_risk_level': 3 if level == 'strict' else 4})
    preferences._PREFS_PATH.write_text(saved)
    target = tmp_path / '計画.txt'
    target.write_text('old')
    arguments = ({'path': str(target), 'content': 'new'} if tool == 'file_write'
                 else {'command': f"printf new > '{target}'"})
    runtime.model_client = model = Model(tool, arguments)
    runtime.checkpoint(force=True)
    return runtime, registry, model, target, saved


@pytest.mark.parametrize('tool', ['file_write', 'terminal_exec'])
@pytest.mark.parametrize('level', ['balanced', 'strict'])
def test_a_chat_asks_only_on_strict_and_finishes_after_the_yes(tmp_path, monkeypatch, level, tool):
    from nullion import preferences
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.web_app import create_app

    runtime, registry, model, target, saved = setup(tmp_path, monkeypatch, level, tool)
    with TestClient(create_app(runtime, AgentOrchestrator(model_client=model), registry)) as client:
        client.post('/api/chat', json={'text': '計画を更新', 'conversation_id': 'web:strict'})
        approvals = runtime.store.list_approval_requests()
        if level == 'balanced':
            assert not approvals and target.read_text() == 'new'
        else:
            approval, = approvals
            assert target.read_text() == 'old'
            shown, = [row for row in client.get('/api/status?full=1').json()['approvals'] if row['approval_id'] == approval.approval_id]
            assert 'Security is set to Strict' in shown['display_copy'] and target.name in shown['display_detail']
            for _ in range(2):
                reply = client.post(f'/api/approve/{approval.approval_id}', json={'mode': 'always'})
                assert reply.status_code == 200, reply.text
            assert target.read_text() == 'new'
            exact = [row['exact_command'] for row in client.get('/api/status?full=1').json()['permission_grants'] if row['exact_command']]
            assert exact == ([f"printf new > '{target}'"] if tool == 'terminal_exec' else [])
    assert preferences._PREFS_PATH.read_text() == saved


@pytest.mark.parametrize('tool', ['file_write', 'terminal_exec'])
@pytest.mark.parametrize('decision', ['approve', 'deny'])
def test_a_job_waits_with_a_card_and_reports_no_success(tmp_path, monkeypatch, tool, decision):
    from nullion import crons
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.approval_display import approval_display_from_request
    from nullion.cron_delivery import CronRunDeliveryCallbacks, cron_delivery_block_reason, run_cron_delivery_workflow
    from nullion.web_app import create_app

    runtime, registry, model, target, _saved = setup(tmp_path, monkeypatch, 'strict', tool)
    monkeypatch.setattr(crons, '_RUNTIME_DB_PATH', tmp_path / 'runtime.db')
    orchestrator = AgentOrchestrator(model_client=model)
    job = crons.add_cron('計画', '0 8 * * *', '計画を更新', enabled=False, delivery_channel='web', delivery_target='web:job')
    delivered, turns = [], []

    def run_agent(job, conversation):
        result = orchestrator.run_turn(conversation_id=conversation, principal_id=conversation, user_message=job.task,
            conversation_history=[], tool_registry=registry, policy_store=runtime.store, approval_store=runtime.store,
            tool_flow_context={'scheduled_task_run': True})
        turns.append(result)
        return {'text': result.final_text, 'tool_results': result.tool_results, 'artifacts': result.artifacts,
            'suspended_for_approval': result.suspended_for_approval, 'approval_id': result.approval_id,
            'response_fulfilled': result.response_fulfilled}

    run_cron_delivery_workflow(job, label='Scheduled task', callbacks=CronRunDeliveryCallbacks(
        effective_channel=lambda job: 'web', delivery_target=lambda job, channel: 'web:job', run_agent_turn=run_agent,
        record_event=lambda *args, **kwargs: None, block_reason=cron_delivery_block_reason,
        save_web_delivery=lambda job, conversation, value, artifacts, result: delivered.append(value) or True,
        send_platform_delivery=lambda *args: True, health_store_path=tmp_path / 'runtime.db'))
    approval, = runtime.store.list_approval_requests()
    assert turns[-1].suspended_for_approval and turns[-1].approval_id == approval.approval_id
    copy = approval_display_from_request(approval).copy
    assert copy.startswith('This scheduled job waits for your answer.') and 'set to Strict' in copy
    assert not delivered and target.read_text() == 'old'
    runtime.checkpoint(force=True)
    with TestClient(create_app(runtime, orchestrator, registry)) as client:
        if decision == 'deny':
            assert client.post(f'/api/reject/{approval.approval_id}').status_code == 200
        else:
            for _ in range(2):
                assert client.post(f'/api/approve/{approval.approval_id}', json={'mode': 'once'}).status_code == 200
    assert target.read_text() == ('old' if decision == 'deny' else 'new')


def test_settings_say_what_each_level_does(tmp_path, monkeypatch):
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.web_app import create_app

    runtime, registry, model, _target, _saved = setup(tmp_path, monkeypatch, 'strict', 'file_write')
    with TestClient(create_app(runtime, AgentOrchestrator(model_client=model), registry)) as client:
        page = client.get('/').text
    for words in ('<strong>Strict</strong> asks like Balanced, and also before it changes a file that already exists',
                  '<strong>Balanced</strong> asks before', '<strong>Relaxed</strong> asks only before'):
        assert words in page


@pytest.mark.parametrize('tool', ['file_write', 'terminal_exec'])
@pytest.mark.parametrize('app', ['slack', 'discord', 'telegram', 'phone'])
@pytest.mark.parametrize('number', [1, 2, 3])
def test_every_app_names_the_reason_and_takes_each_answer(tmp_path, monkeypatch, app, tool, number):
    """The card of a paused turn, its choices and the answer, over each app's own code."""
    from nullion import chat_operator, messaging_adapters, phone_chat, telegram_app
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.operator_commands import handle_operator_command
    from nullion.workspace_notifications import approval_notification_text

    runtime, registry, model, target, _saved = setup(tmp_path, monkeypatch, 'strict', tool)
    chat = f'{app}:admin' if app == 'phone' else f'{app}:123'
    result = AgentOrchestrator(model_client=model).run_turn(conversation_id=chat, principal_id=chat, user_message='計画を更新',
        conversation_history=[], tool_registry=registry, policy_store=runtime.store, approval_store=runtime.store)
    approval, = runtime.store.list_approval_requests()
    assert result.approval_id == approval.approval_id
    choices = ['Allow once', f"Always allow this {'command' if tool == 'terminal_exec' else 'file'}", 'Deny']
    listed = '\n'.join(f'{place}. {choice}' for place, choice in enumerate(choices, 1))
    typed = f'/approve {approval.approval_id} {number}'
    if app == 'phone':
        card, = phone_chat.approval_cards(runtime, 'admin', chat)
        assert card['choices'] == choices and 'set to Strict' in card['text'] and target.name in card['detail']
        decision = phone_chat.decision_command(runtime, 'admin', approval.approval_id, number - 1)
        assert (decision.label, decision.command) == (choices[number - 1], typed)
    elif app == 'telegram':
        shown = telegram_app._approval_request_card_text(approval)
        assert 'set to Strict' in shown and target.name in shown and all(choice in shown for choice in choices)
        assert telegram_app._approval_card_actions(approval) == tuple(zip(choices, ('allow_once', 'always_allow', 'deny')))
    else:
        shown, = messaging_adapters._approval_text_fallback_for_marker(runtime, approval.approval_id, conversation_id=chat)
        assert 'set to Strict' in shown and target.name in shown and listed in shown and 'Reply with a number' in shown
        runtime.store.add_conversation_event({'conversation_id': chat_operator._conversation_id_for_chat(chat),
            'event_type': 'conversation.chat_turn', 'turn_id': 'turn', 'created_at': approval.created_at.isoformat(),
            'user_message': '計画を更新', 'assistant_reply': '確認', 'tool_results': [
                {'tool_name': tool, 'status': 'denied', 'output': {'approval_id': approval.approval_id}}]})
        assert chat_operator._numbered_choice_command(runtime, str(number), chat_id=chat) == typed
        # A card counts for the chat that asked or whose turn waits for it. A number in any other chat does nothing,
        # also if the request names only the person.
        here, other = runtime.store.get_suspended_turn(approval.approval_id), f'{app}:456'
        assert here.conversation_id == chat
        for asked_by, waits_in, expected in ((other, chat, typed), (other, other, None), ('telegram_chat', chat, typed),
                                             ('telegram_chat', other, None), ('user:ana', other, None)):
            runtime.store.add_approval_request(replace(approval, requested_by=asked_by))
            runtime.store.add_suspended_turn(replace(here, conversation_id=waits_in))
            assert chat_operator._numbered_choice_command(runtime, str(number), chat_id=chat) == expected, (asked_by, waits_in)
        # Without a waiting turn, only a request that names the person can be meant.
        runtime.store.remove_suspended_turn(approval.approval_id)
        for asked_by, expected in ((other, None), ('telegram_chat', typed)):
            runtime.store.add_approval_request(replace(approval, requested_by=asked_by))
            assert chat_operator._numbered_choice_command(runtime, str(number), chat_id=chat) == expected, asked_by
        runtime.store.add_suspended_turn(here)
        runtime.store.add_approval_request(approval)
    assert listed in approval_notification_text(approval)
    answer = str(handle_operator_command(runtime, typed))
    saved = runtime.store.get_approval_request(approval.approval_id)
    assert saved.status.value == ('denied' if number == 3 else 'approved')
    assert (saved.context.get('decision_mode') == 'always') == (number == 2)
    assert answer.startswith(('Allowed once: ', 'Always allowed: ', 'Denied: ')[number - 1])
    grants = str(handle_operator_command(runtime, '/grants'))
    assert ('only this exact command: ' in grants) == (tool == 'terminal_exec' and number == 2)
    assert target.read_text() == 'old'
