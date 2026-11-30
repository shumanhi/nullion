"""A delivered report closes its own typed outcome using the native write receipt."""

import asyncio
from datetime import UTC, datetime
import json
import os
from pathlib import Path
import sqlite3
from types import SimpleNamespace

import pytest

from tests.e2e.test_quoted_reply_review_and_cleanup import call, isolate, text
from tests.workflow_provider_protocol import workflow_provider_reply

pytestmark = pytest.mark.skipif(os.environ.get('NULLION_RUN_E2E') != '1', reason='Docker E2E')


@pytest.mark.parametrize('surface,prompt', [
    ('web', '調査結果をHTMLファイルにまとめてください。'),
    ('telegram', 'Consulta el valor y adjunta el informe HTML.'),
])
def test_current_report_receipt_closes_selected_deliverable_without_model_repair(tmp_path, monkeypatch, surface, prompt):
    from fastapi.testclient import TestClient

    from nullion import tools
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.artifacts import artifact_root_for_principal
    from nullion.policy import BoundaryKind, BoundaryPolicyRule, GLOBAL_PERMISSION_PRINCIPAL, PolicyMode
    from nullion.web_app import create_app

    runtime = isolate(tmp_path, monkeypatch)
    monkeypatch.setenv('NULLION_CODE_MODE', 'off')
    monkeypatch.setenv('NULLION_TASK_DECOMPOSITION_ENABLED', 'false')
    monkeypatch.setenv('NULLION_DIRECT_WEB_FETCH_ENABLED', 'true')
    for kind in (BoundaryKind.OUTBOUND_NETWORK, BoundaryKind.FILESYSTEM_ACCESS):
        runtime.store.add_boundary_policy_rule(BoundaryPolicyRule(
            'report-fixture-'+kind.value, GLOBAL_PERMISSION_PRINCIPAL, kind,
            PolicyMode.ALLOW, '*', 'fixture', datetime.now(UTC)))
    conversation = 'web:selected-report' if surface == 'web' else 'telegram:77'
    path = artifact_root_for_principal(conversation) / 'report.html'
    html = '<!doctype html><html><body><article>Verified sample value: 37.</article></body></html>'
    url = 'https://source.test/value'
    value = 'Verified sample value: 37.'
    registry = tools.ToolRegistry(filesystem_allowed_roots=(tmp_path,))

    def fetch(source, timeout):
        return {'url': source, 'text': value, 'status_code': 200}

    monkeypatch.setattr(tools, '_default_web_fetcher', fetch)
    tools.register_web_fetch_tool(registry, fetch)
    for name, effect, builder in (
        ('file_write', tools.ToolSideEffectClass.WRITE, tools._build_file_write_handler),
        ('file_read', tools.ToolSideEffectClass.READ, tools._build_file_read_handler),
    ):
        registry.register(tools.ToolSpec(name, name, tools.ToolRiskLevel.LOW, effect, False, 5),
                          builder(allowed_roots=(tmp_path,)))
    runtime.active_tool_registry = registry

    class Provider:
        phase = 0

        def create(self, **kwargs):
            if protocol := workflow_provider_reply(kwargs, completion=True):
                return protocol
            self.phase += 1
            phase = self.phase
            receipts = {row.payload['tool_name']: row.payload['invocation_id']
                        for row in runtime.store.list_events() if row.event_type == 'tool.invocation.completed'}
            if phase == 1:
                result = call('request_tool_scope', {'capabilities': ['web', 'local_files'],
                    'tool_names': ['web_fetch', 'file_write', 'file_read'],
                    'required_tool_names': ['web_fetch', 'file_write'],
                    'artifact_extensions': ['.html'], 'required_outcomes': [
                        {'id': 'valor', 'description': '現在の値', 'kind': 'fact'},
                        {'id': 'salida', 'description': '資料ファイル', 'kind': 'artifact'}]})
            elif phase == 2:
                result = call('web_fetch', {'url': url})
            elif phase == 3:
                result = call('file_write', {'path': str(path), 'content': html})
            elif phase == 4:
                result = call('file_read', {'path': str(path)})
            elif phase == 5:
                result = call('request_tool_scope', {'capabilities': [], 'outcome_updates': [
                    {'id': 'valor', 'status': 'verified', 'evidence': [{
                        'invocation_id': receipts['web_fetch'], 'json_pointer': '/text', 'value': value}]},
                    {'id': 'salida', 'status': 'verified', 'evidence': [{
                        'invocation_id': receipts['file_read'], 'json_pointer': '/path', 'value': str(path)}]}]})
            else:
                assert phase == 6, 'A completed report requested another model decision'
                return text('Verified sample value: 37. Report attached.\nMEDIA:' + str(path))
            result['content'][0]['id'] += f'-{phase}'
            return result

    model = Provider()
    orchestration = AgentOrchestrator(model_client=model)
    with TestClient(create_app(runtime, orchestration, registry)) as client:
        if surface == 'web':
            response = client.post('/api/chat', json={'text': prompt, 'conversation_id': conversation})
            assert response.status_code == 200, response.text
            payload = response.json()
            assert payload['text'].strip(), payload
            attachment, = payload['artifacts']
            received = client.get(attachment['url'])
            assert received.status_code == 200 and received.content == html.encode()
        else:
            from nullion.config import load_settings
            from nullion.telegram_app import ChatOperatorService

            settings = load_settings(env={'NULLION_TELEGRAM_OPERATOR_CHAT_ID': '77',
                'NULLION_TELEGRAM_CHAT_ENABLED': 'true',
                'NULLION_TELEGRAM_BOT_TOKEN': '123456:abcdefghijklmnopqrstuvwxyz'})
            service = ChatOperatorService(runtime=runtime, settings=settings, bot_token='fixture',
                operator_chat_id='77', model_client=model, agent_orchestrator=orchestration)
            sent, uploaded = [], []

            async def reply_text(value, **kwargs):
                sent.append(value)
                return SimpleNamespace(message_id=702)

            async def send_document(chat_id, document, **kwargs):
                uploaded.append(document.read())
                return SimpleNamespace(message_id=703)

            async def send_action(**kwargs):
                pass

            message = SimpleNamespace(text=prompt, caption=None, reply_to_message=None, chat_id=77,
                message_id=701, from_user=SimpleNamespace(id=77), chat=SimpleNamespace(id=77, send_action=send_action),
                reply_text=reply_text, edit_text=reply_text,
                reply_document=lambda document, **kwargs: send_document(77, document, **kwargs))
            bot = SimpleNamespace(id=888, send_document=send_document)
            asyncio.run(service.on_message(SimpleNamespace(message=message, update_id=701), SimpleNamespace(bot=bot)))
            assert uploaded == [html.encode()], sent
    assert model.phase == 6
    turn, = runtime.store.list_recent_conversation_events(conversation, event_type='conversation.chat_turn')
    assert turn['response_fulfilled'] is True, turn
    assert len([row for row in turn['tool_results'] if row['tool_name'] == 'file_write']) == 1
    producer = next(row['invocation_id'] for row in turn['tool_results'] if row['tool_name'] == 'file_write')
    with sqlite3.connect(tmp_path / 'runtime.db') as db:
        payload, = db.execute('select payload from workflow_checkpoints where conversation_id=?', (conversation,)).fetchone()
    outcomes = json.loads(payload)['outcomes']
    assert outcomes['valor']['status'] == outcomes['salida']['status'] == 'verified'
    assert outcomes['salida']['evidence'][0]['invocation_id'] == producer
