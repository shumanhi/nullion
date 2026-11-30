"""Shared parent completion through real Web/Telegram and SQLite boundaries."""
import asyncio
import json
import os
import time
from statistics import mean
from types import SimpleNamespace

import pytest

from tests.e2e.test_quoted_reply_review_and_cleanup import call, isolate, text
from tests.workflow_provider_protocol import workflow_provider_reply

pytestmark = pytest.mark.skipif(os.environ.get('NULLION_RUN_E2E') != '1', reason='Docker E2E')


@pytest.mark.parametrize('surface', ['web', 'telegram'])
@pytest.mark.parametrize('mode', ['complete', 'pending', 'blocked'])
@pytest.mark.parametrize('code_mode', ['on', 'off'])
def test_parent_resumes_required_outcomes_and_persists_the_actual_result(tmp_path, monkeypatch, surface, mode, code_mode):
    from fastapi.testclient import TestClient
    from nullion import telegram_app
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.config import load_settings
    from nullion.tools import ToolRegistry, ToolSpec, ToolResult, ToolRiskLevel, ToolSideEffectClass
    from nullion.web_app import create_app
    from nullion.workflow_recovery import WorkflowCheckpointStore

    runtime = isolate(tmp_path, monkeypatch)
    monkeypatch.setenv('NULLION_TASK_DECOMPOSITION_ENABLED', '0')
    monkeypatch.setenv('NULLION_CODE_MODE', code_mode)
    registry = ToolRegistry(filesystem_allowed_roots=[tmp_path])
    reads = {}
    def network(invocation):
        key = invocation.arguments['url'].rsplit('/', 1)[-1]
        assert key not in reads, 'Completed reads must not be repeated'
        output = {'url': invocation.arguments['url'], 'price': 37 if key == 'a' else 47,
            'completion_scope': 'tool_step', 'report_status': 'partial', 'unknowns': ['optional context']}
        status = 'completed'
        if key == 'b' and mode == 'pending':
            output = {'url': invocation.arguments['url'], 'loading': True}
        if key == 'b' and mode == 'blocked':
            output, status = {'reason': 'source_unavailable'}, 'failed'
        reads[key] = (invocation.invocation_id, output)
        return ToolResult(invocation.invocation_id, invocation.tool_name, status, output)
    registry.register(ToolSpec('browser_read_pages', 'Read source', ToolRiskLevel.LOW,
        ToolSideEffectClass.READ, False, 3, capability_tags=('web',), code_mode_allowed=True,
        input_schema={'type': 'object', 'properties': {'url': {'type': 'string'}}, 'required': ['url']}), network)
    runtime.active_tool_registry = registry
    prompt = '両方の資料の料金を確認してください。'
    final = 'A: 37; B: 47.' if mode == 'complete' else 'A: 37. Bの料金は確認できませんでした。'
    calculated = mode == 'complete' and code_mode == 'on'

    class Model:
        phase = 0
        def create(self, **kw):
            if (protocol := workflow_provider_reply(kw, completion=False)) is not None:
                return protocol
            self.phase += 1
            def tool(name, args):
                reply = call(name, args)
                reply['content'][0]['id'] += '-' + str(self.phase)
                return reply
            if self.phase == 1:
                return tool('request_tool_scope', {'capabilities': ['web'], 'tool_names': ['browser_read_pages'],
                    'required_tool_names': ['browser_read_pages'], 'required_outcomes': [
                        {'id': 'a', 'description': '資料Aの料金'}, {'id': 'b', 'description': '資料Bの料金'}] +
                        ([{'id': 'comparison', 'description': '料金の差', 'kind': 'computation'}] if calculated else [])})
            if self.phase in (2, 4):
                key = 'a' if self.phase == 2 else 'b'
                args = {'url': 'https://source.example.test/' + key}
                if code_mode == 'on':
                    return tool('code_mode', {'tool_names': ['browser_read_pages'],
                        'code': "call_tool('browser_read_pages', " + repr(args) + ')'})
                return tool('browser_read_pages', args)
            if self.phase == 3:
                return text('A: 37. ほかはまだ確認できません。')
            if self.phase == 5:
                assert len(reads) == 2, 'The first premature final must resume missing work'
                def ref(key, field, value):
                    assert reads[key][0] in json.dumps(kw['messages']), 'Native evidence IDs must be visible to the primary'
                    return {'invocation_id': reads[key][0], 'json_pointer': '/' + field, 'value': value}
                updates = [{'id': 'a', 'status': 'verified', 'evidence': [ref('a', 'price', 37)]},
                    {'id': 'b', 'status': mode == 'complete' and 'verified' or mode,
                        'evidence': [ref('b', 'price', 47)] if mode == 'complete' else
                            [ref('b', 'reason', 'source_unavailable')] if mode == 'blocked' else []}]
                if calculated:
                    updates.append({'id': 'comparison', 'status': 'verified', 'evidence': [ref('b', 'price', 99)]})
                return tool('request_tool_scope', {'capabilities': [], 'outcome_updates': updates})
            if calculated and self.phase == 6:
                assert 'native field/window' in json.dumps(kw['messages'])
                return tool('code_mode', {'tool_names': [], 'code': "{'difference': 47.0 - 37.0}"})
            if calculated and self.phase == 7:
                payloads = []
                for message in kw['messages']:
                    for block in message.get('content', []) if isinstance(message.get('content'), list) else []:
                        if isinstance(block, dict) and block.get('type') == 'tool_result':
                            value = block.get('content')
                            texts = [value] if isinstance(value, str) else [r['text'] for r in value or []
                                if isinstance(r, dict) and r.get('type') == 'text']
                            for value in texts:
                                payloads.append(json.JSONDecoder().raw_decode(value)[0])
                computed = next(p for p in payloads if p.get('output', {}).get('value') == {'difference': 10.0})
                scopes = [p['output']['request_outcomes'] for p in payloads if p.get('output', {}).get('request_outcomes')]
                assert {r['id'] for r in scopes[-1]['outcomes'] if r['status'] == 'verified'} == {'a', 'b'}
                return tool('request_tool_scope', {'capabilities': [], 'outcome_updates': [
                    {'id': 'comparison', 'status': 'verified', 'evidence': [{'invocation_id': computed['invocation_id'],
                        'json_pointer': '/value/difference', 'value': 10}]}]})
            assert self.phase <= 8, 'Recovery must remain bounded'
            return text(final)
    model = Model();orchestrator = AgentOrchestrator(model_client=model)
    cid = 'web:outcomes' if surface == 'web' else 'telegram:77'
    delivered = []
    with TestClient(create_app(runtime, orchestrator, registry)) as client:
        if surface == 'web':
            reply = client.post('/api/chat', json={'text': prompt, 'conversation_id': cid})
            assert reply.status_code == 200, reply.text
            delivered.append(reply.json()['text'])
        else:
            settings = load_settings(env={'NULLION_TELEGRAM_BOT_TOKEN': '123456:abcdefghijklmnopqrstuvwxyz',
                'NULLION_TELEGRAM_OPERATOR_CHAT_ID': '77', 'NULLION_TELEGRAM_CHAT_ENABLED': 'true'})
            service = telegram_app.ChatOperatorService(runtime=runtime, settings=settings,
                bot_token=settings.telegram.bot_token, operator_chat_id='77', model_client=model,
                agent_orchestrator=orchestrator)
            class Message:
                text = prompt
                message_id = 701
                reply_to_message = None
                chat = SimpleNamespace(id=77, send_action=lambda **kw: asyncio.sleep(0))
                async def reply_text(self, value, **kw):
                    delivered.append(value)
                    return SimpleNamespace(message_id=702)
            asyncio.run(service.on_message(SimpleNamespace(update_id=701, message=Message()), SimpleNamespace(bot=None)))
    from html import unescape
    visible = unescape('\n'.join(delivered))
    turns = [r for r in runtime.store.list_conversation_events(cid) if r.get('event_type') == 'conversation.chat_turn']
    if final not in visible or not turns or turns[-1].get('response_fulfilled') is not (mode == 'complete'):
        from pathlib import Path
        Path('/outputs/request-outcome-contract/runtime-case.json').write_text(json.dumps(turns, ensure_ascii=False, indent=2))
    assert final in visible and 'Request completion state:' not in visible, (visible, model.phase, turns)
    assert turns and turns[-1]['response_fulfilled'] is (mode == 'complete'), turns
    assert len(reads) == 2 and model.phase <= 8
    rows = turns[-1].get('tool_results', [])
    assert sum(r['tool_name'] == 'browser_read_pages' for r in rows) == 2
    import sqlite3
    with sqlite3.connect(tmp_path/'runtime.db') as db:
        saved = [json.loads(r[0]) for r in db.execute('SELECT payload FROM workflow_checkpoints')]
    owned = [r for r in saved if r['conversation_id'] == cid and r.get('outcomes')]
    assert owned and owned[-1]['phase'] == ('verified' if mode == 'complete' else 'blocked'), owned


def test_plain_chat_keeps_one_model_call_and_no_outcome_checkpoint_scan(tmp_path, monkeypatch):
    from fastapi.testclient import TestClient
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.tools import ToolRegistry
    from nullion.web_app import create_app
    from nullion.workflow_recovery import WorkflowCheckpointStore
    runtime = isolate(tmp_path, monkeypatch)
    monkeypatch.setenv('NULLION_TASK_DECOMPOSITION_ENABLED', '0')
    def forbidden(*args, **kwargs):
        time.sleep(.3)
        raise AssertionError('Plain chat must not load completion state')
    monkeypatch.setattr(WorkflowCheckpointStore, 'load', forbidden)
    class Model:
        calls = 0
        def create(self, **kw):
            self.calls += 1
            return text('ok')
    model = Model();samples = []
    with TestClient(create_app(runtime, AgentOrchestrator(model_client=model), ToolRegistry())) as client:
        for i, prompt in enumerate(('こんにちは', 'hola', 'bonjour', 'hello')):
            started = time.monotonic()
            response = client.post('/api/chat', json={'text': prompt, 'conversation_id': f'web:plain-{i}'})
            samples.append(time.monotonic() - started)
            assert response.status_code == 200 and response.json()['text'] == 'ok', response.text
    assert model.calls == 4 and mean(samples) < 1.5 and max(samples) < 2.5, samples


@pytest.mark.parametrize('code_mode', ['on', 'off'])
def test_completion_preserves_verified_file_bytes_and_does_not_repeat_completed_writes(tmp_path, monkeypatch, code_mode):
    from fastapi.testclient import TestClient
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.tools import (ToolRegistry, ToolSpec, ToolResult, ToolRiskLevel,
        ToolSideEffectClass, _build_file_write_handler)
    from nullion.web_app import create_app
    runtime = isolate(tmp_path, monkeypatch)
    monkeypatch.setenv('NULLION_CODE_MODE', code_mode)
    monkeypatch.setenv('NULLION_TASK_DECOMPOSITION_ENABLED', '0')
    registry = ToolRegistry(filesystem_allowed_roots=[tmp_path])
    writes = {}
    handler = _build_file_write_handler(tmp_path, allowed_roots=[tmp_path])
    def save(inv):
        assert 'file' not in writes
        result = handler(inv)
        writes['file'] = (inv.invocation_id, result.output)
        return result
    registry.register(ToolSpec('file_write', 'Save report', ToolRiskLevel.LOW, ToolSideEffectClass.WRITE,
        False, 5, code_mode_allowed=True), save)
    from nullion.tools import _workspace_artifact_root_for_principal
    path = _workspace_artifact_root_for_principal('workspace_admin')/'complete.html'
    content = '<html><body><h1>成果物</h1><p>A: 37; B: 47.</p></body></html>'
    class Model:
        phase = 0
        def create(self, **kw):
            if (protocol := workflow_provider_reply(kw, completion=False)) is not None:
                return protocol
            self.phase += 1
            def tool(name, args):
                reply = call(name, args)
                reply['content'][0]['id'] += str(self.phase)
                return reply
            if self.phase == 1:
                return tool('request_tool_scope', {'capabilities': ['local_files'],
                    'tool_names': ['file_write'], 'required_tool_names': ['file_write'],
                    'artifact_extensions': ['.html'], 'required_outcomes': [
                        {'id': 'file', 'description': '成果物', 'kind': 'artifact'},
                        {'id': 'action', 'description': '保存', 'kind': 'action'}]})
            if code_mode == 'on' and self.phase == 2:
                return tool('code_mode', {'tool_names': ['file_write'], 'code':
                    "call_tool('file_write', "+repr({'path': str(path), 'content': content})+")"})
            if code_mode == 'off' and self.phase == 2:
                return tool('file_write', {'path': str(path), 'content': content})
            if self.phase == 3:
                assert all(ident in json.dumps(kw['messages']) for ident, _ in writes.values())
                return text('成果物を保存しました。')  # Parent still owes receipt-backed closure.
            if self.phase == 4:
                saved_path = writes['file'][1]['artifact_path']
                return tool('request_tool_scope', {'capabilities': [], 'outcome_updates': [
                    {'id': 'file', 'status': 'verified', 'evidence': [{'invocation_id': writes['file'][0],
                        'json_pointer': '/artifact_path', 'value': saved_path}]},
                    {'id': 'action', 'status': 'verified', 'evidence': [{'invocation_id': writes['file'][0],
                        'json_pointer': '/bytes_written', 'value': writes['file'][1]['bytes_written']}]}]})
            assert self.phase <= 7
            return text('成果物を保存しました。添付をご確認ください。')
    with TestClient(create_app(runtime, AgentOrchestrator(model_client=Model()), registry)) as client:
        response = client.post('/api/chat', json={'text': '資料をHTMLで保存してください。', 'conversation_id': 'web:outcome-file'})
        assert response.status_code == 200, response.text
        payload = response.json()
        if not payload.get('artifacts'):
            from pathlib import Path
            Path('/outputs/request-outcome-contract/file-events.json').write_text(json.dumps(
                runtime.store.list_conversation_events('web:outcome-file'), ensure_ascii=False, indent=2))
        assert payload['text'] and 'Request completion state:' not in payload['text'], payload
        assert len(payload['artifacts']) == 1, payload
        download = client.get(payload['artifacts'][0]['url'])
        assert download.status_code == 200 and b'A: 37; B: 47.' in download.content
        assert download.content == __import__('pathlib').Path(writes['file'][1]['artifact_path']).read_bytes()
    turns = [e for e in runtime.store.list_conversation_events('web:outcome-file') if e['event_type'] == 'conversation.chat_turn']
    assert turns[-1]['response_fulfilled'] is True, turns
    outcome = [r['output']['request_outcomes'] for r in turns[-1]['tool_results']
        if r['tool_name'] == 'request_tool_scope' and r['output'].get('request_outcomes')][-1]
    assert outcome['satisfied'] is True and all(row['status'] == 'verified' for row in outcome['outcomes'])
    assert set(writes) == {'file'}


@pytest.mark.parametrize('code_mode', ['off', 'on'])
def test_native_connector_get_observation_closes_fact_outcome_despite_write_capability(tmp_path, monkeypatch, code_mode):
    from nullion import tools, connections
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.connections import ProviderConnection
    from nullion.tools import create_core_tool_registry, _WebFetchResolution, ToolSideEffectClass
    from tests.e2e.test_code_mode_read_workflows import _configure_account_fixture
    from tests.e2e.test_provider_tool_matrix_contracts import _ConnectorGatewayHandler, _MockApiServer, _free_port
    import socket
    runtime = isolate(tmp_path, monkeypatch)
    _configure_account_fixture(runtime, tmp_path, monkeypatch)
    monkeypatch.setenv('NULLION_CODE_MODE', code_mode)
    monkeypatch.setenv('NULLION_TASK_DECOMPOSITION_ENABLED', '0')
    monkeypatch.setenv('NULLION_CONNECTOR_ACCESS_ENABLED', '1')
    monkeypatch.setenv('NULLION_CONNECTOR_GATEWAY', 'custom')
    monkeypatch.setenv('FIXTURE_TOKEN', 'test-only')
    port = _free_port()
    provider = 'fixture_connector_provider'
    url = f'http://mocked-connector.test:{port}/api/status'
    connection = ProviderConnection(connection_id='fixture-mail', workspace_id='workspace_admin',
        provider_id=provider, display_name='Fixture account', provider_profile=f'http://mocked-connector.test:{port}/api',
        credential_ref='FIXTURE_TOKEN', credential_scope='shared', permission_mode='read')
    monkeypatch.setattr(connections, 'require_workspace_connection_for_principal', lambda *args: connection)
    monkeypatch.setattr(tools, '_resolve_web_fetch_resolution', lambda value: _WebFetchResolution(
        host='mocked-connector.test', address_infos=((socket.AF_INET, socket.SOCK_STREAM, socket.IPPROTO_TCP, '', ('127.0.0.1', port)),)))
    original_headers = tools._connector_request_headers
    native_ids = []
    def headers(*args):
        native_ids.append(tools.tool_execution_owner()['invocation_id'])
        return original_headers(*args)
    monkeypatch.setattr(tools, '_connector_request_headers', headers)
    native_registry = create_core_tool_registry(workspace_root=tmp_path)
    from nullion.tools import ToolRegistry
    from nullion.research_budget import _FixedResearchScope
    selected = ToolRegistry()
    selected.register(native_registry.get_spec('connector_request'), native_registry._handlers['connector_request'])
    registry = _FixedResearchScope(selected)
    assert registry.get_spec('connector_request').side_effect_class is ToolSideEffectClass.ACCOUNT_WRITE
    class Model:
        phase = 0
        def create(self, **kw):
            if (protocol := workflow_provider_reply(kw, completion=False)) is not None:
                return protocol
            self.phase += 1
            def tool(name, args):
                reply = call(name, args);reply['content'][0]['id'] += str(self.phase)
                return reply
            if self.phase == 1:
                return tool('request_tool_scope', {'capabilities': ['connector'],
                    'tool_names': ['connector_request'], 'required_tool_names': ['connector_request'], 'research_effort': 'standard',
                    'connector_app_ids': [provider], 'source_user_requested': True,
                    'source_evidence': 'この接続の読み取りを確認してください。',
                    'required_outcomes': [{'id': 'read', 'description': '接続先の読み取り応答を確認'}]})
            if self.phase == 2:
                args = {'provider_id': provider, 'url': url, 'method': 'GET'}
                return tool('code_mode', {'tool_names': ['connector_request'],
                    'code': "call_tool('connector_request', "+repr(args)+')'}) if code_mode == 'on' else tool('connector_request', args)
            if self.phase == 3:
                assert len(native_ids) == 1 and native_ids[0] in json.dumps(kw['messages'])
                return tool('request_tool_scope', {'capabilities': [], 'outcome_updates': [
                    {'id': 'read', 'status': 'verified', 'evidence': [{'invocation_id': native_ids[0],
                        'json_pointer': '/json/items', 'value': []}]}]})
            assert self.phase <= 5
            return text('接続先から読み取り応答を確認しました。')
    class Gateway(_ConnectorGatewayHandler):
        def _handle(self):
            self.__class__.calls.append({'method': self.command})
            body = json.dumps({'items': []}).encode()
            self.send_response(200)
            self.send_header('Content-Type', 'application/json')
            self.send_header('Content-Length', str(len(body)))
            self.end_headers()
            self.wfile.write(body)
    Gateway.calls = []
    with _MockApiServer(Gateway, port):
        result = AgentOrchestrator(model_client=Model()).run_turn(conversation_id='web:connector-outcome',
            principal_id='workspace_admin', user_message='この接続の読み取りを確認してください。',
            conversation_history=[], tool_registry=registry, policy_store=runtime.store, approval_store=runtime.store)
    assert result.response_fulfilled is True, [(r.tool_name, r.status, r.output, r.error) for r in result.tool_results]
    assert '読み取り応答を確認' in result.final_text
    native = next(r for r in result.tool_results if r.tool_name == 'connector_request')
    assert native.status == 'completed' and native.output['method'] == 'GET'
    assert not native.output.get('action_receipt')
    assert native.output['json']['items'] == []
    assert len(Gateway.calls) == 1 and Gateway.calls[0]['method'] == 'GET'
    import sqlite3
    with sqlite3.connect(tmp_path/'runtime.db') as db:
        saved = [json.loads(r[0]) for r in db.execute('SELECT payload FROM workflow_checkpoints')]
    assert saved and saved[-1]['outcomes']['read']['status'] == 'verified'
