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
