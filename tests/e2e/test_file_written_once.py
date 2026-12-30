"""A chat settles its facts before it writes the file, and the file arrives in every case."""
import os

import pytest

from tests.workflow_provider_protocol import workflow_provider_reply

pytestmark = pytest.mark.skipif(os.environ.get('NULLION_RUN_E2E') != '1', reason='Container E2E')


@pytest.mark.parametrize('prompt', ['Schreib die Werte in eine HTML-Datei.', '値を HTML ファイルにまとめて。'])
@pytest.mark.parametrize('style', ['checks', 'gives_up', 'never_proves', 'ignores_the_offer', 'few_steps'])
def test_the_file_is_written_once_after_the_check(tmp_path, monkeypatch, prompt, style):
    from fastapi.testclient import TestClient
    from nullion import chat_store, web_app
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.artifacts import artifact_root_for_principal
    from nullion.runtime import bootstrap_persistent_runtime
    from nullion.tools import (ToolRegistry, ToolResult, ToolRiskLevel, ToolSideEffectClass, ToolSpec,
                               _build_file_write_handler)

    for name, value in {'HOME': tmp_path, 'NULLION_HOME': tmp_path / 'home', 'NULLION_ENV_FILE': tmp_path / 'none.env',
                        'NULLION_MEMORY_ENABLED': '0', 'NULLION_TASK_PLANNER_FEED_MODE': 'off',
                        'NULLION_CODE_MODE': 'off'}.items():
        monkeypatch.setenv(name, str(value))
    if style == 'few_steps':
        monkeypatch.setenv('NULLION_AGENT_TURN_MAX_ITERATIONS', '7')
        monkeypatch.setenv('NULLION_COMPLEX_AGENT_TURN_MAX_ITERATIONS', '7')
    chat_store._store = None
    conversation = 'web:file-once'
    root = artifact_root_for_principal(conversation)
    root.mkdir(parents=True, exist_ok=True)
    path = root / 'werte.html'
    reads, writes, offers = [], [], []
    registry = ToolRegistry(filesystem_allowed_roots=[tmp_path])
    save = _build_file_write_handler(tmp_path, allowed_roots=[tmp_path])

    def read(invocation):
        reads.append(invocation.invocation_id)
        return ToolResult(invocation.invocation_id, invocation.tool_name, 'completed', {'value': 36 + len(reads)})

    def write(invocation):
        writes.append(invocation.invocation_id)
        return save(invocation)

    registry.register(ToolSpec('load_value', 'Load a value', ToolRiskLevel.LOW, ToolSideEffectClass.READ, False, 5,
                               capability_tags=('local_files',), input_schema={'type': 'object'}), read)
    registry.register(ToolSpec('file_write', 'Write requested files', ToolRiskLevel.LOW, ToolSideEffectClass.WRITE, False, 10,
                               capability_tags=('local_files',), produced_artifact_extensions=('.html',)), write)

    class Provider:
        phase = 0

        def create(self, **kwargs):
            if (reply := workflow_provider_reply(kwargs, completion=True)) is not None:
                return reply
            names = {row['name'] for row in kwargs.get('tools', [])}

            def tool(name, data):
                return {'stop_reason': 'tool_use', 'content': [
                    {'type': 'tool_use', 'id': f'{name}{self.phase}', 'name': name, 'input': data}]}

            def text(words):
                return {'stop_reason': 'end_turn', 'content': [{'type': 'text', 'text': words}]}

            def proof(key, value, pointer='/value', receipt=0):
                return tool('request_tool_scope', {'capabilities': [], 'outcome_updates': [{
                    'id': key, 'status': 'verified', 'evidence': [
                        {'invocation_id': receipt, 'json_pointer': pointer, 'value': value}]}]})

            if not names:
                return text('{}')
            self.phase += 1
            assert self.phase < 16, 'The request never ended'
            if self.phase == 1:
                return tool('request_tool_scope', {
                    'research_effort': 'standard', 'capabilities': ['local_files'], 'tool_names': ['load_value', 'file_write'],
                    'required_tool_names': ['load_value', 'file_write'], 'artifact_extensions': ['.html'],
                    'required_outcomes': [{'id': 'wert', 'description': 'Aktueller Wert'},
                                          {'id': 'datei', 'kind': 'artifact', 'description': 'HTML-Datei'}]})
            if not reads:
                return tool('load_value', {})
            offers.append('file_write' in names)
            html = f'<!doctype html><html><body><p>{36 + len(reads)}</p></body></html>'
            if style == 'gives_up' and len(offers) == 1 and not offers[0]:
                return text('Ich kann keine Datei schreiben.')
            if not writes and (offers[-1] or style == 'ignores_the_offer'):
                return tool('file_write', {'path': str(path), 'content': html})
            if style == 'never_proves' and not writes:
                return proof('wert', 99, receipt=reads[-1])
            if len(reads) == 1 and style != 'never_proves':
                return tool('load_value', {'latest': True})  # The detail is only complete with a second look.
            if len(writes) == 1 and style == 'checks' and not offers[0] is False:
                return tool('file_write', {'path': str(path), 'content': html})
            if not self.proven and style != 'never_proves':
                self.proven = True
                return proof('wert', 38, receipt=reads[-1])
            if writes:
                return text(f'Fertig.\nMEDIA:{path}')
            return proof('wert', 38, receipt=reads[-1])

        proven = False

    runtime = bootstrap_persistent_runtime(tmp_path / 'runtime.db')
    model = Provider()
    runtime.model_client = model
    with TestClient(web_app.create_app(runtime, orchestrator=AgentOrchestrator(model_client=model), registry=registry)) as client:
        response = client.post('/api/chat', json={'text': prompt, 'conversation_id': conversation})
        assert response.status_code == 200, response.text
        data = response.json()
        print('OFFERS', style, offers, len(writes), model.phase, data.get('text'))
        assert [row['name'] for row in data['artifacts']] == [path.name], data
        content = client.get(data['artifacts'][0]['url']).content.decode()
    if style == 'few_steps':
        assert offers[0]  # The last steps belong to the file.
        return
    assert len(writes) == 1 and offers[0] is False
    if style == 'checks':
        assert '<p>38</p>' in content  # Everything that was read is in the only version.
    if style == 'gives_up':
        assert offers[1], 'After a reply without a result the file tools are back at once'
    if style == 'never_proves':
        assert True in offers[:4]
