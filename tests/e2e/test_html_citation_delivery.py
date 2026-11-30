"""Native source receipts and draft advisories survive Web artifact delivery."""
import os

import pytest

from tests.workflow_provider_protocol import workflow_provider_reply


pytestmark = pytest.mark.skipif(os.environ.get('NULLION_RUN_E2E') != '1', reason='Docker E2E only')


@pytest.mark.parametrize('observed', [True, False], ids=['captured-source', 'draft-advisory'])
def test_html_citation_is_preserved_or_flagged_in_download(tmp_path, monkeypatch, observed):
    from fastapi.testclient import TestClient
    from nullion import chat_store, web_app
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.artifacts import artifact_root_for_principal
    from nullion.runtime import bootstrap_persistent_runtime
    from nullion.tools import (ToolRegistry, ToolResult, ToolRiskLevel, ToolSideEffectClass, ToolSpec,
                               _build_file_write_handler)

    monkeypatch.setenv('HOME', str(tmp_path))
    monkeypatch.setenv('NULLION_HOME', str(tmp_path / 'home'))
    monkeypatch.setenv('NULLION_ENV_FILE', str(tmp_path / 'missing.env'))
    monkeypatch.setenv('NULLION_MEMORY_ENABLED', '0')
    monkeypatch.setenv('NULLION_TASK_PLANNER_FEED_MODE', 'off')
    monkeypatch.setattr(chat_store, '_store', None)
    conversation = 'web:html-citation'
    root = artifact_root_for_principal(conversation)
    root.mkdir(parents=True, exist_ok=True)
    path = root / 'report.html'
    url = 'https://example.org/'
    markup = ('<!doctype html><html><head><title>Informe</title></head><body>'
              f'<p>情報 37</p><a href="{url}">Fuente</a></body></html>')
    registry = ToolRegistry(filesystem_allowed_roots=[tmp_path])
    reads = []
    writes = []

    def read(invocation):
        reads.append(invocation)
        return ToolResult(invocation.invocation_id, invocation.tool_name, 'completed', {
            'result_kind': 'browser_page_collection',
            'completed_pages': 1,
            'documents': [{'url': url, 'text': '情報 37', 'document_title': 'Informe'}],
        })

    writer = _build_file_write_handler(tmp_path, allowed_roots=[tmp_path])

    def write(invocation):
        result = writer(invocation)
        writes.append(result)
        return result

    registry.register(ToolSpec('browser_read_pages', 'Read captured browser pages', ToolRiskLevel.LOW,
        ToolSideEffectClass.READ, False, 5, capability_tags=('web',)), read)
    registry.register(ToolSpec('file_write', 'Write HTML', ToolRiskLevel.LOW,
        ToolSideEffectClass.WRITE, False, 5, capability_tags=('local_files',)), write)

    class Provider:
        phase = 0

        def create(self, **request):
            protocol = workflow_provider_reply(request, completion=True)
            if protocol is not None:
                return protocol
            tools = {definition['name'] for definition in request.get('tools', ())}

            def call(name, arguments):
                return {'stop_reason': 'tool_use', 'content': [
                    {'type': 'tool_use', 'id': f'call-{self.phase}-{name}', 'name': name, 'input': arguments}
                ]}

            def answer(text):
                return {'stop_reason': 'end_turn', 'content': [{'type': 'text', 'text': text}]}

            if 'select_attachment_format' in tools:
                return call('select_attachment_format', {'extension': '.html', 'confidence': 1})
            if 'select_artifact_delivery' in tools:
                return call('select_artifact_delivery', {'status': 'selected', 'selected_ids': ['a0']})
            if not tools:
                return answer('{}')
            self.phase += 1
            if self.phase == 1:
                selected = ['file_write', 'browser_read_pages'] if observed else ['file_write']
                return call('request_tool_scope', {'capabilities': ['web', 'local_files'] if observed else ['local_files'],
                    'tool_names': selected, 'required_tool_names': selected, 'artifact_extensions': ['.html']})
            if self.phase == 2 and observed:
                return call('browser_read_pages', {'pages': [{'url': url, 'read_kind': 'text'}]})
            if self.phase == (3 if observed else 2):
                return call('file_write', {'path': str(path), 'content': markup})
            return answer(f'Informe adjunto.\nMEDIA:{path}')

    runtime = bootstrap_persistent_runtime(tmp_path / 'runtime.db')
    provider = Provider()
    runtime.model_client = provider
    application = web_app.create_app(runtime, orchestrator=AgentOrchestrator(model_client=provider), registry=registry)
    with TestClient(application) as client:
        prompt = (f'{url} を確認して、出典を添付のHTMLに記載してください。' if observed else
                  'Adjunta un borrador HTML con la referencia proporcionada.')
        response = client.post('/api/chat', json={'text': prompt, 'conversation_id': conversation})
        assert response.status_code == 200, response.text
        artifact, = response.json()['artifacts']
        downloaded = client.get(artifact['url'])
        assert downloaded.status_code == 200
        assert downloaded.content == path.read_bytes()
        assert f'href="{url}"' in downloaded.text
        assert len(reads) == int(observed)
        assert [result.status for result in writes] == ['completed']
        if observed:
            assert 'Unverified source links' not in downloaded.text
            assert 'citation_warning' not in writes[0].output
        else:
            assert 'Unverified source links in this draft' in downloaded.text
            assert writes[0].output['citation_warning']['urls'] == [url]
