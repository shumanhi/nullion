"""Real chat, browser, SQLite and Code Mode; deterministic external site/model."""
import json
import os
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import pytest

pytestmark = pytest.mark.skipif(os.environ.get('NULLION_RUN_E2E') != '1', reason='Docker E2E')


@pytest.mark.parametrize('mode', ['off', 'on'])
@pytest.mark.parametrize('count', [3, 9])
def test_research_stops_at_verified_requested_coverage_without_a_page_cap(tmp_path, monkeypatch, mode, count, record_property):
    from fastapi.testclient import TestClient
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.plugins.browser_plugin import register_browser_tools
    from nullion.plugins.browser_plugin.browser_policy import BrowserPolicy
    from nullion.preferences import save_preferences
    from nullion.reasoning_guidance import RESEARCH_STOPPING_GUIDANCE
    from nullion.tools import ToolRegistry
    from nullion.web_app import create_app
    from nullion.prompt_injection import UNTRUSTED_TOOL_OUTPUT_BOUNDARY_START, UNTRUSTED_TOOL_OUTPUT_BOUNDARY_END
    from tests.e2e.test_quoted_reply_review_and_cleanup import isolate, call, text
    from tests.workflow_provider_protocol import workflow_provider_reply
    runtime = isolate(tmp_path, monkeypatch)
    save_preferences({'outbound_request_mode': 'allow_all'})
    for key, value in {'NULLION_CODE_MODE': mode, 'NULLION_BROWSER_BACKEND': 'playwright',
            'NULLION_BROWSER_HEADLESS': 'true', 'NULLION_BROWSER_BLOCK_PRIVATE': 'false'}.items():
        monkeypatch.setenv(key, value)
    requests = []
    class Site(BaseHTTPRequestHandler):
        def do_GET(self):
            requests.append(self.path)
            if self.path.startswith('/optional'):
                time.sleep(1)
            number = self.path.rsplit('/', 1)[-1]
            body = f'<main><p>Verified option {number}; added 2026-11-15; available.</p>' + '<p>Source context.</p>' * 150
            body += '<a href="/optional/background">Additional background</a></main>'
            self.send_response(200); self.end_headers()
            self.wfile.write(body.encode())
        def log_message(self, *args): pass
    site = ThreadingHTTPServer(('127.0.0.1', 0), Site)
    threading.Thread(target=site.serve_forever, daemon=True).start()
    base = f'http://localhost:{site.server_port}'
    urls = [base + f'/read/{i}' for i in range(count)]
    batches = [urls[i:i+6] for i in range(0, count, 6)]
    class Model:
        phase = 0
        def create(self, **kwargs):
            protocol = workflow_provider_reply(kwargs, completion=True)
            if protocol is not None: return protocol
            if not kwargs.get('tools'): return text('{}')
            self.phase += 1
            if self.phase == 1:
                return call('request_tool_scope', {'capabilities': ['browser'], 'tool_names': ['browser_read_pages'],
                    'required_tool_names': ['browser_navigate' if count == 3 else 'browser_read_pages'],
                    'required_outcomes': [{'id': 'coverage', 'kind': 'read_coverage', 'description': '調べた範囲'}]})
            if self.phase == 2 and mode == 'on':
                program = "summaries=[]\n"
                for batch in batches:
                    arguments = {'independent_pages': True, 'pages': [{'url': url, 'read_kind': 'text'} for url in batch]}
                    program += "saved=call_tool('browser_read_pages', " + repr(arguments) + ")\n"
                    program += "for document in saved['output']['documents']:\n    summaries.append(document['text'].splitlines()[0])\n"
                return call('code_mode', {'tool_names': ['browser_read_pages'], 'code': program + 'summaries'})
            if mode == 'off' and self.phase < 2 + len(batches):
                return call('browser_read_pages', {'independent_pages': True,
                    'pages': [{'url': url, 'read_kind': 'text'} for url in batches[self.phase-2]]})
            assert self.phase == (3 if mode == 'on' else 2 + len(batches)), 'Completed research restarted'
            blocks = [b.get('text', '') for m in kwargs['messages'] for b in m.get('content', [])
                if isinstance(b, dict) and b.get('type') == 'text']
            checkpoint = next(b for b in reversed(blocks) if b.startswith('Retained discovered sources:'))
            assert RESEARCH_STOPPING_GUIDANCE in checkpoint
            ledger = json.loads(checkpoint.split(UNTRUSTED_TOOL_OUTPUT_BOUNDARY_START + '\n', 1)[1]
                .split('\n' + UNTRUSTED_TOOL_OUTPUT_BOUNDARY_END, 1)[0])
            observed = {r['url'] for r in ledger['observed_sources']}
            assert set(urls) <= observed, 'Batch evidence must prevent reopening already read pages'
            assert all(f'Verified option {i}' in json.dumps(kwargs['messages']) for i in range(count))
            return text('\n'.join(f'Verified option {i} — added 2026-11-15. {url}' for i, url in enumerate(urls)))
    standalone = []
    from nullion.plugins.browser_plugin.browser_tools import BrowserTools
    original_navigate = BrowserTools.browser_navigate

    def slow_navigation(owner, invocation):
        standalone.append(invocation.invocation_id)
        time.sleep(.6)
        return original_navigate(owner, invocation)

    monkeypatch.setattr(BrowserTools, 'browser_navigate', slow_navigation)
    model = Model(); registry = ToolRegistry()
    register_browser_tools(registry, policy=BrowserPolicy(), model_client_getter=lambda: model)
    samples = []
    try:
        with TestClient(create_app(runtime, AgentOrchestrator(model_client=model), registry)) as client:
            for index, prompt in enumerate(['選択した候補を確認してください。', 'Compara las opciones seleccionadas.', 'تحقق من جميع المصادر المحددة.']):
                model.phase = 0; before = len(requests); cid = f'web:research-{mode}-{count}-{index}'
                start = time.monotonic()
                response = client.post('/api/chat', json={'text': prompt, 'conversation_id': cid})
                samples.append(time.monotonic() - start)
                assert response.status_code == 200 and f'Verified option {count-1}' in response.json()['text'], response.text
                assert f'Pages checked for this request: {count}.' in response.json()['text'], response.text
                assert len([p for p in requests[before:] if p.startswith('/read/')]) == count
                assert not any(p.startswith('/optional') for p in requests[before:])
                turn = runtime.store.list_recent_conversation_events(cid, event_type='conversation.chat_turn')[-1]
                reads = [r for r in turn['tool_results'] if r['tool_name'] == 'browser_read_pages']
                scope = next(r['output'] for r in turn['tool_results'] if r['tool_name'] == 'request_tool_scope')
                assert scope['required_tool_names'] == ['browser_read_pages']
                assert not standalone
                assert turn['response_fulfilled'] is True
                # Older audit rows can be bounded DTO previews. The exact HTTP
                # visit count and observed source URLs above prove all pages.
                assert len(reads) == len(batches)
                assert all(r['status'] == 'completed' for r in turn['tool_results'])
        assert sum(samples) / len(samples) < 8 and max(samples) < 12, samples
        record_property('research_mean_seconds', sum(samples)/len(samples))
    finally:
        site.shutdown(); site.server_close()


@pytest.mark.parametrize('publish', [True, False])
def test_inline_draft_is_shown_before_it_can_be_marked_complete(tmp_path, monkeypatch, publish):
    from fastapi.testclient import TestClient
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.tools import ToolRegistry
    from nullion.web_app import create_app
    from tests.e2e.test_quoted_reply_review_and_cleanup import call, isolate, text

    runtime = isolate(tmp_path, monkeypatch)
    registry = ToolRegistry()
    body = 'Pedido 05B33. Faltaron las 11 salsas.'

    class Model:
        def create(self, **kwargs):
            names = {tool['name'] for tool in kwargs.get('tools', [])}
            if 'present_inline_draft' in names:
                if publish:
                    return call('present_inline_draft', {'drafts': [{'id': 'draft', 'body': body}]})
                return text('The draft is ready above.')
            if 'request_tool_scope' in names:
                return call('request_tool_scope', {'capabilities': [], 'required_outcomes': [
                    {'id': 'draft', 'kind': 'inline_draft', 'description': '注文についての下書き'}]})
            return text('{}')

    cid = 'web:draft-verification'
    with TestClient(create_app(runtime, AgentOrchestrator(model_client=Model()), registry)) as client:
        response = client.post('/api/chat', json={'conversation_id': cid, 'text': 'Pedido 05B33, faltan 11 salsas. '
                                 'Escribe un borrador para mi revisión.'})
    assert response.status_code == 200, response.text
    result = response.json()
    turn = runtime.store.list_recent_conversation_events(cid, event_type='conversation.chat_turn')[-1]
    assert not result.get('artifacts') and not result.get('suspended_for_approval')
    if publish:
        assert body in result['text'] and turn['response_fulfilled'] is True, result
    else:
        assert 'ready above' not in result['text'] and turn['response_fulfilled'] is False, result
