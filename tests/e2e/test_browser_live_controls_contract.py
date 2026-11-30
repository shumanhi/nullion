"""Real browser interaction, selected controls, API persistence and delivery."""
from __future__ import annotations

from tests.workflow_provider_protocol import workflow_provider_reply
import json
import os
import re
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import pytest

pytestmark = pytest.mark.skipif(os.environ.get('NULLION_RUN_E2E') != '1', reason='container E2E only')


def test_dynamic_times_prices_and_stock_keep_live_control_evidence(tmp_path, monkeypatch, record_property, source_summary_model_reply):
    from fastapi.testclient import TestClient
    from nullion import web_app
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.plugins.browser_plugin import register_browser_tools
    from nullion.plugins.browser_plugin.browser_policy import BrowserPolicy
    from nullion.runtime import bootstrap_persistent_runtime
    from nullion.tools import ToolRegistry

    pytest.importorskip('stagehand')
    monkeypatch.setenv('NULLION_BROWSER_BLOCK_PRIVATE', 'false')
    monkeypatch.setenv('NULLION_BROWSER_HEADLESS', 'true')
    monkeypatch.setenv('NULLION_BROWSER_BACKEND', 'playwright')
    monkeypatch.setenv('NULLION_BROWSER_USE_SANDBOX', 'false')
    monkeypatch.delenv('NULLION_BROWSER_USE_CDP_URL', raising=False)
    monkeypatch.setenv('NULLION_WORKSPACE_STORAGE_ROOT', str(tmp_path / 'workspaces'))
    monkeypatch.setattr(web_app, '_schedule_web_builder_reflection', lambda *a, **kw: None)
    monkeypatch.setattr(web_app, '_schedule_web_no_tool_memory_capture', lambda *a, **kw: None)

    class Page(BaseHTTPRequestHandler):
        def do_GET(self):
            self.send_response(200)
            self.send_header('Content-Type', 'text/html; charset=utf-8')
            self.end_headers()
            if self.path == '/frame':
                self.wfile.write(b'<html><body>Embedded booking controls</body></html>'); return
            self.wfile.write('''<html><body>
                <input aria-label="日付" value="2026-10-10">
                <select aria-label="人数" style="display:none"><option value="2" selected>2</option><option value="3">3</option></select>
                <select aria-label="時刻" style="display:none"><option value="19:00" selected>7:00 PM</option><option value="18:00">6:00 PM</option><option value="17:00" disabled>5:00 PM</option></select>
                <button onclick="document.getElementById('results').hidden=false;history.replaceState(null,'','?state='+('x'.repeat(6000)))">確認</button>
                <section id="results" hidden><button>19:30</button><p>$84</p><p>12 units</p></section><input type="password" value="fixture-private-value">
                <output id="selection-events"></output><iframe name="dynamic-frame"></iframe>
                <script>
                    document.querySelector('iframe').contentWindow.location.replace('FRAME_URL');
                    const time = document.querySelector('select[aria-label="時刻"]');
                    for (const event of ['input', 'change']) {
                        time.addEventListener(event, () => {
                            document.getElementById('selection-events').textContent += event + ' ';
                        });
                    }
                </script>
                </body></html>'''.replace('FRAME_URL', f'http://127.0.0.1:{self.server.server_port}/frame').encode())
        def log_message(self, *_):
            pass

    server = ThreadingHTTPServer(('127.0.0.1', 0), Page)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    url = f'http://localhost:{server.server_port}/product.html'
    samples = []
    try:
        for number, (prompt, label, value) in enumerate((
            ('予約できる時間と人数を調べて', '予約時間', '19:30'),
            ('Compara el precio y la fecha seleccionada', 'Precio', '$84'),
            ('تحقق من المخزون والإعدادات المختارة', 'المخزون', '12 units'),
        )):
            prompt = f'{prompt} {url}'
            report = {'goal_status': 'partial', 'next_action': 'report', 'unknowns': [], 'blocker': None,
                'pending_controls': [{'source_id': 0, 'control_index': 2}],
                'observations': [{'label': label, 'value': value, 'quote': value},
                    {'label': '日付', 'value': '2026-10-10', 'quote': '2026-10-10', 'control_index': 0},
                    {'label': '人数', 'value': '2', 'quote': '2', 'control_index': 1}]}
            class Model:
                model = 'controlled-external-provider'
                browser_calls = 0
                outer_calls = 0
                def create(self, **kwargs):
                    protocol_reply = workflow_provider_reply(kwargs, completion=False)
                    if protocol_reply is not None: return protocol_reply
                    texts = [text for m in kwargs['messages'] for text in ([m['content']] if isinstance(m.get('content'), str) else [part.get('text', '') for part in m.get('content', []) if part.get('type') == 'text'])]
                    def reply(text):
                        return {'stop_reason': 'end_turn', 'content': [{'type': 'text', 'text': text}]}
                    names = {tool['name'] for tool in kwargs.get('tools', ())}
                    if 'record_browser_evidence' in names:
                        from nullion.prompt_injection import UNTRUSTED_TOOL_OUTPUT_BOUNDARY_START

                        self.browser_calls += 1
                        raw = kwargs['messages'][-1]['content'].split(UNTRUSTED_TOOL_OUTPUT_BOUNDARY_START, 1)[1]
                        state = json.JSONDecoder().raw_decode(raw.lstrip())[0]
                        page, prior = state['page'], state['prior']
                        if self.browser_calls == 1:
                            match = re.search(r'\[([0-9]+-[0-9]+)\][^\n]*確認', '\n'.join(texts))
                            assert match
                            tool = next(tool for tool in kwargs['tools'] if tool['name'] == 'stagehand_action')
                            key, = tool['input_schema']['properties']
                            fields = tool['input_schema']['properties'][key]['items']['required']
                            action = {'elementId': match.group(1), 'description': '確認', 'method': 'click', 'arguments': []}
                            name, args = 'stagehand_action', {key: [{field: action[field] for field in fields}]}
                        elif self.browser_calls in (4, 5, 6):
                            assert 'select_captured_option' in names
                            if self.browser_calls == 5:
                                assert prior['control_selection']['reason'] == 'capture_changed'
                            if self.browser_calls == 6:
                                assert prior['control_selection']['reason'] == 'option_unavailable'
                            name, args = 'select_captured_option', {
                                'source_id': 0 if self.browser_calls == 4 else page['source_id'],
                                'control_index': 2, 'option_value': '17:00' if self.browser_calls == 5 else '18:00'}
                        else:
                            assert 'fixture-private-value' not in '\n'.join(texts)
                            assert page['frames'][0]['source_url'] == f'http://127.0.0.1:{server.server_port}/frame'
                            assert page['controls'][1]['visible'] is False
                            if self.browser_calls == 2:
                                fields = [{'source_url': url + '?state=x'} for _ in report['observations']]
                            else:
                                fields = [{'source_id': page['source_id']} for _ in report['observations']]
                            if self.browser_calls == 3:
                                assert all(row['reason'] == 'source_not_captured' for row in prior['report_rejections'])
                            args = {**report, 'observations': [{**row, **field}
                                for row, field in zip(report['observations'], fields, strict=True)],
                                'pending_controls': [{'source_id': page['source_id'], 'control_index': 2}]}
                            if self.browser_calls == 7:
                                assert prior['control_selection']['selected_value'] == '18:00'
                                assert page['controls'][2]['value'] == '18:00'
                                assert any(line['text'].strip() == 'input change' for line in page['text_lines'])
                                args.update(goal_status='answered', pending_controls=[])
                                args['observations'].append({'label': '時刻', 'source_id': page['source_id'],
                                    'control_index': 2, 'control_property': 'value', 'semantic_role': 'interface_control'})
                            name = 'record_browser_evidence'
                        return {'stop_reason': 'tool_use', 'content': [{'type': 'tool_use', 'id': str(self.browser_calls),
                            'name': name, 'input': args}]}
                    reviewed = source_summary_model_reply(kwargs)
                    if reviewed is not None:
                        if str(kwargs.get('system', '')).startswith('You are a semantic completion reviewer'):
                            evidence = json.loads(kwargs['messages'][0]['content'][0]['text'])['tool_evidence']
                            browser = next(row['output'] for row in evidence if row['tool_name'] == 'browser_run_task')
                            assert any(row['value'] == value for row in browser['observations'])
                            assert any(row.get('control_state') for row in browser['observations'])
                        return reviewed
                    if not kwargs.get('tools'):
                        return reply(json.dumps({'web_action': 'browser_interaction', 'requested_tool_names': ['browser_run_task'], 'required_tool_names': ['browser_run_task'], 'confidence': 1}))
                    self.outer_calls += 1
                    if any(t['name']=='present_source_answer' for t in kwargs.get('tools',[])):
                        from test_source_and_status_delivery_contracts import source_presentation_response
                        return source_presentation_response(kwargs)
                    if self.outer_calls == 1:
                        return {'stop_reason': 'tool_use', 'content': [{'type': 'tool_use', 'id': 'scope', 'name': 'request_tool_scope',
                            'input': {'capabilities': ['web'], 'tool_names': ['browser_read_pages', 'browser_run_task'],
                                'required_tool_names': ['browser_run_task'], 'artifact_extensions': ['.png']}}]}
                    if self.outer_calls == 2:
                        return {'stop_reason': 'tool_use', 'content': [
                            {'type':'tool_use','id':'native-first','name':'browser_read_pages',
                             'input':{'pages':[{'url':url,'read_kind':'text'}]}},
                            {'type': 'tool_use', 'id': 'browse', 'name': 'browser_run_task',
                            'input': {'task': prompt, 'url': url, 'max_steps': 10, 'execution_kind': 'adaptive_interaction', 'interaction_reason': 'Inspect live dynamic controls and their selected state'}}]}
                    assert self.outer_calls == 3
                    return reply(f'{label}: {value}. 日付: 2026-10-10. 人数: 2.')

            runtime = bootstrap_persistent_runtime(tmp_path / f'{number}.db')
            model = Model()
            runtime.model_client = model
            registry = ToolRegistry()
            register_browser_tools(registry, policy=BrowserPolicy(), model_client_getter=lambda: model)
            app = web_app.create_app(runtime, orchestrator=AgentOrchestrator(model_client=model), registry=registry)
            started = time.monotonic()
            with TestClient(app) as client:
                response = client.post('/api/chat', json={'text': prompt, 'conversation_id': f'web:controls-{number}'})
            samples.append(time.monotonic() - started)
            assert response.status_code == 200, response.text
            assert value in response.json()['text'] and '2026-10-10' in response.json()['text'], response.json()
            assert response.json()['artifacts'] == [], response.json()
            turns = [e for e in runtime.store.list_conversation_events(f'web:controls-{number}') if e.get('event_type') == 'conversation.chat_turn']
            output = next(result['output'] for result in turns[-1]['tool_results'] if result['tool_name'] == 'browser_run_task')
            assert output.get('rejected_observations') == 3, output
            assert output['rejection_counts'] == {'source_not_captured': 3}, output
            assert output['report_status'] == 'completed', output
            assert {row['value'] for row in output['observations']} == {value, '2026-10-10', '2', '18:00'}, output
            hidden_settings = [row for row in output['observations'] if row.get('control_state', {}).get('visible') is False]
            assert {row['value'] for row in hidden_settings} == {'2', '18:00'}, output
            assert all(row['semantic_role'] == 'interface_control' and
                       row['control_state']['observed_property'] == 'value' for row in hidden_settings), output
            assert len(output['page_url']) > 6000 and len(json.dumps(output)) < 12000, output
            assert all(descriptor['role'] == 'source' for descriptor in output['artifact_descriptors'])
            assert model.browser_calls == 7 and model.outer_calls == 3
        record_property('dynamic_browser_average_seconds', sum(samples) / len(samples))
        assert sum(samples) / len(samples) < 25, samples
        assert max(samples) < 35, samples
    finally:
        server.shutdown()
        server.server_close()


@pytest.fixture(autouse=True)
def explicit_independent_sdk_fixture(monkeypatch):
    # These anonymous-provider fixtures exercise the independent SDK mode.
    # Managed login preservation has its own real shared-CDP/cookie contract.
    monkeypatch.setenv('NULLION_BROWSER_BACKEND', 'playwright')
    monkeypatch.delenv('NULLION_BROWSER_CDP_URL', raising=False)
