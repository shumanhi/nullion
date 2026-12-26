"""Native browser snapshots and read fallback through real chat and Code Mode."""
import json
import os
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import pytest

pytestmark = pytest.mark.skipif(os.environ.get('NULLION_RUN_E2E') != '1', reason='Container E2E')


@pytest.mark.parametrize('known_destination', [True, False])
def test_cart_browser_reads_stay_on_the_shallowest_path(tmp_path, monkeypatch, record_property, known_destination):
    from fastapi.testclient import TestClient
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.plugins.browser_plugin import register_browser_tools
    from nullion.plugins.browser_plugin.browser_policy import BrowserPolicy
    from nullion.tools import ToolRegistry
    from nullion.web_app import create_app
    from tests.e2e.test_quoted_reply_review_and_cleanup import isolate, text, call
    from tests.workflow_provider_protocol import is_tool_scope_request, workflow_provider_reply
    runtime = isolate(tmp_path, monkeypatch)
    monkeypatch.setenv('NULLION_CODE_MODE', 'on')
    monkeypatch.setenv('NULLION_BROWSER_BACKEND', 'playwright')
    monkeypatch.setenv('NULLION_BROWSER_HEADLESS', 'true')
    monkeypatch.setenv('NULLION_BROWSER_BLOCK_PRIVATE', 'false')
    class Site(BaseHTTPRequestHandler):
        def do_GET(self):
            # Force a large, realistic native snapshot without a giant content
            # field. Link URLs are opaque and must survive projection intact.
            links = ''.join(f'<a aria-label="Referencia {i}" href="/item/{i}?opaque={"x"*350}">Artículo {i}</a>' for i in range(180))
            content = '<main id="basket">Manzanas — $7; Café — $12; Total $19.</main>'
            if self.path.startswith('/cart'): content = '<a id="details" href="/basket">Abrir cesta</a>'+links
            body = ('<html><body>'+content+'</body></html>').encode()
            self.send_response(200); self.send_header('Content-Type', 'text/html; charset=utf-8'); self.end_headers(); self.wfile.write(body)
        def log_message(self, *_): pass
    site = ThreadingHTTPServer(('127.0.0.1', 0), Site)
    threading.Thread(target=site.serve_forever, daemon=True).start()
    # Use the loopback IP as a structured URL. Bare localhost is not a
    # recognized domain in the task-frame extractor.
    origin = f'http://127.0.0.1:{site.server_port}'
    basket_url = origin + '/basket'
    class Model:
        phase = 0
        plain = False
        def create(self, **kw):
            protocol = workflow_provider_reply(kw)
            if protocol is not None: return protocol
            if is_tool_scope_request(kw) and not self.plain:
                return text(json.dumps({'web_action': 'browser_interaction', 'confidence': 1,
                    'requested_tool_names': ['browser_read_pages'] if known_destination else ['browser_navigate']}))
            if not kw.get('tools'): return text('{}')
            if self.plain: return text('24')
            self.phase += 1
            if self.phase == 1:
                scope = next(tool for tool in kw['tools'] if tool['name'] == 'request_tool_scope')
                from nullion.source_selection import NAMED_SOURCE_READ_GUIDANCE

                # Both scope views receive the shared account read instruction.
                assert any(NAMED_SOURCE_READ_GUIDANCE in block.get('text', '')
                           for msg in kw['messages'] if msg['role'] == 'system'
                           for block in msg['content'] if isinstance(block, dict))
                assert 'browser_read_pages' in scope['input_schema']['properties']['tool_names']['items']['enum']
                if known_destination:
                    assert 'use browser_read_pages directly for a known destination' in scope['description']
                    assert any(tool['name'] == 'browser_read_pages' for tool in kw['tools'])
                    return call('browser_read_pages', {'pages': [{'url': basket_url, 'read_kind': 'text'}]})
                return call('request_tool_scope', {'capabilities': ['web'], 'tool_names': ['browser_run_js']})
            if self.phase == 2 and not known_destination:
                enum = next(d for d in kw['tools'] if d['name'] == 'code_mode')['input_schema']['properties']['tool_names']['items']['enum']
                assert {'browser_navigate','browser_snapshot','browser_extract_text'} <= set(enum)
                # No JS is required: the scope must retain the safe native reads.
                return call('code_mode', {'tool_names': ['browser_navigate','browser_snapshot','browser_extract_text'], 'code':
                    "r=call_tool('browser_navigate', {'url':"+repr(origin + '/cart')+"})\n"
                    "s=r['output']['session_id']\n"
                    "snapshot=call_tool('browser_snapshot', {'session_id':s,'max_elements':180})\n"
                    "assert len(snapshot['output']['snapshot']['elements']) == 180\n"
                    "target=[e['href'] for e in snapshot['output']['snapshot']['elements'] if e.get('text') == 'Abrir cesta'][0]\n"
                    "call_tool('browser_navigate', {'session_id':s,'url':target})\n"
                    "call_tool('browser_extract_text', {'session_id':s,'selector':'#basket','ready_selector':'#basket','include_links':False})['output']['text']"})
            expected_rounds = 2 if known_destination else 3
            assert self.phase == expected_rounds, 'A read or scope repair added another model round'
            assert 'Manzanas' in json.dumps(kw['messages'],ensure_ascii=False)
            return text('Manzanas: $7. Café: $12. Total: $19.')
    model = Model(); registry = ToolRegistry(); register_browser_tools(registry, policy=BrowserPolicy())
    try:
        with TestClient(create_app(runtime, AgentOrchestrator(model_client=model), registry)) as client:
            samples=[]
            for index, prompt in enumerate(['青空市場のカートの中身は？', '¿Qué hay en mi cesta de Mercado Azul?', 'Que contient mon panier chez Marché Bleu ?']):
                if known_destination:
                    prompt += ' ' + basket_url
                model.phase=0; start=time.monotonic(); cid=f'web:cart-recovery-{index}'
                result=client.post('/api/chat',json={'text':prompt,'conversation_id':cid})
                samples.append(time.monotonic()-start)
                assert result.status_code==200 and 'Total: $19' in result.json()['text'],result.text
                turn=next(r for r in reversed(runtime.store.list_conversation_events(cid)) if r.get('event_type')=='conversation.chat_turn')
                assert turn['response_fulfilled'] is True
                assert model.phase == (2 if known_destination else 3)
                if known_destination:
                    assert [r['tool_name'] for r in turn['tool_results']] == ['browser_read_pages']
                assert not any(r['tool_name']=='inspect_retained_evidence' for r in turn['tool_results'])
                assert all(r['status']=='completed' for r in turn['tool_results'])
            assert sum(samples)/len(samples)<10 and max(samples)<15,samples
            record_property('cart_average_seconds',sum(samples)/len(samples))
            record_property('cart_max_seconds',max(samples))
            model.plain=True; start=time.monotonic()
            result=client.post('/api/chat',json={'text':'4 × 6','conversation_id':'web:plain-after-cart'})
            assert result.json()['text']=='24' and time.monotonic()-start<2
    finally:
        registry.run_cleanup_hooks(); site.shutdown(); site.server_close()


def test_browser_reads_visible_embedded_document_after_click(tmp_path, monkeypatch):
    from fastapi.testclient import TestClient
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.plugins.browser_plugin import register_browser_tools
    from nullion.plugins.browser_plugin.browser_policy import BrowserPolicy
    from nullion.tools import ToolRegistry
    from nullion.web_app import create_app
    from tests.e2e.test_quoted_reply_review_and_cleanup import isolate, text, call
    from tests.workflow_provider_protocol import workflow_provider_reply

    runtime = isolate(tmp_path, monkeypatch)
    monkeypatch.setenv("NULLION_CODE_MODE", "on")
    monkeypatch.setenv("NULLION_BROWSER_BACKEND", "playwright")
    monkeypatch.setenv("NULLION_BROWSER_HEADLESS", "true")
    monkeypatch.setenv("NULLION_BROWSER_BLOCK_PRIVATE", "false")
    panel_path = "/r/936?edition=2&pass=4"
    fact = "Première série à 19 €"

    class Site(BaseHTTPRequestHandler):
        def do_GET(self):
            if self.path == "/listing":
                content = f"""<button id="open">Voir les tarifs</button>
                    <iframe title="Tarifs" id="offer" hidden></iframe>
                    <iframe title="Masqué" src="/ignored" hidden></iframe>
                    <iframe title="Adresse invalide" src="http://["></iframe>
                    <script>
                    document.getElementById('open').onclick = () => {{
                      const frame = document.getElementById('offer');
                      frame.hidden = false;
                      frame.contentWindow.location.replace({json.dumps(panel_path)});
                      document.getElementById('open').remove();
                    }};
                    </script>"""
            elif self.path == panel_path:
                content = f'<main id="options">{fact}</main>'
            else:
                content = "<main>Document non pertinent</main>"
            self.send_response(200)
            self.send_header("Content-Type", "text/html; charset=utf-8")
            self.end_headers()
            self.wfile.write(content.encode())

        def log_message(self, *_):
            pass

    site = ThreadingHTTPServer(("127.0.0.1", 0), Site)
    threading.Thread(target=site.serve_forever, daemon=True).start()
    origin = f"http://localhost:{site.server_port}"
    names = ["browser_navigate", "browser_snapshot", "browser_click_id", "browser_extract_text"]
    program = (
        f"nav = call_tool('browser_navigate', {{'url': {origin + '/listing'!r}}})\n"
        "session = nav['output']['session_id']\n"
        "snap = call_tool('browser_snapshot', {'session_id': session})['output']['snapshot']\n"
        "opener = [e['element_id'] for e in snap['elements'] if e['text'] == 'Voir les tarifs'][0]\n"
        "panel = call_tool('browser_click_id', {'session_id': session, 'element_id': opener, "
        "'observe_after': {'timeout_seconds': 4}})['output']['snapshot']\n"
        "documents = panel['embedded_documents']\n"
        "assert len(documents) == 1 and documents[0]['title'] == 'Tarifs'\n"
        "assert documents[0]['source'] == 'active_document'\n"
        "call_tool('browser_navigate', {'session_id': session, 'url': documents[0]['url']})\n"
        "call_tool('browser_extract_text', {'session_id': session, "
        "'ready_selector': '#options', 'selector': '#options'})['output']['text']"
    )

    class Model:
        phase = 0

        def create(self, **kwargs):
            protocol = workflow_provider_reply(kwargs)
            if protocol is not None:
                return protocol
            if not kwargs.get("tools"):
                return text("{}")
            self.phase += 1
            if self.phase == 1:
                return call("request_tool_scope", {"capabilities": ["web"], "tool_names": names})
            if self.phase == 2:
                return call("code_mode", {"tool_names": names, "code": program})
            assert self.phase == 3
            assert fact in json.dumps(kwargs["messages"], ensure_ascii=False)
            return text(fact)

    model = Model()
    registry = ToolRegistry()
    register_browser_tools(registry, policy=BrowserPolicy())
    conversation = "web:embedded-price"
    try:
        with TestClient(create_app(runtime, AgentOrchestrator(model_client=model), registry)) as client:
            response = client.post("/api/chat", json={
                "text": f"Quel est le tarif de la première série ? {origin}/listing",
                "conversation_id": conversation,
            })
            reply = response.json()["text"]
            assert response.status_code == 200 and fact in reply, response.text
            assert origin + panel_path in reply
            turn = next(event for event in reversed(runtime.store.list_conversation_events(conversation))
                        if event.get("event_type") == "conversation.chat_turn")
            assert turn["response_fulfilled"] is True
            expected_results = {"browser_click_id", "browser_extract_text"}
            completed = {row["tool_name"] for row in turn["tool_results"] if row["status"] == "completed"}
            assert expected_results <= completed
    finally:
        registry.run_cleanup_hooks()
        site.shutdown()
        site.server_close()
