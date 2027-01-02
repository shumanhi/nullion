"""Real API, SQLite, cron workflow and platform message boundaries."""
from __future__ import annotations
from tests.workflow_provider_protocol import workflow_provider_reply
import asyncio
import json
import os
import threading
import time
from pathlib import Path
from types import SimpleNamespace
import pytest
pytestmark=pytest.mark.skipif(os.environ.get('NULLION_RUN_E2E')!='1', reason='container E2E only')


from tests.source_answer_fixture import source_presentation_response


@pytest.fixture
def public_source_pages(monkeypatch):
    """Real native prereads; only the delegated external provider is simulated."""
    from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
    monkeypatch.setenv('NULLION_BROWSER_BACKEND','playwright')
    monkeypatch.setenv('NULLION_BROWSER_HEADLESS','true')
    monkeypatch.setenv('NULLION_BROWSER_BLOCK_PRIVATE','false')
    class Site(BaseHTTPRequestHandler):
        def do_GET(self):
            self.send_response(200);self.send_header('Content-Type','text/html; charset=utf-8');self.end_headers()
            self.wfile.write(b'<html><main><h1>Current availability</h1><p>Opening time: 19:30.</p></main></html>')
        def log_message(self,*args):pass
    server=ThreadingHTTPServer(('127.0.0.1',0),Site)
    threading.Thread(target=server.serve_forever,daemon=True).start()
    try:yield f'http://localhost:{server.server_port}'
    finally:server.shutdown();server.server_close()




def test_telegram_research_delivery_keeps_citations_without_a_gap_section(tmp_path, monkeypatch):
    from nullion.request_outcomes import _answer_research_urls
    from nullion.research_presentation import ResearchItem, ResearchItemField, render_research_items
    from nullion.telegram_app import _deliver_reply

    monkeypatch.setenv('NULLION_DATA_DIR', str(tmp_path))
    sent = []

    class Message:
        chat = SimpleNamespace(id=100)
        message_id = 1

        async def reply_text(self, text, **kwargs):
            sent.append((text, kwargs))
            return SimpleNamespace(message_id=2)

    direct_url = 'https://museum.example/event(open'
    common_gap = ResearchItemField('Video oficial', 'source_link', None)
    first = ResearchItem('Exposición [A]', direct_url,
                         (ResearchItemField('Entradas', 'source_link', direct_url), common_gap),
                         'Abierto el sábado')
    second = ResearchItem('Exposición B', 'https://museum.example/b',
                          (ResearchItemField('Precio', 'fact', None), common_gap), 'Domingo')
    other = ('https://museum.example/c', 'https://press.example/c')
    visible = render_research_items((first, second, *(ResearchItem('展覧会', url, (), '') for url in other)))
    assert _answer_research_urls(visible) == {direct_url, second.source_url, *other}

    asyncio.run(_deliver_reply(Message(), visible, principal_id='telegram:100'))

    (body, options), = sent
    assert options['parse_mode'] == 'HTML'
    assert '<b>Exposición [A]</b>' in body
    # Independent records sharing a label cannot be merged by display text.
    assert body.count('<b>展覧会</b>') == len(other)
    assert all(body.count(f'href="{url}"') == 1 for url in other)
    assert '<a href="https://museum.example/event(open">Entradas</a>' in body
    assert all(label not in body for label in ('Video oficial', 'Precio', 'Still to confirm'))
    assert 'Could not verify' not in body


def test_telegram_delivery_preserves_code_literals_through_real_adapter(tmp_path,monkeypatch):
    from nullion.telegram_app import _deliver_reply
    monkeypatch.setenv('NULLION_DATA_DIR',str(tmp_path))
    wire=[]
    class Message:
        chat=SimpleNamespace(id=100);message_id=1
        async def reply_text(self,text,**kwargs):
            wire.append((text,kwargs));return SimpleNamespace(message_id=2)
    code='<b>literal</b>\n| A | B | | --- | --- | | 1 | 2 |'
    asyncio.run(_deliver_reply(Message(),'**結果**\n```html\n'+code+'\n```',principal_id='telegram:100'))
    assert len(wire)==1
    assert '&lt;b&gt;literal&lt;/b&gt;' in wire[0][0]
    assert '| A | B | | --- | --- | | 1 | 2 |' in wire[0][0]
    assert wire[0][1]['parse_mode']=='HTML'
    receipt=json.loads((tmp_path/'delivery_receipts.jsonl').read_text().splitlines()[-1])
    assert receipt['status']=='succeeded'


def test_long_telegram_code_preserves_literal_content_in_every_delivered_chunk(tmp_path,monkeypatch):
    import html
    from nullion.telegram_app import _deliver_reply
    monkeypatch.setenv('NULLION_DATA_DIR',str(tmp_path))
    wire=[]
    class Message:
        chat=SimpleNamespace(id=100);message_id=1
        async def reply_text(self,text,**kwargs):
            assert len(text)<=4000
            wire.append((text,kwargs));return SimpleNamespace(message_id=len(wire)+1)
    code='\n'.join(f'    <b>literal-{i:04d}</b>' for i in range(350))
    asyncio.run(_deliver_reply(Message(),'```html\n'+code+'\n```',principal_id='telegram:100'))
    assert len(wire)>1
    for text,kwargs in wire:
        assert kwargs.get('parse_mode')=='HTML'
        assert '<pre><code' in text and '</code></pre>' in text
    delivered='\n'.join(html.unescape(text) for text,_ in wire)
    for i in range(350): assert f'    <b>literal-{i:04d}</b>' in delivered


@pytest.mark.parametrize('editable', [True, False])
def test_completed_telegram_reply_skips_preview_and_has_a_real_delivery_receipt(tmp_path, monkeypatch, editable):
    from nullion.telegram_app import _deliver_reply, ChatStreamingMode
    monkeypatch.setenv('NULLION_DATA_DIR', str(tmp_path))
    wire=[]
    class Message:
        chat=SimpleNamespace(id=100); message_id=1
        async def reply_text(self, text, **kwargs):
            wire.append(('send', text))
            sent=SimpleNamespace(message_id=len(wire)+100)
            if editable:
                sent.edit_text=self.edit_text
            return sent
        async def edit_text(self, text, **kwargs):
            wire.append(('edit', text))
    reply='This is a complete readable report. ' * 12
    asyncio.run(_deliver_reply(Message(), reply, principal_id='telegram:100',
                              streaming_mode=ChatStreamingMode.MESSAGE_EDITS, request_id='streamed-final'))
    assert wire == [('send', reply.strip())], 'Completed text must not be replayed as synthetic deltas'
    receipts=[json.loads(line) for line in (tmp_path/'delivery_receipts.jsonl').read_text().splitlines()]
    assert len(receipts)==1 and receipts[0]['status']=='succeeded'
    assert receipts[0]['message_id']==str(101 if editable else len(wire)+100)
    assert receipts[0]['request_id']=='streamed-final'


def test_manual_cron_foreground_and_background_share_one_telegram_card(tmp_path, monkeypatch):
    from nullion.cron_delivery import CronRunDeliveryCallbacks, start_manual_cron_background_delivery
    from nullion.crons import CronJob
    from nullion.runtime import bootstrap_persistent_runtime
    from nullion import telegram_transport
    from nullion.telegram_app import _send_or_edit_telegram_task_status_message, remove_telegram_status_message
    runtime=bootstrap_persistent_runtime(tmp_path/'cron.db')
    messages,texts,locks={},{},{};network=[];sending=threading.Event();release=threading.Event();finished=threading.Event()
    class Bot:
        async def send_message(self,chat,text,**kw):
            network.append(('send',text));sending.set();await asyncio.sleep(.1)
            return SimpleNamespace(message_id=12)
        async def edit_message_text(self,**kw):
            network.append(('edit',kw['message_id'],kw['text']))
    async def deliver(group,text):
        return await _send_or_edit_telegram_task_status_message(Bot(),messages,chat_id='another-user',group_id=group,text=text,
            runtime=runtime,bot_token='unused',status_texts=texts,status_locks=locks)
    async def close(token,chat,message,text):
        network.append(('delete',message,text)) if not text else None
        return True
    monkeypatch.setattr(telegram_transport,'close_telegram_card',close)
    def status(group,text,terminal):
        result=asyncio.run(deliver(group,text) if text else remove_telegram_status_message('unused',messages,chat_id='another-user',
            group_id=group,status_texts=texts,status_locks=locks))
        if terminal:finished.set()
        return result
    callbacks=CronRunDeliveryCallbacks(effective_channel=lambda j:'telegram',delivery_target=lambda j,c:'another-user',
        run_agent_turn=lambda j,c,**kw: (release.wait(2) and {'text':'Result delivered','artifacts':[]}),
        record_event=lambda kind,job,channel,target,conv,**kw: runtime.store.add_conversation_event({'event_type':kind,'conversation_id':conv,'cron_id':job.id,**kw}),
        block_reason=lambda *args:None,save_web_delivery=lambda *args:False,
        send_platform_delivery=lambda *args:True)
    receipt=start_manual_cron_background_delivery(CronJob(id='one-job',name='別の確認',schedule='0 * * * *',task='調べて',delivery_channel='telegram',delivery_target='another-user'),
        label='Manual scheduled task run',callbacks=callbacks,origin_conversation_id='telegram:another-user',
        status_update_callback=status, initial_status_timeout_seconds=.01, status_update_interval_seconds=0,background_start_grace_seconds=0)
    assert sending.wait(1)
    asyncio.run(deliver(receipt['task_group_id'],receipt['progress_status_text']))
    release.set();assert finished.wait(3)
    assert sum(row[0]=='send' for row in network)==1,network
    assert network[-1]==('delete','12',''),network
    events=runtime.store.list_conversation_events('telegram:another-user')
    assert sum(e.get('event_type')=='cron.delivery.started' for e in events)==1,events


def test_plain_chat_with_browser_installed_stays_on_fast_path(tmp_path, monkeypatch):
    from fastapi.testclient import TestClient
    from nullion import web_app
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.plugins.browser_plugin import register_browser_tools, browser_use_worker
    from nullion.plugins.browser_plugin.browser_policy import BrowserPolicy
    from nullion.runtime import bootstrap_persistent_runtime
    from nullion.tools import ToolRegistry

    monkeypatch.setenv('NULLION_TASK_PLANNER_FEED_MODE', 'off')
    monkeypatch.setattr('nullion.plugins.browser_plugin.browser_use_adapter.browser_use_available', lambda: True)
    monkeypatch.setattr('nullion.plugins.browser_plugin.browser_use_adapter.browser_use_python', lambda: '/worker/python')
    browser_calls = []

    def slow_external_browser(*args, **kwargs):
        browser_calls.append(args)
        time.sleep(1)
        return {'result_kind': 'source_observations', 'report_status': 'blocked'}

    monkeypatch.setattr(browser_use_worker, 'run_isolated_browser_task', slow_external_browser)

    class Model:
        calls = 0

        def create(self, **kwargs):
            protocol_reply = workflow_provider_reply(kwargs, completion=True)
            if protocol_reply is not None: return protocol_reply
            self.calls += 1
            return {'stop_reason': 'end_turn', 'content': [{'type': 'text', 'text': 'Hello.'}]}

    runtime = bootstrap_persistent_runtime(tmp_path / 'plain.db')
    model = Model()
    runtime.model_client = model
    registry = ToolRegistry()
    register_browser_tools(registry, policy=BrowserPolicy(), model_client_getter=lambda: model)
    app = web_app.create_app(runtime, orchestrator=AgentOrchestrator(model_client=model), registry=registry)
    elapsed = []
    with TestClient(app) as client:
        for index, prompt in enumerate(('Hello', 'こんにちは', 'Hola', 'Bonjour', 'Hallo')):
            before = time.perf_counter()
            response = client.post('/api/chat', json={'text': prompt, 'conversation_id': f'web:plain-{index}'})
            elapsed.append(time.perf_counter() - before)
            assert response.status_code == 200, response.text
            assert response.json()['text'] == 'Hello.'
            assert response.json()['artifacts'] == []
            events = runtime.store.list_conversation_events(f'web:plain-{index}')
            turn = next(e for e in reversed(events) if e.get('event_type') == 'conversation.chat_turn')
            assert turn['tool_results'] == []
    assert browser_calls == []
    assert model.calls == len(elapsed)
    assert sum(elapsed) / len(elapsed) < .5, elapsed
    assert max(elapsed) < 1, elapsed
