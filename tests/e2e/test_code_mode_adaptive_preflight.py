"""Real chat/VM/native preflight and submitted form; provider/worker IO scripted."""
import asyncio
import json
import os
import sys
import threading
import time
from types import SimpleNamespace
from http.server import BaseHTTPRequestHandler,ThreadingHTTPServer
from urllib.parse import parse_qs,urlsplit

import pytest

pytestmark=pytest.mark.skipif(os.environ.get('NULLION_RUN_E2E')!='1',reason='Docker E2E')


@pytest.mark.parametrize('surface',['web','telegram'])
@pytest.mark.parametrize('initial_open',[False,True])
def test_explicit_interaction_submits_form_after_preflight_in_one_program(tmp_path,monkeypatch,record_property,initial_open,surface):
    from fastapi.testclient import TestClient
    from playwright.sync_api import sync_playwright
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.plugins.browser_plugin import register_browser_tools,browser_use_adapter,browser_use_worker
    from nullion.plugins.browser_plugin.browser_policy import BrowserPolicy
    from nullion.preferences import save_preferences
    from nullion.tools import ToolRegistry
    from nullion.web_app import create_app
    from tests.e2e.test_quoted_reply_review_and_cleanup import isolate,text,call
    from tests.workflow_provider_protocol import workflow_provider_reply
    runtime=isolate(tmp_path,monkeypatch)
    save_preferences({'outbound_request_mode':'allow_all'})
    for k,v in {'NULLION_CODE_MODE':'on','NULLION_BROWSER_BACKEND':'playwright',
            'NULLION_BROWSER_HEADLESS':'true','NULLION_BROWSER_BLOCK_PRIVATE':'false'}.items():
        monkeypatch.setenv(k,v)
    submitted=[];workers=[]
    observe_status = surface == 'telegram' and not initial_open
    step_one_visible = threading.Event()
    step_two_visible = threading.Event()
    class Source(BaseHTTPRequestHandler):
        def do_GET(self):
            query=parse_qs(urlsplit(self.path).query)
            content=('<form action="/search"><label>Origin<input name="origin"></label>'
                '<label>Destination<input name="destination"></label><label>Date<input name="date"></label>'
                '<button>Search</button></form>')
            if urlsplit(self.path).path=='/search':
                submitted.append(query)
                content='<main>Flight 37, EWR to LAX, 2031-04-08, 18:00, $173.</main>'
            self.send_response(200);self.send_header('Content-Type','text/html');self.end_headers()
            self.wfile.write(('<html><body>'+content+'</body></html>').encode())
        def log_message(self,*args):pass
    site=ThreadingHTTPServer(('127.0.0.1',0),Source)
    threading.Thread(target=site.serve_forever,daemon=True).start()
    url=f'http://localhost:{site.server_port}/'
    # The external worker boundary is scripted; the browser actually fills and
    # submits a form. Ingress, scope, preflight, VM and durable receipts stay real.
    def worker(task,**kwargs):
        workers.append(task)
        assert task.prior_source_steps[-1]['status']=='completed'
        assert task.prior_source_steps[-1]['output']['completed_pages']==1
        assert task.request_time_context['accepted_local_date']
        if observe_status and len(workers) == 1:
            progress = kwargs['progress_callback']
            for step, published in ((1, step_one_visible), (2, step_two_visible)):
                progress({'pages_checked': 1, 'findings_found': 0,
                    'activity_phase': 'planning_browser_step', 'browser_step': step})
                assert published.wait(6), f'Browser step {step} never reached Telegram'
        with sync_playwright() as p:
            browser=p.chromium.launch(headless=True,args=['--no-sandbox'])
            try:
                page=browser.new_page();page.goto(task.url)
                page.locator('[name=origin]').fill('EWR')
                page.locator('[name=destination]').fill('LAX')
                page.locator('[name=date]').fill('2031-04-08')
                page.get_by_role('button',name='Search',exact=True).click()
                finding=page.locator('main').inner_text();result_url=page.url
            finally:browser.close()
        return {'result_kind':'source_observations','report_status':'completed','goal_status':'answered',
            'observations':[{'label':'Flight','value':finding,'quote':finding,'source_url':result_url}],
            'page_url':result_url,'artifact_paths':[],
            'browser_tab_cleanup':{'verified':True,'closed_count':1}}
    monkeypatch.setattr(browser_use_adapter,'browser_use_python',lambda:sys.executable)
    monkeypatch.setattr(browser_use_worker,'run_isolated_browser_task',worker)
    class Model:
        phase=0
        def create(self,**kwargs):
            protocol=workflow_provider_reply(kwargs,completion=True)
            if protocol is not None:return protocol
            if not kwargs.get('tools'):return text('{}')
            self.phase+=1
            if self.phase==1:return call('request_tool_scope',{'capabilities':['web'],
                'tool_names':['browser_open','browser_run_task'] if initial_open else ['browser_run_task'],
                'required_tool_names':['browser_open','browser_run_task'] if initial_open else ['browser_run_task']})
            if self.phase==2:return call('code_mode',{'tool_names':['browser_open','browser_run_task'] if initial_open else ['browser_run_task'],'code':
                ("call_tool('browser_open', {})\n" if initial_open else '')+
                "read=call_tool('browser_run_task', "+repr({'url':url,'task':'Read the route and date fields',
                    'ready_selector':'form input[name=date]'})+")\n"
                "assert read['status']=='completed' and read['output']['strategy']['kind']=='native_read_preflight'\n"
                "r=call_tool('browser_run_task', "+repr({'url':url,'task':'EWR → LAX, 2031-04-08, 18:00',
                    'execution_kind':'adaptive_interaction','interaction_reason':'Submit the observed route and date controls'})+")\nr['output']"})
            assert self.phase==3,'No extra primary call or program needed for the handoff'
            assert '$173' in json.dumps(kwargs['messages']),kwargs['messages'][-1]
            return text('Flight 37, 2031-04-08 at 18:00, $173. '+url+'search')
    model=Model();registry=ToolRegistry()
    register_browser_tools(registry,policy=BrowserPolicy(),model_client_getter=lambda:model)
    samples=[];message_number=[17000]
    if surface=='telegram':
        from nullion.config import load_settings
        from nullion.telegram_app import ChatOperatorService
        settings=load_settings(env={'NULLION_TELEGRAM_BOT_TOKEN':'123456:abcdefghijklmnopqrstuvwxyz',
            'NULLION_TELEGRAM_OPERATOR_CHAT_ID':'123','NULLION_TELEGRAM_CHAT_ENABLED':'true'})
        service=ChatOperatorService(runtime=runtime,settings=settings,bot_token=settings.telegram.bot_token,
            operator_chat_id='123',model_client=model,agent_orchestrator=AgentOrchestrator(model_client=model))
    try:
        with TestClient(create_app(runtime,AgentOrchestrator(model_client=model),registry)) as client:
            for n,prompt in enumerate(['検索フォームを送信して','Envía el formulario','أرسل نموذج البحث']):
                model.phase=0;cid=f'web:preflight-form-{n}' if surface=='web' else 'telegram:123'
                started=time.monotonic()
                if surface=='web':
                    response=client.post('/api/chat',json={'text':prompt+' '+url,'conversation_id':cid})
                    assert response.status_code==200,response.text
                    visible=response.json()['text']
                else:
                    message_number[0]+=2;sent=[]
                    class Message:
                        text=prompt+' '+url;message_id=message_number[0];reply_to_message=None
                        chat=SimpleNamespace(id=123,send_action=lambda **kw:asyncio.sleep(0))
                        async def reply_text(self,value,**kw):
                            def record(value):
                                sent.append(value)
                                if 'Planning browser step 1' in value and '1 page checked' in value:
                                    step_one_visible.set()
                                if 'Planning browser step 2' in value and '1 page checked' in value:
                                    step_two_visible.set()
                            async def edit_text(value, **kwargs):
                                record(value)
                            record(value)
                            return SimpleNamespace(message_id=message_number[0]+100, edit_text=edit_text,
                                delete=lambda: asyncio.sleep(0))
                    async def send_case():
                        if n:
                            reset = Message()
                            reset.text, reset.message_id = '/new', message_number[0] - 1
                            await service.on_message(SimpleNamespace(update_id=reset.message_id, message=reset),
                                                     SimpleNamespace(bot=None))
                        await service.on_message(SimpleNamespace(update_id=message_number[0], message=Message()),
                                                 SimpleNamespace(bot=None))
                    asyncio.run(send_case())
                    assert sent
                    visible=sent[-1]
                samples.append(time.monotonic()-started)
                assert '$173' in visible,{'reply':visible,'workers':len(workers),'submissions':submitted,
                    'turns':[r for r in runtime.store.list_conversation_events(cid) if r.get('event_type')=='conversation.chat_turn']}
                turn=runtime.store.list_recent_conversation_events(cid,event_type='conversation.chat_turn')[-1]
                results=turn['tool_results']
                native=[r for r in results if r['tool_name']=='browser_run_task']
                assert len(native)==2 and all(r['status']=='completed' for r in native)
                assert native[0]['output']['strategy']['adaptive_browser_started'] is False
                assert native[0]['output']['pages'][0]['status'] == 'completed'
                assert native[1]['response_requirements']['_native_preflight']['adaptive_browser_started'] is True
                assert native[1]['output']['goal_status']=='answered'
                assert all(r['status']=='completed' for r in results),results
                assert not any(r['tool_name'] in {'browser_navigate','browser_extract_text','browser_read_pages'} for r in results),results
                program, = [r for r in results if r['tool_name']=='code_mode']
                preflight, = [step for step in program['output']['operations']
                              if step['tool_name'] == 'browser_run_task' and 'native_step' in step]
                assert preflight['operation_kind'] == 'read'
                assert preflight['interaction_performed'] is False
                performed, = [step for step in program['output']['operations']
                               if step['tool_name'] == 'browser_run_task' and step.get('worker_tab_closed')]
                assert performed['invocation_id'] == native[1]['invocation_id']
                assert model.phase==3
        assert len(workers)==len(submitted)==3
        assert all(q=={'origin':['EWR'],'destination':['LAX'],'date':['2031-04-08']} for q in submitted)
        assert sum(samples)/len(samples)<10 and max(samples)<15,samples
        record_property('preflight_form_mean_seconds',sum(samples)/len(samples))
    finally:
        registry.run_cleanup_hooks();site.shutdown();site.server_close()


@pytest.mark.parametrize('landmark', ['販売中の一覧', 'Disponibles ahora', 'الخيارات المتاحة'])
def test_public_listing_readiness_opens_the_observed_detail_without_a_worker(tmp_path, monkeypatch, record_property, landmark):
    from fastapi.testclient import TestClient
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.plugins.browser_plugin import register_browser_tools, browser_use_adapter, browser_use_worker
    from nullion.plugins.browser_plugin.browser_policy import BrowserPolicy
    from nullion.preferences import save_preferences
    from nullion.tools import ToolRegistry
    from nullion.web_app import create_app
    from tests.e2e.test_quoted_reply_review_and_cleanup import isolate, text, call
    from tests.workflow_provider_protocol import workflow_provider_reply

    runtime = isolate(tmp_path, monkeypatch)
    save_preferences({'outbound_request_mode': 'allow_all'})
    for key, value in {'NULLION_CODE_MODE': 'off', 'NULLION_BROWSER_BACKEND': 'playwright',
                       'NULLION_BROWSER_HEADLESS': 'true', 'NULLION_BROWSER_BLOCK_PRIVATE': 'false'}.items():
        monkeypatch.setenv(key, value)
    reads = []
    workers = []
    quote = '37 EUR · 4.7 / 5'

    class Catalog(BaseHTTPRequestHandler):
        def do_GET(self):
            reads.append(self.path)
            contents = f'<main>{quote}</main>' if self.path == '/detail' else (
                f'<title>{landmark} · catálogo local de opciones disponibles</title><main id="offers"></main>'
                '<script>setTimeout(() => {document.getElementById("offers").innerHTML = '
                + json.dumps(f'<h1>{landmark} · catálogo local de opciones disponibles</h1>'
                             '<h2><a href="/detail">商品 A</a></h2>') + '}, 100)</script>')
            self.send_response(200)
            self.send_header('Content-Type', 'text/html; charset=utf-8')
            self.end_headers()
            self.wfile.write(contents.encode())

        def log_message(self, *_args):
            pass

    def unexpected_worker(*_args, **_kwargs):
        workers.append(True)
        raise AssertionError('Reading a public listing never needs an adaptive worker')

    site = ThreadingHTTPServer(('127.0.0.1', 0), Catalog)
    threading.Thread(target=site.serve_forever, daemon=True).start()
    root = f'http://localhost:{site.server_port}'
    url = root + '/catalog'
    detail = root + '/detail'
    monkeypatch.setattr(browser_use_adapter, 'browser_use_python', lambda: sys.executable)
    monkeypatch.setattr(browser_use_worker, 'run_isolated_browser_task', unexpected_worker)

    class Model:
        phase = 0

        def create(self, **kwargs):
            if protocol := workflow_provider_reply(kwargs, completion=True):
                return protocol
            self.phase += 1
            if self.phase == 1:
                return call('request_tool_scope', {'capabilities': ['web'],
                    'tool_names': ['browser_run_task', 'browser_read_pages'], 'required_tool_names': ['browser_run_task']})
            if self.phase == 2:
                return call('browser_run_task', {'task': landmark, 'url': url, 'ready_text': landmark})
            if self.phase == 3:
                assert detail in str(kwargs['messages'])
                return call('browser_read_pages', {'pages': [{'url': detail, 'read_kind': 'text'}]})
            assert self.phase == 4 and quote in str(kwargs['messages'])
            return text(quote)

    model = Model()
    registry = ToolRegistry()
    register_browser_tools(registry, policy=BrowserPolicy(), model_client_getter=lambda: model)
    conversation_id = 'web:listing-readiness'
    try:
        with TestClient(create_app(runtime, AgentOrchestrator(model_client=model), registry)) as client:
            started = time.monotonic()
            response = client.post('/api/chat', json={'text': f'{landmark} {url}', 'conversation_id': conversation_id})
            elapsed = time.monotonic() - started
            assert response.status_code == 200 and quote in response.json()['text'], response.text
            assert elapsed < 8, elapsed
            record_property('listing_readiness_seconds', elapsed)
        turn = runtime.store.list_recent_conversation_events(conversation_id, event_type='conversation.chat_turn')[-1]
        by_name = {row['tool_name']: row for row in turn['tool_results']}
        first = by_name['browser_run_task']['output']
        assert first['strategy']['adaptive_browser_started'] is False
        assert all('observed_text' not in page for page in first['documents'])
        assert by_name['browser_read_pages']['status'] == 'completed'
        assert [path for path in reads if path != '/favicon.ico'] == ['/catalog', '/detail'] and not workers
    finally:
        registry.run_cleanup_hooks()
        site.shutdown()
        site.server_close()


@pytest.mark.parametrize("vm,blank", [(False, False), (True, False), (True, True), (False, True)])
def test_source_modes_match_dispatch_in_chat(tmp_path, monkeypatch, vm, blank):
    from fastapi.testclient import TestClient
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.plugins.browser_plugin import register_browser_tools
    from nullion.plugins.browser_plugin.browser_policy import BrowserPolicy
    from nullion.preferences import save_preferences
    from nullion.tools import ToolRegistry
    from nullion.web_app import create_app
    from tests.e2e.test_quoted_reply_review_and_cleanup import isolate, call, text
    from tests.workflow_provider_protocol import workflow_provider_reply

    runtime = isolate(tmp_path, monkeypatch)
    save_preferences({'outbound_request_mode': 'allow_all'})
    monkeypatch.setenv('NULLION_CODE_MODE', 'on' if vm else 'off')
    monkeypatch.setenv('NULLION_BROWSER_BACKEND', 'playwright')
    monkeypatch.setenv('NULLION_BROWSER_HEADLESS', 'true')
    monkeypatch.setenv('NULLION_BROWSER_BLOCK_PRIVATE', 'false')
    accesses = []

    class Source(BaseHTTPRequestHandler):
        def do_GET(self):
            accesses.append(self.path)
            body = ('<html><body><main></main><script>setTimeout(() => '
                    'document.querySelector("main").innerHTML="<p>Horario: 18:25</p>", 320)'
                    '</script></body></html>').encode()
            self.send_response(200)
            self.send_header("Content-Type", "text/html")
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, *args):
            pass

    site = ThreadingHTTPServer(('127.0.0.1', 0), Source)
    threading.Thread(target=site.serve_forever, daemon=True).start()
    url = f"http://127.0.0.1:{site.server_port}/"
    task = {'url': url, 'task': 'Horario', 'execution_kind': 'read'}

    class Model:
        phase = 0

        def create(self, **kwargs):
            if (protocol := workflow_provider_reply(kwargs, completion=True)) is not None:
                return protocol
            if not kwargs.get('tools'):
                return text('{}')
            self.phase += 1
            if blank and self.phase == 1:
                return call('request_tool_scope', {'capabilities': ['web'],
                    'tool_names': ['browser_read_pages', 'browser_navigate'],
                    'required_tool_names': ['browser_read_pages', 'browser_navigate']})
            if blank and not vm and self.phase <= 11:
                # Replay the production sequence of eight separate decisions.
                # Opening a page must release only the stale read signature.
                if self.phase == 10:
                    return call('browser_navigate', {'url': url})
                step = call('browser_read_pages', {'pages': [{'read_kind': 'text'}]})
                step['content'][0]['id'] = 'read-' + str(self.phase)
                return step
            if blank and self.phase == 2:
                # A single program can handle three failures before returning
                # to the model. Exercise the last safe fallback in this program.
                return call('code_mode', {'tool_names': ['browser_read_pages', 'browser_navigate'], 'code':
                    "args = {'pages': [{'read_kind': 'text'}]}\n"
                    "for i in range(3):\n"
                    "    result = call_tool('browser_read_pages', args, on_error='return')\n"
                    f"call_tool('browser_navigate', {{'url':{url!r}}})\n"
                    "call_tool('browser_read_pages', args)['output']['documents'][0]['text']"})
            if self.phase == 1:
                return call('request_tool_scope', {'capabilities': ['web'], 'tool_names': ['browser_run_task'],
                    'required_tool_names': ['browser_run_task'], 'public_source_scope': 'supplied_only'})
            if self.phase == 2:
                tools = {row['name']: row for row in kwargs['tools']}
                if vm:
                    assert 'adaptive_interaction' not in tools['code_mode']['description']
                    return call('code_mode', {'tool_names': ['browser_run_task'], 'code':
                        "spec = describe_tool('browser_run_task')\n"
                        "assert spec['input_schema']['properties']['execution_kind']['enum'] == ['read']\n"
                        f"call_tool('browser_run_task', {task!r})['output']['documents'][0]['text']"})
                assert tools['browser_run_task']['input_schema']['properties']['execution_kind']['enum'] == ['read']
                return call('browser_run_task', task)
            assert '18:25' in str(kwargs['messages'])
            return text(f"Horario: 18:25. [Fuente]({url})")

    registry = ToolRegistry()
    register_browser_tools(registry, policy=BrowserPolicy(), model_client_getter=lambda: pytest.fail("worker"))
    cid = 'web:scoped-reader'
    try:
        with TestClient(create_app(runtime, AgentOrchestrator(model_client=Model()), registry)) as client:
            response = client.post('/api/chat', json={'text': 'Solo el horario de esta página ' + url,
                                                       'conversation_id': cid})
        assert response.status_code == 200
        assert '18:25' in response.json()['text'], response.json()['text']
        turn, = [row for row in runtime.store.list_conversation_events(cid)
                 if row['event_type'] == 'conversation.chat_turn']
        scope, = [r for r in turn['tool_results'] if r['tool_name'] == 'request_tool_scope']
        if blank:
            pages = [r for r in turn['tool_results'] if r['tool_name'] == 'browser_read_pages']
            misses = [r for r in pages if r['output'].get('reason') == 'source_not_ready']
            assert len(misses) == 2
            assert len(pages) == (4 if vm else 9)
            assert all(r['output'].get('reason') == 'repeated_read_skipped' for r in pages[2:-1])
            assert pages[-1]['status'] == 'completed' and pages[-1]['output']['completed_pages'] == 1
            assert accesses.count('/') == 1
            return
        assert scope['output']['public_source_scope'] == 'supplied_only'
        read, = [r for r in turn['tool_results'] if r['tool_name'] == 'browser_run_task']
        assert read['status'] == 'completed' and read['output']['completed_pages'] == 1
        assert not read['output']['strategy']['adaptive_browser_started']
        assert accesses.count('/') == 1
    finally:
        registry.run_cleanup_hooks()
        site.shutdown()
        site.server_close()
