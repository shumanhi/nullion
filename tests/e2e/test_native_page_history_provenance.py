"""Native browser reads retain source proof through real API/SQLite history."""
import json
import os
import threading
import time
from http.server import BaseHTTPRequestHandler,ThreadingHTTPServer
import pytest

pytestmark=pytest.mark.skipif(os.environ.get('NULLION_RUN_E2E')!='1',reason='Docker E2E')


@pytest.mark.parametrize('read_kind',['text','detail','code_text'])
def test_large_native_page_read_retains_facts_without_research_replay(tmp_path,monkeypatch,record_property,read_kind):
    from fastapi.testclient import TestClient
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.web_app import create_app
    from nullion.tools import ToolRegistry
    from nullion.plugins.browser_plugin import register_browser_tools
    from nullion.preferences import save_preferences
    from tests.e2e.test_quoted_reply_review_and_cleanup import isolate,text,call
    from tests.workflow_provider_protocol import workflow_provider_reply
    from tests.e2e.live_public_followup_assertions import assert_public_followup_outcome
    from nullion.startup_maintenance import _compact_tool_output
    runtime=isolate(tmp_path,monkeypatch);save_preferences({'outbound_request_mode':'allow_all'})
    monkeypatch.setenv('NULLION_BROWSER_BACKEND','playwright');monkeypatch.setenv('NULLION_BROWSER_HEADLESS','true')
    monkeypatch.setenv('NULLION_BROWSER_BLOCK_PRIVATE','false')
    monkeypatch.setenv('NULLION_CODE_MODE','read_only' if read_kind=='code_text' else 'off')
    hits=[];target='/product/37?variant=blue&opaque='+'A37'*60
    heading='照明 37 / Lámpara 37 — 988'
    paths=[target,target+'&page=2',target+'&page=3'] if read_kind=='detail' else ['/listing']
    late_fact='2026年11月29日 14:00'
    class Site(BaseHTTPRequestHandler):
        def do_GET(self):
            if self.path in paths:hits.append(self.path)
            self.send_response(200);self.send_header('Content-Type','text/html; charset=utf-8');self.end_headers()
            links=''.join(f'<a href="/item/{i}?opaque={"Q"*120}">Item {i}</a>' for i in range(199))
            text_content = '案内 ' * 1000 + late_fact if read_kind == 'code_text' else 'evidence ' * 7000
            self.wfile.write(('<main><h1>'+heading+'</h1><a href="'+target+'">照明 37 / Lámpara 37</a>'+links+'<p>'+text_content+'</p></main>').encode())
        def log_message(self,*args):pass
    site=ThreadingHTTPServer(('127.0.0.1',0),Site);threading.Thread(target=site.serve_forever,daemon=True).start()
    base=f'http://localhost:{site.server_port}';url=base+target
    class Model:
        phase=0
        def create(self,**kw):
            protocol=workflow_provider_reply(kw,completion=True)
            if protocol is not None:return protocol
            if not kw.get('tools'):return text('{}')
            self.phase+=1
            if self.phase==1:
                outcomes = ([{'id':'selected','description':'確認した記録'},
                              {'id':'source','description':'出典','kind':'source_link'}] if read_kind!='text' else [])
                if read_kind=='code_text':
                    outcomes.append({'id':'accessibility','description':'会場のアクセシビリティの記載の有無'})
                return call('request_tool_scope',{'capabilities':['web'],
                    'tool_names':['browser_read_pages'],'required_tool_names':['browser_read_pages'],
                    'required_outcomes':outcomes})
            if self.phase==2:
                if read_kind=='code_text':
                    args={'pages':[{'url':base+'/listing','read_kind':'text','max_text_chars':8000}]}
                    return call('code_mode', {'tool_names':['browser_read_pages'],
                        'code': f"read = call_tool('browser_read_pages', {args!r})\nread"})
                options={'max_text_chars':50000} if read_kind=='text' else {'expected_heading':heading}
                return call('browser_read_pages',{'pages':[{'url':base+path,'read_kind':read_kind,**options}
                    for path in paths]})
            assert self.phase==3,'Native page history triggered another research/model round'
            if read_kind=='code_text':
                payload = next(json.JSONDecoder().raw_decode(block['content'][0]['text'])[0]
                    for message in reversed(kw['messages']) for block in message.get('content', [])
                    if isinstance(block, dict) and block.get('tool_use_id')=='code_mode-id')
                read = payload['output']['value']
                document = read['output']['documents'][0]
                assert late_fact in document['text'] and document['truncated'] is False
                assert document['history_projection']['text_truncated'] is False
                return call('present_research_answer', {
                    'answer':late_fact+'\n会場のアクセシビリティは掲載されていません。\n'+base+'/listing',
                    'outcome_updates':[{'id':'selected','status':'verified','evidence':[{
                        'invocation_id':read['invocation_id'],'json_pointer':'/documents/0/text',
                        'value':late_fact,'text_match':'unique_substring'}]},
                        {'id':'accessibility','status':'verified','evidence':[
                            {'invocation_id':read['invocation_id'],'json_pointer':'/documents/0/url',
                             'value':document['url']},
                            {'invocation_id':read['invocation_id'],'json_pointer':'/documents/0/truncated',
                             'value':False}]}]})
            if read_kind=='detail':
                blocks = [block for message in kw['messages'] for block in message.get('content', [])]
                packet = next(block['text'] for block in blocks
                    if block.get('text', '').startswith('Retained native document evidence'))
                assert all(block.get('type') != 'tool_result' for block in blocks)
                records = [record for view in json.loads(packet.splitlines()[-2])
                           for record in view.get('detail_records', ())]
                assert [record['source_url'] for record in records] == [base + path for path in paths]
                assert all(record['fields']['title']['value'] == heading for record in records)
                selected = records[0]
                citation = selected['opened_source_evidence_ref']
                return call('present_research_answer', {'answer': f'{heading}\n[[{citation}]]', 'outcome_updates': [
                    {'id': 'selected', 'status': 'verified',
                     'evidence': [{'evidence_ref': selected['fields']['title']['evidence_ref']}]},
                    {'id': 'source', 'status': 'verified', 'evidence': [{'evidence_ref': citation}]},
                ]})
            return text('照明 37 / Lámpara 37 — 988\n'+url)
    model=Model();registry=ToolRegistry();register_browser_tools(registry,model_client_getter=lambda:model)
    samples=[]
    try:
        with TestClient(create_app(runtime,AgentOrchestrator(model_client=model),registry)) as client:
            prompts = (['開催日と会場のアクセシビリティの記載を確認し、出典を教えてください。',
                        'Confirma la fecha, si la página indica accesibilidad y el enlace.']
                       if read_kind=='code_text' else ['価格とリンクを確認してください。','Confirma el precio y el enlace.'])
            for index,prompt in enumerate(prompts):
                model.phase=0;cid=f'web:history-provenance:{index}';started=time.perf_counter()
                response=client.post('/api/chat',json={'text':prompt,'conversation_id':cid})
                samples.append(time.perf_counter()-started)
                assert response.status_code==200,response.text
                turn=runtime.store.list_recent_conversation_events(cid,event_type='conversation.chat_turn')[-1]
                proof=assert_public_followup_outcome(response=response.json(),turns=[turn],reviews=[])
                expected_source = base+'/listing' if read_kind=='code_text' else url
                assert any(row['url']==expected_source for row in proof['observed_sources'])
                reads=[r for r in turn['tool_results'] if r['tool_name']=='browser_read_pages']
                assert len(reads)==1 and len(hits)==len(paths)*(index+1) and model.phase==3
                out=reads[0]['output'];assert out['history_projection']['complete'] is False,out
                if read_kind!='detail':
                    doc=out['documents'][0]
                    assert '988' in doc['text'] and doc['links'][0]['url']==url
                    assert doc['history_projection']['omitted_link_count']>0
                    if read_kind=='code_text':
                        assert late_fact in response.json()['text']
                        assert '会場のアクセシビリティは掲載されていません。' in response.json()['text']
                        assert turn['response_fulfilled'] is True
                    else:
                        assert any(row.get('evidence_kind')=='native_listing_link' for row in proof['observed_sources'])
                else:
                    assert [row['source_page_url'] for row in out['details']]==[base+path for path in paths]
                    assert all(heading in row['observed_text'] for row in out['details'])
                    from sqlite3 import connect
                    with connect(runtime.checkpoint_path) as db:
                        payload, = db.execute('select payload from workflow_checkpoints where conversation_id=?',
                                              (cid,)).fetchone()
                    citation = json.loads(payload)['outcomes']['source']
                    assert citation['status']=='verified' and citation['evidence'][0]['value']==url
                assert _compact_tool_output('browser_read_pages',out)==out
        average=sum(samples)/len(samples);maximum=max(samples)
        record_property('native_history_average_seconds',average);record_property('native_history_max_seconds',maximum)
        assert average<5 and maximum<8,samples
    finally:registry.run_cleanup_hooks();site.shutdown();site.server_close()


@pytest.mark.parametrize(('read_tool', 'invalid_citation'), [
    ('browser_extract_text', False), ('browser_extract_text', True), ('browser_snapshot', True),
])
def test_code_mode_scoped_read_remains_visible_through_citation_repair(tmp_path, monkeypatch, read_tool, invalid_citation):
    from fastapi.testclient import TestClient
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.plugins.browser_plugin import register_browser_tools
    from nullion.preferences import save_preferences
    from nullion.tools import ToolRegistry
    from nullion.web_app import create_app
    from tests.e2e.test_quoted_reply_review_and_cleanup import call, isolate, text
    from tests.workflow_provider_protocol import workflow_provider_reply

    runtime = isolate(tmp_path, monkeypatch)
    save_preferences({'outbound_request_mode': 'allow_all'})
    monkeypatch.setenv('NULLION_CODE_MODE', 'read_only')
    monkeypatch.setenv('NULLION_BROWSER_BACKEND', 'playwright')
    monkeypatch.setenv('NULLION_BROWSER_HEADLESS', 'true')
    monkeypatch.setenv('NULLION_BROWSER_BLOCK_PRIVATE', 'false')
    observed = ('展示Aは37席です。 The published seating list has 37 seats for the first exhibit, '
                'including 12 front-row seats. The seating list shows 24 seats for the second exhibit.')
    hits = []

    class Site(BaseHTTPRequestHandler):
        def do_GET(self):
            if self.path == '/show':
                hits.append(self.path)
            self.send_response(200)
            self.send_header('Content-Type', 'text/html; charset=utf-8')
            self.end_headers()
            self.wfile.write(f'<main id="observations"><p>{observed}</p></main>'.encode())

        def log_message(self, *args):
            pass

    site = ThreadingHTTPServer(('127.0.0.1', 0), Site)
    threading.Thread(target=site.serve_forever, daemon=True).start()
    url = f'http://localhost:{site.server_port}/show'
    scope_argument = ", 'selector': '#observations'" if read_tool == 'browser_extract_text' else ''
    program = (f"n = call_tool('browser_navigate', {{'url': {url!r}}})\n"
               f"call_tool({read_tool!r}, {{'session_id': n['output']['session_id']{scope_argument}}})\nTrue")
    tool_names = ['browser_navigate', read_tool]

    class Model:
        phase = 0
        saw_native_reference = False

        def create(self, **kwargs):
            if protocol := workflow_provider_reply(kwargs, completion=True):
                return protocol
            if not kwargs.get('tools'):
                return text('{}')
            self.phase += 1
            if self.phase == 1:
                return call('request_tool_scope', {'capabilities': ['web'], 'tool_names': tool_names,
                    'required_tool_names': tool_names, 'required_outcomes': [{'id': 'seats', 'description': '座席数'}]})
            if self.phase == 2:
                return call('code_mode', {'tool_names': tool_names, 'code': program})
            if self.phase == 3:
                payload = next(json.JSONDecoder().raw_decode(block['content'][0]['text'])[0]
                    for message in reversed(kwargs['messages']) for block in message.get('content', [])
                    if isinstance(block, dict) and block.get('tool_use_id') == 'code_mode-id')
                reference = next(row for row in payload['output']['native_evidence_refs'] if 'observed_text' in row)
                assert reference['observed_text'] == observed
                self.saw_native_reference = True
                self.evidence = {'evidence_ref': 'E0000000000000000' if invalid_citation else reference['evidence_ref']}
            assert self.phase == 3
            return call('present_research_answer', {'answer': observed, 'outcome_updates': [
                {'id': 'seats', 'status': 'verified', 'evidence': [self.evidence]}]})

    model = Model()
    registry = ToolRegistry()
    register_browser_tools(registry, model_client_getter=lambda: model)
    conversation = 'web:scoped-browser-reference'
    try:
        with TestClient(create_app(runtime, AgentOrchestrator(model_client=model), registry)) as client:
            response = client.post('/api/chat', json={'text': '表示されている座席数を教えてください。 ' + url,
                                                      'conversation_id': conversation})
            assert response.status_code == 200 and observed in response.json()['text'], response.text
            turn = runtime.store.list_recent_conversation_events(conversation, event_type='conversation.chat_turn')[-1]
            assert turn['response_fulfilled'] is not invalid_citation
            assert sum(r['tool_name'] == read_tool for r in turn['tool_results']) == 1
            assert hits == ['/show'] and model.saw_native_reference
            assert model.phase == 3
            rejections = runtime.store.list_recent_conversation_events(
                conversation, event_type='conversation.research_citation_rejected')
            if invalid_citation:
                [rejection] = rejections
                assert rejection['resolution'] == 'published_grounded_partial'
            else:
                assert not rejections
    finally:
        registry.run_cleanup_hooks()
        site.shutdown()
        site.server_close()
