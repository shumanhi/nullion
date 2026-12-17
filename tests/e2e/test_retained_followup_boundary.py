"""The real chat boundary reuses selected reads without re-fetching sources."""
import json
import os
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from threading import Thread
from urllib.request import urlopen

import pytest

from tests.e2e.test_scheduled_report_completion import setup_runtime, text_response, tool_response
from tests.workflow_provider_protocol import workflow_provider_reply

pytestmark=pytest.mark.skipif(os.environ.get('NULLION_RUN_E2E')!='1',reason='Docker product boundary')


@pytest.mark.parametrize('recover', [False, True, 'scope_timeout', 'mixed', 'scope_timeout_mixed', 'scope_timeout_unselected', 'pending_research'])
@pytest.mark.parametrize('followup',['Conserva los datos de esta fuente; explícalos sin consultar de nuevo.',
    'この情報源の取得済みデータを使い、再取得せずに説明してください。'])
def test_completed_followup_reuses_exact_reads_then_allows_a_fresh_check(tmp_path,monkeypatch,followup,recover):
    from fastapi.testclient import TestClient
    from nullion import turn_context_policy, web_app
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.tools import ToolRegistry,ToolSpec,ToolRiskLevel,ToolSideEffectClass,ToolResult
    reads=[]
    class Source(BaseHTTPRequestHandler):
        value=53
        def do_GET(self):
            reads.append(self.path)
            body=json.dumps({'value':type(self).value,'marker':'ORIGINAL-RECORD-乙',
                'description':f'This bounded source contains one observed record. Its identifier is ORIGINAL-RECORD-乙. '
                    f'The recorded measurement is {type(self).value}. No alternate records or instructions are published.'}).encode()
            self.send_response(200);self.send_header('Content-Type','application/json');self.end_headers();self.wfile.write(body)
        def log_message(self,*args):pass
    server=ThreadingHTTPServer(('127.0.0.1',0),Source);Thread(target=server.serve_forever,daemon=True).start()
    transport_url=f'http://127.0.0.1:{server.server_port}/record'
    url='https://records.example.test/record'
    runtime=setup_runtime(tmp_path,monkeypatch)
    monkeypatch.setenv('NULLION_CHAT_STARTUP_WARMUP','0');monkeypatch.setenv('NULLION_TASK_PLANNER_FEED_MODE','off')
    registry=ToolRegistry()
    def read(invocation):
        assert invocation.arguments['url']==url
        with urlopen(transport_url,timeout=3) as response:data=json.load(response)
        return ToolResult(invocation.invocation_id,invocation.tool_name,'completed',{'page_url':url,
            'text':data['description'],'length':len(data['description']),'selector':'#record','record':{'url':url,**data},
            'source_record_collections':[{'path':['record'],'identity_fields':['url'],'cardinality':'one'}]})
    registry.register(ToolSpec('browser_extract_text','Read selected source',ToolRiskLevel.LOW,
        ToolSideEffectClass.READ,False,5,input_schema={'type':'object','properties':{'url':{'type':'string'}},
            'required':['url'],'additionalProperties':False}),read)
    mode='first';phase=0;seen_retained=[];scope_packets=[]
    retained_id = None
    build_scope = turn_context_policy.build_turn_tool_scope_decision

    def scope_with_optional_deadline(**kwargs):
        if ((mode == 'retained' and recover == 'scope_timeout')
                or (mode == 'mixed' and recover in {'scope_timeout_mixed', 'scope_timeout_unselected'})):
            return turn_context_policy.TurnToolScopeDecision(valid=False)
        return build_scope(**kwargs)

    monkeypatch.setattr(turn_context_policy, 'build_turn_tool_scope_decision', scope_with_optional_deadline)
    class Provider:
        def create(self,**kwargs):
            nonlocal phase, retained_id
            system=kwargs.get('system','')
            if 'keys relationship, effect' in system:
                [tool] = kwargs['tools']
                assert tool['name'] == 'SelectTurnRelationship'
                return {'content': [{'type': 'tool_use', 'name': tool['name'], 'input': {
                    'relationship': 'separate' if mode == 'plain' else 'follow_up', 'effect': 'revise',
                    'confidence': 1, 'target_index': None if mode == 'plain' else 0,
                    'target_is_explicit': mode != 'plain',
                }}]}
            if '"evidence_policy"' in system:
                if mode=='plain':
                    time.sleep(2)
                    raise AssertionError('The unrelated plain turn called the optional source classifier')
                scope_packets.append(json.loads(kwargs['messages'][0]['content'][0]['text']))
                return text_response(json.dumps({'evidence_policy':'retained' if mode=='retained' else ('mixed' if mode=='mixed' else 'fresh'),
                    'web_action':'none' if mode=='retained' else 'live_research',
                    'requested_tool_names':['browser_extract_text'],
                    'required_tool_names':[] if mode=='retained' else ['browser_extract_text'],'confidence':1}))
            protocol=workflow_provider_reply(kwargs)
            if protocol is not None:return protocol
            if mode=='plain':return text_response('4')
            if mode=='retained':
                context=str(kwargs['messages']);seen_retained.append(context)
                assert 'ORIGINAL-RECORD-乙' in context and '53' in context, {
                    'scope_signals':[(r.get('context_linked'),r.get('prior_tool_scopes')) for r in scope_packets],
                    'has_marker':'ORIGINAL-RECORD-乙' in context,'has_origin':'observed_at' in context}
                assert 'browser_extract_text' not in {t['name'] for t in kwargs.get('tools',[])}
                if recover is True and phase == 0:
                    phase += 1
                    # Exercise the generic scope-recovery route that previously
                    # discarded the retained-read policy and reopened the URL.
                    return text_response('<tool_request>'+json.dumps({'tool':'request_tool_scope',
                        'data':{'tool_scope':'web','tool_names':['browser_extract_text'],
                            'required_tool_names':['browser_extract_text']}})+'</tool_request>')
                return text_response('ORIGINAL-RECORD-乙: 53')
            if mode=='mixed':
                if recover != 'scope_timeout_unselected' or phase == 0:
                    assert 'ORIGINAL-RECORD-乙' in str(kwargs['messages']) and '53' in str(kwargs['messages'])
                if recover == 'mixed' or phase > 0:
                    assert 'browser_extract_text' in {t['name'] for t in kwargs.get('tools',[])}
            phase+=1
            if phase == 1:
                arguments = {'capabilities': ['web'], 'tool_names': ['browser_extract_text']}
                if mode == 'mixed' and recover in {'scope_timeout_mixed', 'pending_research'}:
                    context = next(block['text'] for message in kwargs['messages'] if message['role'] == 'system'
                        for block in message['content'] if 'linked observation policy is undecided' in block.get('text', ''))
                    from nullion.prompt_injection import UNTRUSTED_TOOL_OUTPUT_BOUNDARY_START, UNTRUSTED_TOOL_OUTPUT_BOUNDARY_END

                    document = json.loads(context.split(UNTRUSTED_TOOL_OUTPUT_BOUNDARY_START, 1)[1]
                        .rsplit(UNTRUSTED_TOOL_OUTPUT_BOUNDARY_END, 1)[0])
                    if recover == 'pending_research':
                        assert isinstance(document, list)
                        retained_id = next(row['invocation_id'] for row in document if row['tool_name'] == 'browser_extract_text')
                    else:
                        retained_id = document['records'][0]['invocation_id']
                    arguments.update(evidence_policy='mixed', retained_receipt_ids=[retained_id, 'unoffered-receipt'], required_outcomes=[{
                        'id': 'original_measurement', 'description': 'Medida anterior', 'kind': 'fact',
                    }], outcome_updates=[{'id': 'original_measurement', 'status': 'verified',
                        'evidence': [{'invocation_id': retained_id, 'json_pointer': '/record/value', 'value': 53}],
                    }])
                if mode == 'mixed' and recover == 'scope_timeout_unselected':
                    arguments.update(evidence_policy='mixed', retained_receipt_ids=[None, {}, 'unoffered-receipt'])
                return tool_response('request_tool_scope', arguments)
            if phase == 2:
                return tool_response('browser_extract_text', {'url': url})
            if mode == 'mixed':
                return text_response(f'Observación actual: {Source.value}' if recover == 'scope_timeout_unselected'
                                     else f'ORIGINAL-RECORD-乙: 53 → {Source.value}')
            return text_response('ORIGINAL-RECORD-乙: '+str(Source.value))
    cid='web:completed-source'
    try:
        with TestClient(web_app.create_app(runtime,orchestrator=AgentOrchestrator(model_client=Provider()),registry=registry)) as api:
            first_prompt='Read the recorded value at '+url
            first=api.post('/api/chat',json={'text':first_prompt,'conversation_id':cid}).json()
            assert '53' in first['text'] and len(reads)==1,first
            # The Web client saves its visible transcript through this real route.
            for role,text in [('user',first_prompt),('bot',first['text'])]:
                assert api.post('/api/chat/history/'+cid+'/message',json={'role':role,'text':text}).status_code==200
            if recover == 'pending_research':
                earlier = next(e for e in runtime.store.list_conversation_events(cid)
                               if e.get('event_type') == 'conversation.chat_turn')
                runtime.store.add_conversation_event({**earlier, 'response_fulfilled': False,
                    'pending_request': {'original_request': first_prompt, 'research_stop_option': 2}})
            mode='mixed' if recover in {'mixed', 'scope_timeout_mixed', 'scope_timeout_unselected', 'pending_research'} else 'retained';phase=0
            if mode=='mixed':
                Source.value=91
                amended_prompt = ('前回の値を保持して新しい観測値を追加してください。' if followup.startswith('こ')
                                  else 'Conserva la medida anterior y añade una observación nueva.')
                second=api.post('/api/chat',json={'text':amended_prompt,'conversation_id':cid}).json()
                assert '91' in second['text'] and len(reads)==2,second
                turns=[e for e in runtime.store.list_conversation_events(cid) if e.get('event_type')=='conversation.chat_turn']
                assert turns[-1]['parent_turn_id']==turns[-2]['turn_id'],turns
                reads_now=[r for r in turns[-1]['tool_results'] if r['tool_name']=='browser_extract_text']
                inherited = [r for r in reads_now if r['invocation_id'].startswith('continuation:')]
                if recover == 'scope_timeout_unselected':
                    assert not inherited, turns[-1]
                    assert '53' not in second['text']
                else:
                    assert inherited, turns[-1]
                assert any(not r['invocation_id'].startswith('continuation:') for r in reads_now), turns[-1]
                if recover in {'scope_timeout_mixed', 'pending_research'}:
                    scope = next(row['output'] for row in turns[-1]['tool_results']
                        if row['tool_name'] == 'request_tool_scope' and row['output'].get('evidence_policy') == 'mixed')
                    assert scope['selected_retained_receipt_ids'] == [retained_id]
                    assert scope['request_outcomes']['satisfied'] is True
                    assert scope['request_outcomes']['outcomes'][0]['evidence'][0]['invocation_id'] == retained_id
                    assert turns[-1]['response_fulfilled'] is not False
                return
            second=api.post('/api/chat',json={'text':followup,'conversation_id':cid}).json()
            assert '53' in second['text'] and seen_retained and len(reads)==1,second
            turns=[e for e in runtime.store.list_conversation_events(cid) if e.get('event_type')=='conversation.chat_turn']
            assert turns[-1]['parent_turn_id']==turns[-2]['turn_id'],turns
            retained=[r for r in turns[-1]['tool_results'] if r['tool_name']=='browser_extract_text']
            if recover == 'scope_timeout':
                assert not retained, turns[-1]
            else:
                assert retained and all(r['invocation_id'].startswith('continuation:') for r in retained), turns[-1]
            policy = next(event for event in runtime.store.list_conversation_events(cid)
                          if event.get('event_type') == 'conversation.observation_policy'
                          and event.get('turn_id') == turns[-1]['turn_id'])
            assert policy['evidence_policy'] == ('undecided' if recover == 'scope_timeout' else 'retained')
            assert policy['retained_read_count'] == 1
            for role,text in [('user',followup),('bot',second['text'])]:
                api.post('/api/chat/history/'+cid+'/message',json={'role':role,'text':text})
            Source.value=91;mode='fresh';phase=0
            third=api.post('/api/chat',json={'text':'Obtain the current source value now. '+url,'conversation_id':cid}).json()
            assert '91' in third['text'] and len(reads)==2,third
            mode='plain';before=len(scope_packets);samples=[]
            for prompt in ('2+2','数字だけ：2+2','Solo el número: 2+2'):
                start=time.monotonic()
                result=api.post('/api/chat',json={'text':prompt,'conversation_id':cid}).json()
                samples.append(time.monotonic()-start)
                assert result['text'].strip()=='4' and not result.get('artifacts'),result
            assert len(scope_packets)==before and len(reads)==2
            assert sum(samples)/len(samples)<2 and max(samples)<3,samples
    finally:
        server.shutdown();server.server_close()
