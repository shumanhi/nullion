"""Cron inventory is a read, and cannot stall chat during checkpoint writes."""
from tests.workflow_provider_protocol import workflow_provider_reply
import asyncio
import json
import os
import sqlite3
import statistics
import threading
import time

import pytest
pytestmark=pytest.mark.skipif(os.environ.get('NULLION_RUN_E2E')!='1',reason='Docker E2E only')


def test_cron_inventory_and_plain_chat_remain_responsive_under_checkpoint_contention(tmp_path,monkeypatch):
    from fastapi.testclient import TestClient
    from nullion import web_app,chat_store,crons
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.runtime import bootstrap_persistent_runtime
    from nullion.runtime_persistence import runtime_store_file_lock
    from nullion.tools import ToolRegistry
    monkeypatch.setenv('HOME',str(tmp_path));monkeypatch.setenv('NULLION_HOME',str(tmp_path/'home'))
    monkeypatch.setenv('NULLION_ENV_FILE',str(tmp_path/'missing.env'));monkeypatch.setenv('NULLION_MEMORY_ENABLED','0')
    monkeypatch.setenv('NULLION_TASK_PLANNER_FEED_MODE','off');chat_store._store=None
    runtime=bootstrap_persistent_runtime(tmp_path/'runtime.db')
    class Provider:
        def create(self,**kwargs):
            protocol_reply = workflow_provider_reply(kwargs, completion=True)
            if protocol_reply is not None: return protocol_reply
            return {'stop_reason':'end_turn','content':[{'type':'text','text':'4'}]}
    provider=Provider();runtime.model_client=provider
    monkeypatch.setattr(crons,'_RUNTIME_DB_PATH',runtime.checkpoint_path)
    app=web_app.create_app(runtime,orchestrator=AgentOrchestrator(model_client=provider),registry=ToolRegistry())
    with TestClient(app) as client:
        job=crons.add_cron('Owned inventory','0 12 * * *','Prepared status',enabled=False)
        # Simulate the exact legacy schedule metadata that used to cause a
        # synchronous write on the inventory GET.
        with sqlite3.connect(str(crons._runtime_db_path())) as db:
            row=db.execute('SELECT payload FROM reminders_crons WHERE collection=? AND item_key=?',('cron_jobs',job.id)).fetchone()
            payload=json.loads(row[0]);payload['schedule_timezone']=''
            db.execute('UPDATE reminders_crons SET payload=? WHERE collection=? AND item_key=?',
                (json.dumps(payload),'cron_jobs',job.id))
        locked=threading.Event();release=threading.Event()
        def checkpoint_writer():
            with runtime_store_file_lock(runtime.checkpoint_path):
                locked.set();release.wait(5)
        writer=threading.Thread(target=checkpoint_writer);writer.start();assert locked.wait(2)
        try:
            # Real routes and SQLite stay live; only the external model is fake.
            # The file lock models a slow checkpoint without mocking a route.
            from concurrent.futures import ThreadPoolExecutor
            def read_inventory():
                started=time.monotonic();response=client.get('/api/crons')
                assert response.status_code==200,response.text
                assert any(row['id']==job.id for row in response.json())
                return time.monotonic()-started
            def read_tool_inventory():
                from nullion.tools import ToolRegistry,ToolInvocation,register_cron_tools
                selected=ToolRegistry();register_cron_tools(selected)
                started=time.monotonic()
                response=selected.invoke(ToolInvocation('inventory-read','list_crons','web:latency',{}))
                assert response.status=='completed',response
                assert any(row['id']==job.id for row in response.output['crons'])
                return time.monotonic()-started
            def plain(index):
                started=time.monotonic();response=client.post('/api/chat',json={
                    'text':('Return only 4','Solo 4','数字は4だけ')[index], 'conversation_id':'web:latency:'+str(index)})
                assert response.status_code==200 and response.json()['text']=='4',response.text
                assert not response.json().get('artifacts')
                return time.monotonic()-started
            with ThreadPoolExecutor(max_workers=5) as pool:
                inventory=pool.submit(read_inventory)
                tool_inventory=pool.submit(read_tool_inventory)
                samples=[pool.submit(plain,index) for index in range(3)]
                inventory_elapsed=inventory.result(timeout=2)
                tool_inventory_elapsed=tool_inventory.result(timeout=2)
                elapsed=[sample.result(timeout=2) for sample in samples]
            assert inventory_elapsed<1 and tool_inventory_elapsed<1 and statistics.mean(elapsed)<1 and max(elapsed)<1.5,(inventory_elapsed,tool_inventory_elapsed,elapsed)
            with sqlite3.connect(str(runtime.checkpoint_path)) as db:
                payload=json.loads(db.execute('SELECT payload FROM reminders_crons WHERE collection=? AND item_key=?',
                    ('cron_jobs',job.id)).fetchone()[0])
            assert payload['schedule_timezone']=='',payload
        finally:
            release.set();writer.join(2)


def test_large_inventory_is_paged_without_truncated_json_or_mutations(tmp_path, monkeypatch):
    from fastapi.testclient import TestClient
    from nullion import web_app, crons
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.runtime import bootstrap_persistent_runtime
    from nullion.tools import ToolRegistry
    monkeypatch.setenv('NULLION_TASK_PLANNER_FEED_MODE', 'off')
    monkeypatch.setenv('NULLION_MODEL_TOOL_RESULT_MAX_CHARS', '10000')
    runtime = bootstrap_persistent_runtime(tmp_path / 'runtime.db')
    monkeypatch.setattr(crons, '_RUNTIME_DB_PATH', runtime.checkpoint_path)
    pages = []; seen = {}
    class Provider:
        def create(self, **kw):
            if 'semantic completion reviewer' in kw.get('system',''):
                packet=json.loads(kw['messages'][0]['content'][0]['text'])
                reviewed=[item for row in packet['tool_evidence'] if row['tool_name']=='list_crons' for item in row['output']['crons']]
                assert {row['id'] for row in reviewed}==set(seen), 'Outcome review lost observed inventory identities'
            auxiliary = workflow_provider_reply(kw, completion=True)
            if auxiliary is not None: return auxiliary
            names = {row['name'] for row in kw.get('tools', [])}
            if 'list_crons' not in names:
                return {'stop_reason':'tool_use','content':[{'type':'tool_use','id':'scope','name':'request_tool_scope',
                    'input':{'capabilities':['scheduler_read'],'scheduler_action':'inspect','tool_names':['list_crons'], 'required_tool_names':['list_crons']}}]}
            latest = None
            for message in kw['messages']:
                for block in message.get('content', []) if isinstance(message.get('content'), list) else []:
                    if block.get('type') != 'tool_result': continue
                    content = block.get('content', [])
                    raw = content if isinstance(content, str) else ''.join(row.get('text', '') for row in content)
                    try: payload = json.loads(raw)
                    except ValueError: continue
                    output = payload.get('output')
                    if isinstance(output, dict) and 'crons' in output: latest = output
            args = {}
            if latest is not None:
                assert isinstance(latest, dict), 'Inventory became a truncated JSON string'
                if latest.get('inventory_index'):
                    assert latest.get('inventory_index_guidance'), 'Full identity guidance was lost during projection'
                pages.append(latest)
                seen.update({row['id']: row['name'] for row in latest['crons']})
                if not latest['has_more']:
                    return {'stop_reason':'end_turn','content':[{'type':'text','text':'Scheduled task inventory:\n' +
                        '\n'.join(str(i)+'. '+name for i,name in enumerate(seen.values(),1))}]}
                args = {'offset':latest['next_offset'], 'inventory_version':latest['inventory_version']}
            return {'stop_reason':'tool_use','content':[{'type':'tool_use','id':'page'+str(len(pages)), 'name':'list_crons','input':args}]}
    provider = Provider(); runtime.model_client = provider
    app = web_app.create_app(runtime, orchestrator=AgentOrchestrator(model_client=provider), registry=ToolRegistry())
    with TestClient(app) as client:
        expected = set()
        for i in range(120):
            name = '記録-' + str(i) + ' — 完全な名前 / revisión ' + str(i)
            response = client.post('/api/crons', json={'name':name,'schedule':'0 * * * *','enabled':False,
                'task':'Private saved task instructions. '*200})
            assert response.status_code == 200, response.text
            expected.add(name)
        started = time.monotonic()
        response = client.post('/api/chat', json={'text':'予定の一覧を番号付きで表示。実行や変更は不要。','conversation_id':'web:inventory-pages'})
        assert response.status_code == 200, response.text
        assert expected == set(seen.values()), response.json()
        assert all(name in response.json()['text'] for name in expected)
        assert 2 <= len(pages) <= 8 and all(isinstance(page['crons'], list) for page in pages)
        assert time.monotonic() - started < 5
        assert all(not row['enabled'] and not row.get('last_run') for row in client.get('/api/crons').json())
        version = pages[0]['inventory_version']
        client.post('/api/crons', json={'name':'追加','schedule':'0 * * * *','enabled':False,'task':'Unchanged'})
        from nullion.tools import _build_list_crons_handler, ToolInvocation
        stale = _build_list_crons_handler()(ToolInvocation('stale','list_crons','web:inventory-pages',{'offset':40,'inventory_version':version}))
        assert stale.status == 'failed' and stale.output['reason'] == 'inventory_changed'


@pytest.mark.parametrize('timezone_name', ['UTC','Asia/Tokyo','America/New_York'])
def test_cron_api_preserves_explicit_timezone_across_create_and_update(tmp_path,monkeypatch,timezone_name):
    from fastapi.testclient import TestClient
    from nullion import crons,web_app
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.runtime import bootstrap_persistent_runtime
    from nullion.tools import ToolRegistry
    runtime=bootstrap_persistent_runtime(tmp_path/'runtime.db')
    monkeypatch.setattr(crons,'_RUNTIME_DB_PATH',runtime.checkpoint_path)
    class Provider:
        def create(self,**kwargs):raise AssertionError('Scheduler configuration must not call a model')
    provider=Provider();runtime.model_client=provider
    app=web_app.create_app(runtime,orchestrator=AgentOrchestrator(model_client=provider),registry=ToolRegistry())
    with TestClient(app) as client:
        created=client.post('/api/crons',json={'name':'予定','schedule':'0 12 * * *','task':'確認する',
            'enabled':False,'schedule_timezone':timezone_name})
        assert created.status_code==200,created.text
        job=created.json()['job'];assert job['schedule_timezone']==timezone_name and job['next_run'] is None
        updated=client.patch('/api/crons/'+job['id'],json={'enabled':True,'schedule_timezone':timezone_name})
        assert updated.status_code==200,updated.text
        saved=updated.json()['job'];assert saved['schedule_timezone']==timezone_name
        from datetime import datetime
        assert datetime.fromisoformat(saved['next_run']).astimezone(crons._resolve_timezone_name(timezone_name)).hour==12
        bad=client.patch('/api/crons/'+job['id'],json={'schedule_timezone':'Missing/Invalid'})
        assert bad.status_code==400
        retained=next(row for row in client.get('/api/crons').json() if row['id']==job['id'])
        assert retained['schedule_timezone']==timezone_name and retained['next_run']==saved['next_run']
        rejected=client.post('/api/crons',json={'name':'別の予定','schedule':'0 * * * *','task':'確認する',
            'enabled':False,'schedule_timezone':'Missing/Invalid'})
        assert rejected.status_code==400


@pytest.mark.parametrize('prompt', ['Corrige los nombres y las frecuencias de la lista anterior.', '前の一覧の名前と頻度を正確に直してください。'])
def test_inventory_revision_keeps_all_observed_names_without_detail_rereads(tmp_path, monkeypatch, prompt):
    from fastapi.testclient import TestClient
    from nullion import web_app, crons
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.runtime import bootstrap_persistent_runtime
    from nullion.tools import ToolRegistry
    monkeypatch.setenv('NULLION_HOME', str(tmp_path/'home'))
    monkeypatch.setenv('NULLION_TASK_PLANNER_FEED_MODE', 'off')
    runtime=bootstrap_persistent_runtime(tmp_path/'runtime.db')
    monkeypatch.setattr(crons, '_RUNTIME_DB_PATH', runtime.checkpoint_path)
    class Provider:
        revision=False; phase=0; tool_rounds=0; rows=[]
        def create(self, **kw):
            if 'semantic completion reviewer' in kw.get('system', ''):
                packet = json.loads(kw['messages'][0]['content'][0]['text'])
                for record in packet['tool_evidence']:
                    if record['tool_name'] != 'list_crons':
                        continue
                    output = record['output']
                    assert output['inventory_scope']['scheduler_kind'] == 'cron'
                    if output.get('context_sample_only'):
                        assert output['cron_count'] == 69
                        assert output['inventory_index_complete'] is True
                        assert output['source_page_has_more'] is False
                        assert {row['name'] for row in output['inventory_index']} == set(self.rows)
            auxiliary=workflow_provider_reply(kw, completion=True)
            if auxiliary is not None:return auxiliary
            if self.revision:
                context=str(kw['messages'])
                assert '記録-68' in context, 'The final task was lost from repair context'
                return {'stop_reason':'end_turn','content':[{'type':'text','text':'\n'.join(
                    str(i+1)+'. '+name+' — Annually, January 1' for i,name in enumerate(self.rows))}]}
            self.phase+=1
            self.tool_rounds += bool(kw.get('tools'))
            if self.phase==1:
                return {'stop_reason':'tool_use','content':[{'type':'tool_use','id':'scope','name':'request_tool_scope',
                    'input':{'capabilities':['scheduler_read'],'scheduler_action':'inspect','tool_names':['list_crons'],
                             'required_tool_names':['list_crons'], 'direct_read_complete_request':True}}]}
            if self.phase==2:
                return {'stop_reason':'tool_use','content':[{'type':'tool_use','id':'inventory','name':'list_crons','input':{}}]}
            return {'stop_reason':'end_turn','content':[{'type':'text','text':'Scheduled inventory:\n'+'\n'.join(self.rows)}]}
    model=Provider();runtime.model_client=model
    app=web_app.create_app(runtime, AgentOrchestrator(model_client=model), ToolRegistry())
    with TestClient(app) as client:
        for i in range(69):
            name='記録-'+str(i);model.rows.append(name)
            assert client.post('/api/crons',json={'name':name,'schedule':'0 0 1 1 *','enabled':False,
                'task':'Internal task details. '*100}).status_code==200
        first=client.post('/api/chat',json={'text':'番号付きの予定一覧を表示してください。','conversation_id':'web:inventory-revision'})
        assert first.status_code==200 and all(name in first.json()['text'] for name in model.rows)
        assert model.tool_rounds == 2
        model.revision=True;elapsed=[]
        for _ in range(3):
            started=time.monotonic()
            revised=client.post('/api/chat',json={'text':prompt,'conversation_id':'web:inventory-revision'})
            elapsed.append(time.monotonic()-started)
            assert revised.status_code==200 and '記録-68' in revised.json()['text'],revised.text
            assert all(name in revised.json()['text'] for name in model.rows)
        assert statistics.mean(elapsed)<1.5 and max(elapsed)<2,elapsed
        turns=[row for row in runtime.store.list_conversation_events('web:inventory-revision') if row.get('event_type')=='conversation.chat_turn']
        assert sum(t['tool_name']=='list_crons' for row in turns for t in row['tool_results'])==1
        stored=next(t['output'] for row in turns for t in row['tool_results'] if t['tool_name']=='list_crons')
        assert stored['inventory_index_complete'] is True and len(stored['inventory_index'])==69
        assert {r['name'] for r in stored['inventory_index']}==set(model.rows)
        assert not any(t['tool_name']=='inspect_retained_evidence' for row in turns for t in row['tool_results'])
        assert all(not row['enabled'] for row in client.get('/api/crons').json())


def test_manual_run_claims_jobs_while_history_checkpoint_is_busy(tmp_path, monkeypatch):
    from concurrent.futures import ThreadPoolExecutor
    from nullion import crons
    from nullion.cron_delivery import manual_cron_deferred_receipt
    from nullion.cron_scheduler_state import load_job
    from nullion.runtime import bootstrap_persistent_runtime
    from nullion.runtime_persistence import runtime_store_file_lock
    from nullion.tools import ToolInvocation, ToolRegistry, register_cron_tools

    runtime = bootstrap_persistent_runtime(tmp_path / 'runtime.db')
    monkeypatch.setattr(crons, '_RUNTIME_DB_PATH', runtime.checkpoint_path)
    jobs = [crons.add_cron(name, '0 12 * * *', '監視結果を表示') for name in ('東京', 'São Paulo', 'Zürich')]
    started_jobs = []

    def dispatch(job):
        started_jobs.append(job.id)
        return manual_cron_deferred_receipt()

    registry = ToolRegistry()
    register_cron_tools(registry, cron_runner=dispatch)

    def start(job):
        started = time.monotonic()
        result = registry.invoke(ToolInvocation(job.id, 'run_cron', 'web:latency', {'id': job.id}))
        return result, time.monotonic() - started

    with ThreadPoolExecutor(max_workers=3) as pool:
        with runtime_store_file_lock(runtime.checkpoint_path):
            samples = [pool.submit(start, job) for job in jobs]
            results = [sample.result(timeout=2) for sample in samples]
    elapsed = [seconds for _, seconds in results]
    assert statistics.mean(elapsed) < 1 and max(elapsed) < 1.5, elapsed
    assert set(started_jobs) == {job.id for job in jobs}
    for job, (result, _) in zip(jobs, results, strict=True):
        assert result.status == 'completed' and result.output['delivery_status'] == 'deferred', result
        current = load_job(runtime.checkpoint_path, job.id)
        assert current.last_result == 'running' and current.last_run == result.output['last_run']
        duplicate, _ = start(job)
        assert duplicate.status == 'failed', duplicate
    assert len(started_jobs) == len(jobs)


def test_scheduler_only_update_uses_direct_tools_from_chat(tmp_path, monkeypatch):
    from fastapi.testclient import TestClient
    from nullion import crons, web_app
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.runtime import bootstrap_persistent_runtime
    from nullion.tools import ToolRegistry

    monkeypatch.setenv('NULLION_CODE_MODE', 'on')
    monkeypatch.setenv('NULLION_TASK_PLANNER_FEED_MODE', 'off')
    runtime = bootstrap_persistent_runtime(tmp_path / 'runtime.db')
    monkeypatch.setattr(crons, '_RUNTIME_DB_PATH', runtime.checkpoint_path)
    job = crons.add_cron('運航監視', '0 9 * * *', '航空便の運航状況を確認')

    class Provider:
        calls = 0

        def create(self, **kwargs):
            protocol = workflow_provider_reply(kwargs, completion=True)
            if protocol is not None:
                return protocol
            self.calls += 1
            tools = {tool['name'] for tool in kwargs.get('tools', ())}
            if self.calls == 1:
                name = 'request_tool_scope'
                arguments = {'capabilities': ['scheduler_mutate'], 'scheduler_action': 'mutate',
                             'tool_names': ['list_crons', 'update_cron'], 'required_tool_names': ['update_cron']}
            elif self.calls == 2:
                assert {'list_crons', 'update_cron'} <= tools and 'code_mode' not in tools, tools
                name = 'list_crons'
                arguments = {'query': job.name, 'limit': 1}
            elif self.calls == 3:
                assert 'update_cron' in tools and 'code_mode' not in tools, tools
                assert job.id in json.dumps(kwargs['messages']), 'The model did not receive the observed cron ID'
                name = 'update_cron'
                arguments = {'id': job.id, 'schedule': '0 12 * * *'}
            else:
                assert self.calls == 4
                return {'stop_reason': 'end_turn', 'content': [{'type': 'text', 'text': '実行時刻を正午に変更しました。'}]}
            return {'stop_reason': 'tool_use', 'content': [
                {'type': 'tool_use', 'id': str(self.calls), 'name': name, 'input': arguments}]}

    provider = Provider()
    runtime.model_client = provider
    app = web_app.create_app(runtime, orchestrator=AgentOrchestrator(model_client=provider), registry=ToolRegistry())
    with TestClient(app) as client:
        response = client.post('/api/chat', json={'text': '運航監視を正午に変更して。', 'conversation_id': 'web:cron-direct-update'})
        assert response.status_code == 200, response.text
        reply = response.json()['text']
        assert job.name in reply and '0 12 * * *' not in reply, reply
        assert crons.get_cron(job.id).schedule == '0 12 * * *'
    with sqlite3.connect(runtime.checkpoint_path) as db:
        events = [json.loads(row[0]) for row in db.execute(
            '''SELECT payload FROM conversation_events
               WHERE json_extract(payload, '$.event_type') IN ('conversation.tool_timing', 'conversation.model_timing')
               AND json_extract(payload, '$.conversation_id') = 'web:cron-direct-update'
               ORDER BY updated_at''')]
    assert [event['tool_name'] for event in events if event['event_type'] == 'conversation.tool_timing'] == [
        'request_tool_scope', 'list_crons', 'update_cron']
    assert sum(event['event_type'] == 'conversation.model_timing' for event in events) <= 4


def test_revision_does_not_copy_unrelated_conversation_diagnostics(tmp_path, monkeypatch):
    from nullion import runtime_store
    from nullion.conversation_runtime import ConversationTurnDisposition
    from nullion.runtime import bootstrap_persistent_runtime

    runtime = bootstrap_persistent_runtime(tmp_path / 'runtime.db')
    conversation = 'telegram:revision-latency'
    timings = []
    diagnostic_copies = []
    deepcopy = runtime_store.deepcopy

    def observe_copy(value):
        if isinstance(value, dict) and value.get('fixture_diagnostic') is True:
            diagnostic_copies.append(value['event_id'])
            time.sleep(0.02)
        return deepcopy(value)

    for index, revision in enumerate(('正午に変更して', 'Cámbialo para el mediodía', 'À midi finalement')):
        cid = f'{conversation}-{index}'
        original = runtime.process_conversation_message(
            conversation_id=cid, user_message='運航監視', checkpoint=False)
        for sample in range(12):
            runtime.store.add_conversation_event({
                'conversation_id': cid, 'event_type': 'conversation.model_timing',
                'event_id': f'{cid}-diagnostic-{sample}', 'fixture_diagnostic': True})
        for task_id, branch_id in [('affected', original.turn.branch_id), ('unrelated', 'another-branch')]:
            runtime.store.add_conversation_event({
                'conversation_id': cid, 'event_type': 'conversation.task_spawned', 'task_id': task_id,
                'turn_id': original.turn.turn_id, 'branch_id': branch_id})
        with monkeypatch.context() as observe:
            observe.setattr(runtime_store, 'deepcopy', observe_copy)
            started = time.monotonic()
            result = runtime.process_conversation_message(
                conversation_id=cid, user_message=revision, checkpoint=False,
                dispatch_disposition=ConversationTurnDisposition.REVISE,
                dispatch_dependency_turn_ids=(original.turn.turn_id,),
                dispatch_reason='model_structured_revision')
            timings.append(time.monotonic() - started)
        assert result.turn.parent_turn_id == original.turn.turn_id
        assert result.turn.disposition is ConversationTurnDisposition.REVISE
        cancelled = runtime.store.list_conversation_events(cid, event_types=('conversation.task_cancelled',))
        assert [event['task_id'] for event in cancelled] == ['affected']
    assert diagnostic_copies == []
    assert statistics.mean(timings) < 0.3 and max(timings) < 0.6, timings


def test_partial_cron_reference_waits_for_numbered_selection(tmp_path, monkeypatch):
    from fastapi.testclient import TestClient

    from nullion import crons, web_app
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.cron_delivery import manual_cron_deferred_receipt
    from nullion.tools import ToolRegistry, register_cron_tools
    from tests.e2e.test_quoted_reply_review_and_cleanup import call, isolate

    runtime = isolate(tmp_path, monkeypatch)
    monkeypatch.setattr(crons, '_RUNTIME_DB_PATH', runtime.checkpoint_path)
    monkeypatch.setenv('NULLION_CODE_MODE', 'off')
    target = crons.add_cron('東京 航空便', '0 9 * * *', '運航状況を確認')
    # Only one fitting job would start at once, so two of them fit here.
    other = crons.add_cron('東京 天気', '0 9 * * *', '天気を確認')
    crons.add_cron('大阪 鉄道', '0 9 * * *', '交通状況を確認')
    started = []

    def dispatch(job):
        started.append(job.id)
        return manual_cron_deferred_receipt()

    registry = ToolRegistry()
    register_cron_tools(registry, cron_runner=dispatch)

    class Provider:
        dispatched_candidate_lookup = False

        def create(self, **kwargs):
            if protocol := workflow_provider_reply(kwargs, completion=True):
                return protocol
            names = {entry['name'] for entry in kwargs.get('tools', ())}
            if 'list_crons' in names:
                assert not self.dispatched_candidate_lookup, 'Selection must be handled from the saved receipt'
                self.dispatched_candidate_lookup = True
                return call('list_crons', {'query': '東京'})
            return call('request_tool_scope', {
                'capabilities': ['scheduler_run'],
                'scheduler_action': 'run',
                'scheduler_selection_policy': 'user_selected',
                'tool_names': ['list_crons', 'run_cron'],
                'required_tool_names': ['run_cron'],
            })

    model = Provider()
    conversation = 'web:numbered-cron-choice'
    app = web_app.create_app(runtime, orchestrator=AgentOrchestrator(model_client=model), registry=registry)
    with TestClient(app) as client:
        first = client.post('/api/chat', json={'conversation_id': conversation, 'text': '東京のタスクを実行。'})
        assert first.status_code == 200, first.text
        assert '1. 東京 航空便' in first.json()['text'] and '2. 東京 天気' in first.json()['text'], first.text
        assert '大阪' not in first.json()['text'] and started == []
        second = client.post('/api/chat', json={'conversation_id': conversation, 'text': '1'})
        assert second.status_code == 200, second.text
        assert '東京 航空便' in second.json()['text'], second.text
        assert started == [target.id]

    turns = runtime.store.list_conversation_events(conversation)
    receipts = [item['output'] for row in turns for item in row.get('tool_results', ()) if item['tool_name'] == 'run_cron']
    assert [item['matches'][0]['id'] for item in receipts if item.get('reason') == 'cron_selection_required'] == [target.id]
    assert other.id not in started
    assert any(item.get('id') == target.id and item.get('delivery_status') == 'deferred' for item in receipts)
