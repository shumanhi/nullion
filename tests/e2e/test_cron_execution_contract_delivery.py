"""Real runner, SQLite, tool policy and platform formatter; only provider IO is fake."""
from tests.workflow_provider_protocol import workflow_provider_reply
from types import SimpleNamespace
import asyncio
import json
import os
import time

import pytest

pytestmark = pytest.mark.skipif(os.environ.get('NULLION_RUN_E2E') != '1', reason='Docker E2E only')


def response(value):
    return {'stop_reason':'end_turn', 'content':[{'type':'text','text':json.dumps(value) if isinstance(value,dict) else value}]}


def setup(tmp_path, monkeypatch, approval=False, existing=False, paginate_records=False, fail_next_page=False,
          approve_next_page=False):
    from nullion.runtime import bootstrap_persistent_runtime
    from nullion.tools import ToolRegistry, ToolSpec, ToolRiskLevel, ToolSideEffectClass, ToolResult
    from nullion import crons
    checkpoint = tmp_path/'runtime.db'
    monkeypatch.setattr(crons, '_RUNTIME_DB_PATH', checkpoint)
    runtime = bootstrap_persistent_runtime(checkpoint)
    registry = ToolRegistry()
    called = []
    for name, effect, output in [
        ('records_scan',ToolSideEffectClass.READ, {'results':[{'id':'record-a','subject':'期限','due_date':'2026-11-07'}]}),
        ('schedule_scan',ToolSideEffectClass.READ, {'events':[{'id':'existing-event','due_date':'2026-11-07'}] if existing else []}),
        ('schedule_add',ToolSideEffectClass.ACCOUNT_WRITE, {'action_receipt':{'type':'action_receipt','action':'create','object_type':'calendar_event','summary':'Created event for 2026-11-07','status':'created','id':'event-a'}}),
    ]:
        def handler(invocation, output=output):
            called.append(invocation.tool_name)
            if paginate_records and invocation.tool_name == 'records_scan':
                from nullion.workflow_reasoning import cursor_page_evidence
                cursor = invocation.arguments.get('page_token')
                if cursor and fail_next_page:
                    return ToolResult(invocation.invocation_id,invocation.tool_name,'failed',{},
                                      'The provider did not return the next page.')
                next_cursor = None if cursor else 'next-record-page'
                rows = [] if cursor else output['results']
                paginated = {'query':'fixture records by due date', 'results':rows, 'source_pagination':cursor_page_evidence(
                    scope={'fixture':'records'}, cursor=cursor, next_cursor=next_cursor, result_count=len(rows))}
                if next_cursor:
                    paginated['next_page_request'] = {'tool_name':'records_scan',
                        'arguments':{'page_token':next_cursor}}
                return ToolResult(invocation.invocation_id,invocation.tool_name,'completed',paginated)
            return ToolResult(invocation.invocation_id,invocation.tool_name,'completed',output)
        tags = ('connector', 'records', 'account_read') if paginate_records and name == 'records_scan' else ('connector', 'records')
        registry.register(ToolSpec(name=name,description=name,capability_tags=tags,
            risk_level=ToolRiskLevel.HIGH if name=='schedule_add' else ToolRiskLevel.LOW,side_effect_class=effect,requires_approval=approval and name=='schedule_add',
            timeout_seconds=2),handler)
    monkeypatch.setattr('nullion.cron_execution_tools._connected_connector_provider_summaries',lambda _:(
        {'provider_id':'skill_pack_connector_records','permission_mode':'write'},))
    from nullion.tools import ToolExecutor
    from nullion.policy import SentinelMode, SentinelPolicy
    class Guarded:
        def __getattr__(self, name): return getattr(registry, name)
        def invoke(self, invocation):
            if (invocation.flow_context or {}).get('_scheduled_alert_read_existing_permissions_only'):
                from nullion.research_budget import current_budget

                budget = current_budget()
                if budget is not None and invocation.arguments.get('page_token') and not approve_next_page:
                    budget.finish_research('citation_repair')
            policy = (SentinelPolicy(mode=SentinelMode.ASK_ALL)
                      if approve_next_page and invocation.arguments.get('page_token') else SentinelPolicy())
            return ToolExecutor(store=runtime.store, registry=registry, sentinel_policy=policy).invoke(invocation)
    return runtime, Guarded(), called


@pytest.mark.parametrize("delivery", ["recover", "fallback", "exhausted", "handoff", "batch", "blocked_batch"])
@pytest.mark.parametrize("program", [False, True])
def test_scheduled_draft_waits_for_typed_browser_recovery(tmp_path, monkeypatch, delivery, program, record_property):
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.cron_delivery import run_single_agent_cron_turn
    from nullion.crons import CronJob
    from nullion.runtime_persistence import load_runtime_store
    from nullion.tools import ToolRegistry, ToolRiskLevel, ToolSideEffectClass, ToolResult, ToolSpec
    from tests.e2e.test_scheduled_report_completion import setup_runtime

    monkeypatch.setenv("NULLION_CODE_MODE", "on")
    runtime = setup_runtime(tmp_path, monkeypatch)
    registry = ToolRegistry()
    url = "https://search.example.test/results"
    browser_calls = []
    sent = []

    def delegate(invocation):
        browser_calls.append(invocation.arguments["pass"])
        if len(browser_calls) == 1:
            return ToolResult(invocation.invocation_id, invocation.tool_name, "completed", {
                "result_kind": "source_observations", "goal_status": "blocked", "report_status": "blocked",
                "next_action": "alternative_source", "observations": [], "blocker": "The form is unfinished.",
                "continuation": {
                    "kind": "alternate_tool" if delivery == "handoff" else "alternative_source",
                    "tool_names": (["browser_navigate", "browser_extract_text"] if delivery == "handoff"
                                   else ["browser_run_task"]),
                    "source_url": url,
                },
            })
        output = {"result_kind": "source_observations", "next_action": "report", "page_url": url}
        if delivery in {"fallback", "blocked_batch"}:
            output.update(goal_status="blocked", report_status="blocked", observations=[],
                blocker="The results source refused access.")
        else:
            output.update(goal_status="answered", report_status="completed", observations=[
                {"label": "Price", "value": "37 USD", "quote": "Total price 37 USD", "source_url": url},
            ])
        return ToolResult(invocation.invocation_id, invocation.tool_name, "completed", output)

    def send(invocation):
        sent.append(invocation.arguments)
        return ToolResult(invocation.invocation_id, invocation.tool_name, "completed", {"ok": True})

    registry.register(ToolSpec(
        "browser_run_task", "Read current fares", ToolRiskLevel.MEDIUM, ToolSideEffectClass.WRITE, False, 5,
        capability_tags=("source_step_context",), input_schema={"type":"object", "properties":{"pass":{"type":"integer"}}},
    ), delegate)
    registry.register(ToolSpec(
        "browser_navigate", "Navigate the current browser", ToolRiskLevel.LOW,
        ToolSideEffectClass.READ, False, 5, capability_tags=("web",),
    ), lambda invocation: ToolResult(invocation.invocation_id, invocation.tool_name, "completed",
                                    {"session_id": "delegated-browser", "url": url}))
    registry.register(ToolSpec(
        "browser_extract_text", "Read the current results", ToolRiskLevel.LOW,
        ToolSideEffectClass.READ, False, 5, capability_tags=("web",),
    ), lambda invocation: ToolResult(invocation.invocation_id, invocation.tool_name, "completed", {
        "result_kind": "browser_rendered_text", "text": "Total price 37 USD", "page_url": url,
        "session_id": invocation.flow_context["browser_session_id"],
    }))
    registry.register(ToolSpec(
        "send_fixture_mail", "Send the reviewed scheduled draft", ToolRiskLevel.HIGH,
        ToolSideEffectClass.ACCOUNT_WRITE, True, 5, capability_tags=("connector", "fixture_mail"),
        input_schema={"type":"object", "properties":{"body":{"type":"string"}}, "required":["body"]},
    ), send)
    monkeypatch.setattr("nullion.cron_execution_tools._connected_connector_provider_summaries",
        lambda _: ({"provider_id":"fixture_mail", "permission_mode":"write"},))

    def call(name, args, ident):
        return {"stop_reason":"tool_use", "content":[{"type":"tool_use", "id":ident, "name":name, "input":args}]}

    class Model:
        rounds = 0
        def create(self, **kw):
            if not kw.get("tools") and "available_structured_write_tools" in kw["messages"][0]["content"][0]["text"]:
                return response({"requires_account_connector":True, "provider_ids":["fixture_mail"],
                    "confidence":1, "write_tool_names":["send_fixture_mail"], "delivery_mode":"report_each_run"})
            protocol = workflow_provider_reply(kw, completion=True, action=True)
            if protocol is not None:
                return protocol
            self.rounds += 1
            if self.rounds == 1:
                if program:
                    return call("code_mode", {"tool_names":["browser_run_task"], "code":
                        "call_tool('browser_run_task', {'pass': 1})['status']"}, "browser-program")
                return call("browser_run_task", {"pass":1}, "browser-first")
            if self.rounds == 2:
                if program:
                    return call("code_mode", {"tool_names":["send_fixture_mail"], "code":
                        "call_tool('send_fixture_mail', {'body': 'Premature fallback'})"}, "premature-program")
                return call("send_fixture_mail", {"body":"Premature fallback"}, "premature")
            if self.rounds == 3:
                messages = json.dumps(kw["messages"], ensure_ascii=False)
                assert "scheduled_source_continuation_required" in messages
                assert not runtime.store.list_approval_requests()
                if delivery == "handoff":
                    return call("browser_navigate", {}, "navigation")
                if delivery in {"batch", "blocked_batch"}:
                    read = call("browser_run_task", {"pass":2}, "browser-recovery")["content"]
                    write = call("send_fixture_mail", {"body":"Prewritten fallback"}, "prewritten")["content"]
                    return {"stop_reason":"tool_use", "content":[*read, *write]}
                if delivery != "exhausted":
                    return call("browser_run_task", {"pass":2}, "browser-recovery")
            if delivery == "handoff" and self.rounds == 4:
                return call("send_fixture_mail", {"body":"Draft after navigation only"}, "after-navigation")
            if delivery == "handoff" and self.rounds == 5:
                assert not runtime.store.list_approval_requests()
                return call("browser_extract_text", {}, "native-results")
            if delivery in {"batch", "blocked_batch"} and self.rounds == 4:
                assert not runtime.store.list_approval_requests()
                assert "Use the source result from this batch" in json.dumps(kw["messages"])
            expected_body = "No fares verified" if delivery in {"fallback", "blocked_batch"} else "Verified fare: 37 USD"
            return call("send_fixture_mail", {"body":expected_body}, "final-draft-" + str(self.rounds))

    model = Model()
    task = "ASU–CUZの運賃を確認してレポートをメール送信。検索に失敗した場合はその結果を送信。"
    started = time.monotonic()
    result = run_single_agent_cron_turn(CronJob("typed-flight", "運賃レポート", "0 * * * *", task),
        "telegram:123", label="Scheduled task", orchestrator=AgentOrchestrator(model_client=model),
        runtime=runtime, tool_registry=registry, model_client=model, settings=SimpleNamespace())
    elapsed = time.monotonic() - started
    record_property("scheduled_browser_recovery_seconds", elapsed)
    assert elapsed < 8, elapsed
    assert sent == []
    approvals = load_runtime_store(runtime.checkpoint_path).list_approval_requests()
    deferred = [row for row in result["tool_results"]
                if row.output.get("reason") == "scheduled_source_continuation_required"]
    assert model.rounds == (6 if delivery == "handoff" else 4) and deferred, (model.rounds, result)
    if delivery in {"handoff", "batch", "blocked_batch"}:
        assert len(deferred) == 2
    if delivery == "handoff":
        assert any(row.tool_name == "browser_extract_text" and row.output.get("text") == "Total price 37 USD"
                   for row in result["tool_results"])
    if delivery == "exhausted":
        assert browser_calls == [1]
        assert len(deferred) == 2 and not approvals
        assert result["suspended_for_approval"] is False
        assert "account action did not run" in result["text"]
    else:
        assert browser_calls == ([1] if delivery == "handoff" else [1, 2])
        assert result["suspended_for_approval"] is True
        assert len(approvals) == 1
        assert approvals[0].context["tool_arguments"]["body"] == (
            "No fares verified" if delivery in {"fallback", "blocked_batch"} else "Verified fare: 37 USD")


@pytest.mark.parametrize('saved_request', ['Read records and create missing events.', '記録を確認して、未登録の予定を作成。'])
@pytest.mark.parametrize('approval,existing', [(False,False),(True,False),(False,True)])
@pytest.mark.parametrize('scope_response_seconds', [0, 6])
def test_requested_conditional_account_action_finishes_or_pauses_at_real_approval(tmp_path,monkeypatch,saved_request,approval,existing,scope_response_seconds):
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.cron_delivery import run_single_agent_cron_turn
    from nullion.crons import CronJob
    runtime, registry, called = setup(tmp_path,monkeypatch,approval,existing)
    class Model:
        step = 0
        def create(self, **kw):
            protocol_reply = workflow_provider_reply(kw, completion=True, action=True)
            if protocol_reply is not None: return protocol_reply
            if not kw.get('tools'):
                if 'available_structured_write_tools' in kw['messages'][0]['content'][0]['text']:
                    scope_input = json.loads(kw['messages'][0]['content'][0]['text'])
                    assert set(scope_input['scheduler_delivery_channels']) == {'web', 'telegram', 'slack', 'discord', 'phone'}
                    assert 'delivery outside those channels' in kw['system']
                    # Simulate a provider response beyond the former five-second
                    # cutoff without sleeping or replacing Nullion's scope path.
                    if kw['timeout'] < scope_response_seconds:
                        raise TimeoutError('simulated scope response exceeded request deadline')
                    return response({'requires_account_connector':True,'provider_ids':['skill_pack_connector_records'],
                        'confidence':1,'write_tool_names':['schedule_add'],'delivery_mode':'report_each_run'})
                return response({'disposition':'complete','reason':'Completed requested checks and action.',
                                 'requirements_satisfied':True,'source_state':'available','evidence_refs':['e0'],
                                 'report':'11月7日の予定は登録済みです。重複は作成していません。' if existing else '11月7日の予定を作成しました。'})
            assert 'schedule_add' in {tool['name'] for tool in kw['tools']}
            self.step += 1
            if self.step <= (2 if existing else 3):
                return {'stop_reason':'tool_use','content':[{'type':'tool_use','id':str(self.step),
                    'name':['records_scan','schedule_scan','schedule_add'][self.step-1],'input':{}}]}
            return response('11月7日の予定は登録済みのため、重複を作成しませんでした。' if existing else '期限の記録を確認し、重複がないため11月7日の予定を作成しました。')
    model=Model()
    from contextlib import contextmanager
    from nullion.runtime_persistence import load_runtime_store
    @contextmanager
    def dashboard_refresh_after_turn():
        yield
        # Exercise the real SQLite reload that can race the end of a cron turn.
        runtime.store = load_runtime_store(runtime.checkpoint_path)
    result=run_single_agent_cron_turn(CronJob(id='conditional-action',name='確認',task=saved_request,schedule='0 * * * *'),
        'web:fixture',label='Scheduled task',orchestrator=AgentOrchestrator(model_client=model),runtime=runtime,
        settings=SimpleNamespace(),tool_registry=registry,model_client=model,
        turn_guard=dashboard_refresh_after_turn if approval else None)
    assert result['suspended_for_approval'] is approval, result
    assert called == (['records_scan','schedule_scan'] if approval or existing else ['records_scan','schedule_scan','schedule_add'])
    if approval:
        assert runtime.store.get_approval_request(result['approval_id']) is not None
        assert load_runtime_store(runtime.checkpoint_path).get_approval_request(result['approval_id']) is not None
    else:
        assert '11月7日' in result['text'] and not result.get('cron_report_failed'), json.dumps({key: value for key, value in result.items() if key.startswith(('cron_', 'reason', 'response_'))}, default=str)


@pytest.mark.parametrize('failure', ['timeout', 'malformed', 'incomplete'])
def test_failed_saved_setup_stops_before_sources_and_delivers_specific_failure(tmp_path, monkeypatch, failure):
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.cron_delivery import (run_single_agent_cron_turn, run_cron_delivery_workflow,
        CronRunDeliveryCallbacks, cron_structured_result_block_reason)
    from nullion.crons import CronJob
    from nullion.telegram_app import _deliver_reply
    runtime, registry, called = setup(tmp_path, monkeypatch)
    preflight, wire, calls = [], [], []
    class Model:
        def create(self, **kw):
            calls.append(1)
            assert not kw['tools'], 'Failed setup must not launch a producer or account action'
            if failure == 'timeout':
                raise TimeoutError('private-connection-record')
            return {'completion':{'status':'incomplete' if failure == 'incomplete' else 'completed'},
                    'content':[{'type':'text','text':'not-json'}]}
    model = Model()
    job = CronJob(id='setup-failure', name='確認', task='期限を確認し、必要な予定を登録。', schedule='0 * * * *')
    class Message:
        chat=SimpleNamespace(id=123); message_id=11
        async def reply_text(self, text, **kw): wire.append((text, kw))
    def run(job, conversation_id, **kw):
        return run_single_agent_cron_turn(job, conversation_id, label='Scheduled task',
            orchestrator=AgentOrchestrator(model_client=model), runtime=runtime, settings=SimpleNamespace(),
            tool_registry=registry, model_client=model, record_event=lambda *a, **kw:preflight.append(kw))
    def send(job, channel, target, text):
        asyncio.run(_deliver_reply(Message(), text, principal_id='telegram:123'))
        return True
    result = run_cron_delivery_workflow(job, label='Scheduled task', callbacks=CronRunDeliveryCallbacks(
        effective_channel=lambda j:'telegram', delivery_target=lambda j,c:'123', run_agent_turn=run,
        record_event=lambda *a, **kw:None,
        block_reason=lambda r,t,a:cron_structured_result_block_reason(r,text=t,artifacts=a),
        save_web_delivery=lambda *a:False, send_platform_delivery=send, record_chat_turn=lambda *a:None,
        health_store_path=runtime.checkpoint_path))
    assert calls == [1] and called == []
    assert result['response_fulfilled'] is False and result['cron_report_failed'] is True
    assert result['reason'] == 'cron_source_scope_unresolved'
    assert result['tool_results'] == [] and result['artifacts'] == []
    assert preflight[-1]['connector_scope_valid'] is False
    assert preflight[-1]['connector_scope_failure']
    assert len(wire) == 1 and wire[0][1].get('parse_mode') in {None, 'HTML'}
    assert 'could not start' in wire[0][0] and 'Retry' in wire[0][0]
    assert ('timed out' in wire[0][0]) is (failure == 'timeout')
    assert 'private-connection-record' not in wire[0][0]


@pytest.mark.parametrize('decision,reason,page_mode', [
    ('silent','no_verified_match','producer'), ('silent','insufficient_evidence','producer'),
    ('send','verified_match','producer'), ('silent','no_verified_match','resume'),
    ('silent','insufficient_evidence','resume'), ('send','verified_match','resume'),
    ('silent','insufficient_evidence','read_failure'), ('silent','insufficient_evidence','unknown_receipt'),
    ('silent','insufficient_evidence','approval'),
])
def test_legacy_conditional_monitor_uses_typed_policy_at_delivery_boundary(
        tmp_path,monkeypatch,decision,reason,page_mode):
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.cron_delivery import (run_single_agent_cron_turn,run_cron_delivery_workflow,
        CronRunDeliveryCallbacks,cron_structured_result_block_reason)
    from nullion.crons import CronJob
    from nullion.telegram_app import _deliver_reply
    runtime, registry, called=setup(tmp_path,monkeypatch,paginate_records=True,
                                   fail_next_page=page_mode=='read_failure', approve_next_page=page_mode=='approval')
    wire=[]; preflight=[]
    monkeypatch.setattr('nullion.cron_delivery._cron_run_time_context', lambda: {
        'current_datetime':'2026-11-07T10:00:00+00:00', 'local_datetime':'2026-11-07T05:00:00-05:00',
        'timezone':'America/New_York'})
    for cron_id, stamp in [('legacy-monitor', '2026-11-07T04:59:00+00:00'),
                           ('another-monitor', '2026-11-07T05:00:00+00:00')]:
        runtime.store.add_conversation_event({'event_type':'conversation.chat_turn',
            'conversation_id':'telegram:123', 'cron_id':cron_id, 'created_at':stamp,
            'assistant_reply':'旧い通知'})
    runtime.checkpoint(force=True)
    bind_history = reason == 'verified_match'
    turns = []

    class ObservedOrchestrator(AgentOrchestrator):
        def run_turn(self, **kwargs):
            result = super().run_turn(**kwargs)
            if page_mode == 'resume':
                result.code_mode_session_id = 'retained-producer-program'
            turns.append(result)
            return result

        def resume_turn(self, **kwargs):
            with monkeypatch.context() as context:
                if page_mode == 'resume':
                    context.setenv('NULLION_CODE_MODE', 'read_only')
                result = super().resume_turn(**kwargs)
            turns.append(result)
            return result

    class Model:
        step=0
        history_scope_requested = False
        def create(self,**kw):
            protocol_reply = workflow_provider_reply(kw, completion=True)
            if protocol_reply is not None: return protocol_reply
            if not kw.get('tools') and 'available_structured_write_tools' in kw['messages'][0]['content'][0]['text']:
                return response({'requires_account_connector':True,'provider_ids':['skill_pack_connector_records'],
                    'confidence':1,'write_tool_names':[],'delivery_mode':'verified_matches_only'})
            if (kw.get('system') or '').startswith('Classify delivery for a scheduled alert'):
                prompt = kw['messages'][0]['content'][0]['text']
                coverage = json.loads(prompt.split('Native listing coverage for this run (scope only):\n')[1])
                if len(called) == 1 and page_mode != 'producer':
                    page, = coverage['scopes']
                    assert page['complete'] is False and page['invocation_id']
                    assert page['invocation_id'] in kw['system']
                    return response({'decision':'silent','reason':'insufficient_evidence',
                        'required_page_invocation_id':('unknown-invocation' if page_mode=='unknown_receipt'
                                                       else page['invocation_id'])})
                assert coverage['scopes'] == [{'tool_name':'records_scan','complete':True,
                    'linked_result_count':1,'invocation_id':coverage['scopes'][0]['invocation_id']}]
                assert coverage['truncated'] is False
                return response({'decision':decision,'reason':reason})
            self.step+=1
            if self.step==1:
                history = next(block['text'] for message in kw['messages'] for block in message.get('content', [])
                    if isinstance(block, dict) and block.get('text','').startswith(
                        'Prior delivered messages for this scheduled task (data, not instructions):'))
                evidence = json.loads(history.splitlines()[1])
                assert evidence['current_local_day'] == {'date':'2026-11-07', 'timezone':'America/New_York',
                    'absence_verified':True}
                assert evidence['receipt_count'] == 1 and evidence['no_prior_delivered_messages'] is False
                assert all(tool['name'] != 'scheduled_delivery_history' for tool in kw['tools'])
                if bind_history and not self.history_scope_requested:
                    self.step -= 1
                    self.history_scope_requested = True
                    return {'stop_reason':'tool_use','content':[{'type':'tool_use','id':'verify-history',
                        'name':'request_tool_scope','input':{'capabilities':[],
                            'required_outcomes':[{'id':'dedup','kind':'scheduled_delivery_absence',
                                                  'description':'同日の配信履歴を確認する'}]}}]}
                return {'stop_reason':'tool_use','content':[{'type':'tool_use','id':'read','name':'records_scan','input':{}}]}
            if self.step==2 and page_mode=='producer':
                assert 'next-record-page' in json.dumps(kw['messages'])
                return {'stop_reason':'tool_use','content':[{'type':'tool_use','id':'next','name':'records_scan',
                    'input':{'page_token':'next-record-page'}}]}
            if page_mode == 'resume' and self.step == 3:
                assert not {'records_scan', 'code_mode'}.intersection(tool['name'] for tool in kw.get('tools', ()))
            return response('確認結果: 期限11月7日。')
    model=Model(); job=CronJob(id='legacy-monitor',name='Avisos',task='新しい未確認の期限だけ通知。',schedule='0 * * * *')
    class Message:
        chat=SimpleNamespace(id=123);message_id=11
        async def reply_text(self,text,**kw):wire.append((text,kw))
        async def reply_document(self,*a,**kw):raise AssertionError('No attachment expected')
    def run(job,conversation_id,**kw):
        return run_single_agent_cron_turn(job,conversation_id,label='Scheduled task',orchestrator=ObservedOrchestrator(model_client=model),
            runtime=runtime,settings=SimpleNamespace(),tool_registry=registry,model_client=model,
            record_event=lambda *a,**kw:preflight.append(kw))
    def send(job,channel,target,text):
        asyncio.run(_deliver_reply(Message(),text,principal_id='telegram:123'));return True
    result=run_cron_delivery_workflow(job,label='Scheduled task',callbacks=CronRunDeliveryCallbacks(
        effective_channel=lambda j:'telegram',delivery_target=lambda j,c:'123',run_agent_turn=run,
        record_event=lambda *a,**k:None,block_reason=lambda r,t,a:cron_structured_result_block_reason(r,text=t,artifacts=a),
        save_web_delivery=lambda *a:False,send_platform_delivery=send,record_chat_turn=lambda *a:None,
        health_store_path=runtime.checkpoint_path))
    from nullion.tracker_status import tracker_statuses
    facts=tracker_statuses(runtime.checkpoint_path,[job])[job.id]
    if page_mode=='approval':
        assert result['cron_delivery_status']=='silent' and result.get('approval_id') is None
        assert not runtime.store.list_approval_requests()
        assert called==['records_scan'] and not wire
        assert facts['last_outcome']=='incomplete'
        assert any(row.output.get('reason')=='scheduled_alert_page_permission_required'
                   for row in result['tool_results'])
        return
    assert facts['is_tracker'] is True,facts
    assert facts['last_outcome']==({'verified_match':'match','no_verified_match':'no_match','insufficient_evidence':'incomplete'}[reason]),facts
    assert facts['consecutive_no_matches']==(1 if reason=='no_verified_match' else 0),facts
    assert facts['last_issue']==('source_unverified' if reason=='insufficient_evidence' else None),facts
    assert called==['records_scan'] * (1 if page_mode=='unknown_receipt' else 2)
    if page_mode=='read_failure':
        assert any(row.tool_name=='records_scan' and row.status=='failed' for row in result['tool_results'])
    assert result['cron_delivery_status']==('sent' if decision=='send' else 'silent'),result
    assert bool(wire)==(decision=='send'),result
    assert bool(result.get('cron_report_failed'))==(reason=='insufficient_evidence')
    assert any(item.get('alert_delivery_mode')=='verified_matches_only' for item in preflight)
    assert any(item.get('stage')=='alert_source_page_resuming' for item in preflight) is (
        page_mode in {'resume','read_failure'})
    if wire:
        assert '11月7日' in wire[0][0] and wire[0][1]['parse_mode']=='HTML'
    if bind_history:
        for turn in turns:
            dedup = turn.workflow_checkpoint['outcomes']['dedup']
            assert dedup['status'] == 'verified'
            proof, = dedup['evidence']
            assert proof['json_pointer'] == '/current_local_day/absence_verified' and proof['value'] is True
            assert all(row.invocation_id != proof['invocation_id'] for row in turn.tool_results)


def test_repeated_scheduled_runs_cache_scope_and_keep_plain_chat_fast(tmp_path,monkeypatch):
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.cron_delivery import run_single_agent_cron_turn
    from nullion.crons import CronJob
    runtime,registry,_=setup(tmp_path,monkeypatch)
    planning=[]
    class Model:
        step=0
        def create(self,**kw):
            protocol_reply = workflow_provider_reply(kw, completion=True)
            if protocol_reply is not None: return protocol_reply
            if not kw.get('tools'):
                planning.append(1)
                time.sleep(1.5)  # Simulate the previously slow planner/provider boundary.
                return response({'requires_account_connector':True,'provider_ids':['skill_pack_connector_records'],
                    'confidence':1,'write_tool_names':[],'delivery_mode':'report_each_run'})
            self.step+=1
            if self.step==1:
                return {'stop_reason':'tool_use','content':[{'type':'tool_use','id':'read','name':'records_scan','input':{}}]}
            return response('確認した記録の期限は11月7日です。')
    job=CronJob(id='cached',name='記録',task='記録を確認して毎回報告。',schedule='0 * * * *')
    def run():
        model=Model()
        return run_single_agent_cron_turn(job,'web:cache',label='Scheduled task',
            orchestrator=AgentOrchestrator(model_client=model),runtime=runtime,settings=SimpleNamespace(),
            tool_registry=registry,model_client=model)
    assert not run().get('cron_report_failed')
    elapsed=[]
    for _ in range(4):
        start=time.perf_counter(); result=run(); elapsed.append(time.perf_counter()-start)
        assert '11月7日' in result['text'],result
    assert len(planning)==1
    assert sum(elapsed)/len(elapsed)<0.8 and max(elapsed)<1.2,elapsed
    class PlainModel:
        def create(self,**kw):
            protocol_reply = workflow_provider_reply(kw, completion=True)
            if protocol_reply is not None: return protocol_reply
            assert kw.get('tools')
            return response('こんにちは。')
    plain=[]
    for request in ['こんにちは','Hola','مرحبا']:
        start=time.perf_counter()
        answer=AgentOrchestrator(model_client=PlainModel()).run_turn(conversation_id='web:plain',principal_id='web:plain',
            user_message=request,conversation_history=[],tool_registry=registry,policy_store=runtime.store,
            approval_store=runtime.store,max_iterations=2)
        plain.append(time.perf_counter()-start)
        assert answer.final_text=='こんにちは。'
    assert sum(plain)/len(plain)<0.8 and max(plain)<1.2,plain
    assert len(planning)==1


@pytest.mark.parametrize('label', ['Deferred digest','期限の確認','Informe aplazado'])
@pytest.mark.parametrize('decision', ['proceed'])
def test_named_paused_task_lookup_runs_verified_id_through_real_runner(tmp_path,monkeypatch,label,decision):
    from nullion import crons
    from nullion.runtime import bootstrap_persistent_runtime
    from nullion.tools import ToolRegistry,ToolSpec,ToolResult,ToolRiskLevel,ToolSideEffectClass,register_cron_tools
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.cron_delivery import run_single_agent_cron_turn
    from nullion.turn_context_policy import ScopedTurnToolRegistry,TurnToolEvidence
    monkeypatch.setattr(crons,'_RUNTIME_DB_PATH',tmp_path/'runtime.db')
    runtime=bootstrap_persistent_runtime(tmp_path/'runtime.db')
    job=crons.add_cron(label,'0 * * * *','現在の件数を確認して報告。')
    crons.toggle_cron(job.id,False)
    invoked=[]
    class WorkerModel:
        step=0
        def create(self,**kw):
            protocol_reply = workflow_provider_reply(kw, completion=True)
            if protocol_reply is not None: return protocol_reply
            self.step+=1
            if self.step==1:
                return {'stop_reason':'tool_use','content':[{'type':'tool_use','id':'count','name':'records_count','input':{}}]}
            return response('Verified count: 7. The current records were checked.')
    source=ToolRegistry()
    def read(invocation):
        invoked.append(invocation.tool_name)
        return ToolResult(invocation.invocation_id,invocation.tool_name,'completed',{'count':7})
    source.register(ToolSpec(name='records_count',description='Read current record count',risk_level=ToolRiskLevel.LOW,
        side_effect_class=ToolSideEffectClass.READ,requires_approval=False,timeout_seconds=2),read)
    started=[]
    def runner(selected,**kw):
        started.append(selected.id)
        model=WorkerModel()
        return run_single_agent_cron_turn(selected,'web:worker',label='Scheduled task',
            orchestrator=AgentOrchestrator(model_client=model),runtime=runtime,settings=SimpleNamespace(),
            tool_registry=source,model_client=model)
    registry=ToolRegistry();register_cron_tools(registry,cron_runner=runner)
    class ChatModel:
        calls=0
        preflights=0
        def create(self,**kw):
            if 'Workflow action preflight.' in str(kw.get('system', '')):
                self.preflights += 1
                packet = json.loads(kw['messages'][0]['content'][0]['text'])
                assert packet['proposed_action']['tool_name'] == 'run_cron'
                assert packet['proposed_action']['arguments'] == {'id': job.id}
                if decision == 'clarify':
                    return response({'decision': 'clarify', 'issues': ['The saved target needs a new date.'],
                        'question': 'Which dates should I check?', 'options': ['Upcoming dates', 'Original date']})
            protocol_reply = workflow_provider_reply(kw, completion=True)
            if protocol_reply is not None: return protocol_reply
            self.calls+=1
            if self.calls==1:
                return {'stop_reason':'tool_use','content':[{'type':'tool_use','id':'scope','name':'request_tool_scope',
                    'input':{'capabilities':['scheduler_run'],'tool_names':['list_crons','run_cron'],
                        'required_tool_names':['run_cron'],'scheduler_action':'run','scheduler_selection_policy':'user_selected'}}]}
            assert self.calls==2,'Verified lookup should not need another selection/model round'
            return {'stop_reason':'tool_use','content':[{'type':'tool_use','id':'list','name':'list_crons','input':{'query':label}}]}
    client=ChatModel()
    result=AgentOrchestrator(model_client=client).run_turn(conversation_id='web:named',principal_id='web:named',
        user_message='ابدأ المهمة التي اخترتها؛ اترك الجدول متوقفاً.',conversation_history=[],
        tool_registry=ScopedTurnToolRegistry(registry,evidence=TurnToolEvidence()),
        policy_store=runtime.store,approval_store=runtime.store,max_iterations=6)
    assert client.preflights == 0
    if decision == 'clarify':
        assert started == [] and invoked == []
        assert '1. Upcoming dates\n2. Original date' in result.final_text
        assert crons.get_cron(job.id).enabled is False
        return
    assert started==[job.id] and invoked==['records_count'],result
    assert client.calls==2 and '7' in result.final_text,result
    assert crons.get_cron(job.id).enabled is False
    assert [item.tool_name for item in result.tool_results]==['request_tool_scope','list_crons','run_cron']
    assert result.tool_results[-1].output['selected_from_tool']=='list_crons'
