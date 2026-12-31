from __future__ import annotations

from tests.workflow_provider_protocol import workflow_provider_reply
import json
import os
import time
from pathlib import Path

import pytest

pytestmark = pytest.mark.skipif(os.environ.get("NULLION_RUN_E2E") != "1", reason="Docker E2E only")


def text_response(text):
    return {"stop_reason": "end_turn", "content": [{"type": "text", "text": text}]}


def runtime_and_registry(tmp_path, monkeypatch):
    from nullion import crons
    from nullion.runtime import bootstrap_persistent_runtime
    from nullion.tools import build_default_tool_registry, register_cron_tools
    checkpoint = tmp_path / "runtime.db"
    monkeypatch.setattr(crons, "_RUNTIME_DB_PATH", checkpoint)
    runtime = bootstrap_persistent_runtime(checkpoint)
    registry = build_default_tool_registry(workspace_root=tmp_path, allowed_roots=[tmp_path])
    register_cron_tools(registry)
    return runtime, registry


def test_stopped_cron_preserves_diagnostics_without_repairing_or_reporting_failure(tmp_path, monkeypatch):
    from threading import Event
    from types import SimpleNamespace
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.crons import CronJob
    from nullion import cron_delivery
    from nullion.tools import ToolRegistry, ToolSpec, ToolRiskLevel, ToolSideEffectClass, ToolResult
    runtime, _ = runtime_and_registry(tmp_path, monkeypatch)
    registry = ToolRegistry()
    cancelled = Event()
    def handler(invocation):
        cancelled.set()
        return ToolResult(invocation.invocation_id, invocation.tool_name, 'completed', {'value': 37})
    registry.register(ToolSpec(name='source_read', description='Read source', risk_level=ToolRiskLevel.LOW,
        side_effect_class=ToolSideEffectClass.READ, requires_approval=False, timeout_seconds=2), handler)
    class Model:
        def create(self, **kwargs):
            auxiliary = workflow_provider_reply(kwargs)
            if auxiliary is not None:
                return auxiliary
            return {'stop_reason': 'tool_use', 'content': [{'type': 'tool_use', 'id': 'read',
                'name': 'source_read', 'input': {}}]}
    monkeypatch.setattr(cron_delivery, '_repair_cron_agent_final_text_if_needed',
        lambda *a, **k: pytest.fail('A cancelled execution entered report repair'))
    model = Model()
    result = cron_delivery.run_single_agent_cron_turn(
        CronJob(id='owned-stop', name='Stop acceptance', schedule='0 * * * *', task='確認して報告。'),
        'web:stop-acceptance', label='Manual scheduled task run', orchestrator=AgentOrchestrator(model_client=model),
        runtime=runtime, tool_registry=registry, settings=SimpleNamespace(), model_client=model,
        cancellation_checker=cancelled.is_set)
    assert result['cron_run_cancelled'] is True and result['reason'] == 'stopped_by_user'
    assert not result.get('cron_report_failed')
    assert len(result['tool_results']) == 1 and result['tool_results'][0].status == 'completed'
    from nullion.runtime_persistence import load_runtime_store
    terminal = next(row for row in load_runtime_store(runtime.checkpoint_path).list_conversation_events()
        if row.get('event_type') == 'conversation.cron_run')
    assert terminal['cancelled'] is True and terminal['report_failed'] is False


class DeleteCandidateClient:
    def __init__(self, target_id, request, authorized, *, use_code_mode=False):
        self.target_id, self.request, self.authorized = target_id, request, authorized
        self.use_code_mode = use_code_mode
        self.calls = []
        self.authorization_calls = 0

    def create(self, **kwargs):
        protocol_reply = workflow_provider_reply(kwargs, completion=True)
        if protocol_reply is not None: return protocol_reply
        self.calls.append(kwargs)
        if not kwargs.get("tools"):
            self.authorization_calls += 1
            payload = json.loads(kwargs["messages"][0]["content"][0]["text"])
            assert payload["candidate_action"] == "delete_cron"
            assert payload["user_request"] == self.request
            assert payload["target"]["id"] == self.target_id
            return text_response(json.dumps({"authorized": self.authorized, "target_id": self.target_id,
                                             "user_evidence": self.request}))
        if len(self.calls) == 1:
            arguments = {"id": self.target_id}
            name = "delete_cron"
            if self.use_code_mode:
                assert "code_mode" in {tool["name"] for tool in kwargs["tools"]}
                arguments = {"tool_names": [name], "code": f"call_tool({name!r}, {arguments!r})"}
                name = "code_mode"
            return {"stop_reason": "tool_use", "content": [{"type": "tool_use", "id": "delete-candidate",
                    "name": name, "input": arguments}]}
        return text_response("対象のタスクを削除しました。" if self.authorized else "削除せずに修正を続けます。")


@pytest.mark.parametrize("user_prompt", ["The cron still produced the same html", "同じHTMLが出ました"])
def test_complaint_blocks_real_delete_and_creates_no_approval(tmp_path, monkeypatch, user_prompt):
    from nullion import crons
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.runtime_persistence import load_runtime_store
    runtime, registry = runtime_and_registry(tmp_path, monkeypatch)
    job = crons.add_cron("Market report", "0 12 * * 1-5", "価格を緑と赤で表示")
    client = DeleteCandidateClient(job.id, user_prompt, False)
    result = AgentOrchestrator(model_client=client).run_turn(
        conversation_id="telegram:123", principal_id="telegram_chat", user_message=user_prompt,
        conversation_history=[], tool_registry=registry, policy_store=runtime.store,
        approval_store=runtime.store, max_iterations=3,
    )
    assert crons.get_cron(job.id).task == job.task
    assert result.suspended_for_approval is False
    assert any(r.output.get("reason") == "scheduler_delete_not_user_authorized" for r in result.tool_results), result.tool_results
    assert runtime.store.list_approval_requests() == []
    assert load_runtime_store(tmp_path / "runtime.db").list_approval_requests() == []
    assert result.final_text


def test_intentional_delete_has_named_approval_and_keeps_job_pending(tmp_path, monkeypatch):
    from nullion import crons
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.telegram_app import _approval_card_text
    runtime, registry = runtime_and_registry(tmp_path, monkeypatch)
    job = crons.add_cron("Daily Pre-Market Stock Research", "0 12 * * 1-5", "価格を緑と赤で表示")
    request = "Daily Pre-Market Stock Researchを削除"
    result = AgentOrchestrator(model_client=DeleteCandidateClient(job.id, request, True)).run_turn(
        conversation_id="telegram:123", principal_id="telegram_chat", user_message=request,
        conversation_history=[], tool_registry=registry, policy_store=runtime.store,
        approval_store=runtime.store, max_iterations=3,
    )
    assert result.suspended_for_approval is True, result.tool_results
    approval = runtime.store.get_approval_request(result.approval_id)
    card = _approval_card_text(approval)
    assert job.name in card and "Schedule: " in card and job.id not in card
    assert "stops all future scheduled runs" in card
    assert crons.get_cron(job.id) is not None


@pytest.mark.parametrize(("decision_mode", "use_code_mode", "revoke_exact_grant", "authorization_calls"), [
    ("once", False, False, 1), ("always", False, False, 2),
    ("once", True, False, 1), ("once", True, True, 1), ("legacy_exact", True, False, 1),
])
def test_delete_resume_only_reuses_exact_approval_intent(tmp_path, monkeypatch,
        decision_mode, use_code_mode, revoke_exact_grant, authorization_calls):
    from dataclasses import replace
    import sqlite3
    from nullion import crons
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.approvals import create_permission_grant

    runtime, registry = runtime_and_registry(tmp_path, monkeypatch)
    job = crons.add_cron("対象のタスク", "0 12 * * *", "価格を表示")
    unrelated = crons.add_cron("別のタスク", "0 15 * * *", "結果を表示")
    request = "対象のタスクを完全に削除してください。"
    monkeypatch.setenv("NULLION_CODE_MODE", "on" if use_code_mode else "off")

    client = DeleteCandidateClient(job.id, request, True, use_code_mode=use_code_mode)
    runner = AgentOrchestrator(model_client=client)
    principal = "telegram_chat"
    options = {
        "conversation_id": "telegram:123",
        "principal_id": principal,
        "user_message": request,
        "tool_registry": registry,
        "policy_store": runtime.store,
        "approval_store": runtime.store,
        "max_iterations": 3,
    }
    first = runner.run_turn(**options, conversation_history=[])
    assert first.suspended_for_approval
    suspended = runtime.store.get_suspended_turn(first.approval_id)
    assert crons.get_cron(job.id) is not None

    if decision_mode == "legacy_exact":
        approval = runtime.store.get_approval_request(first.approval_id)
        runtime.store.add_approval_request(replace(approval, context={
            **approval.context, "tool_permission_scope": "exact_invocation",
        }))
    runtime.approve_approval_request(first.approval_id, principal_id=principal,
        permissions=["tool:delete_cron"], decision_mode="always" if decision_mode == "legacy_exact" else decision_mode)
    if revoke_exact_grant:
        grant = next(grant for grant in runtime.store.list_permission_grants() if grant.approval_id == first.approval_id)
        runtime.revoke_permission_grant(grant.grant_id)
        runtime.store.add_permission_grant(create_permission_grant(
            approval_id="standing-fixture", principal_id=principal,
            permission="tool:delete_cron", granted_by="fixture"))
    final = runner.resume_turn(**options, messages_snapshot=suspended.messages_snapshot,
        suspended_tool_calls=suspended.pending_tool_calls, previous_result=first)

    assert client.authorization_calls == authorization_calls
    assert crons.get_cron(unrelated.id) is not None
    if revoke_exact_grant:
        assert crons.get_cron(job.id) is not None
        assert any(result.tool_name == "delete_cron" and
                   result.output.get("reason") == "approval_no_longer_active" for result in final.tool_results)
        return
    receipts = [result.output["action_receipt"] for result in final.tool_results
                if result.tool_name == "delete_cron" and result.status == "completed"]
    assert [receipt["object_id"] for receipt in receipts] == [job.id]
    assert final.final_text and "対象のタスク" in final.final_text
    assert crons.get_cron(job.id) is None
    if decision_mode != "always":
        with sqlite3.connect(runtime.checkpoint_path) as conn:
            claim = conn.execute("SELECT approval_id FROM approval_resume_claims WHERE approval_id = ?",
                ("tool-use:" + first.approval_id,)).fetchone()
        assert claim is not None


def test_plain_turn_latency_with_scheduler_installed_avoids_delete_classifier(tmp_path, monkeypatch):
    from nullion import crons
    from nullion.agent_orchestrator import AgentOrchestrator
    runtime, registry = runtime_and_registry(tmp_path, monkeypatch)
    crons.add_cron("Installed report", "0 12 * * 1-5", "価格を緑と赤で表示")

    class Client:
        def __init__(self):
            self.calls = 0
            self.classifier_calls = 0

        def create(self, **kwargs):
            protocol_reply = workflow_provider_reply(kwargs, completion=True)
            if protocol_reply is not None: return protocol_reply
            self.calls += 1
            if not kwargs.get("tools"):
                self.classifier_calls += 1
                time.sleep(0.4)  # Previously slow optional dependency must stay off this path.
            return text_response("こんにちは。")

    elapsed = []
    for request in ["こんにちは", "Hola", "مرحبا", "Bonjour", "नमस्ते"]:
        client = Client()
        started = time.perf_counter()
        result = AgentOrchestrator(model_client=client).run_turn(
            conversation_id="telegram:123", principal_id="telegram_chat", user_message=request,
            conversation_history=[], tool_registry=registry, policy_store=runtime.store,
            approval_store=runtime.store, max_iterations=2,
        )
        elapsed.append(time.perf_counter() - started)
        assert result.final_text == "こんにちは。"
        assert client.calls == 1 and client.classifier_calls == 0
    assert sum(elapsed) / len(elapsed) < 0.25, elapsed
    assert sorted(elapsed)[-1] < 0.4, elapsed


def _monitor_completion_response(kwargs):
    system = kwargs.get('system', '')
    if system.startswith('You are a material-requirements planner'):
        payload = json.loads(kwargs['messages'][0]['content'][0]['text'])
        names = [row['name'] for row in payload['completed_current_turn_tools']
                 if row['name'] in {'web_fetch', 'browser_extract_text'}]
        return text_response(json.dumps({'all_material_requirements_enumerated': True,
            'material_requirements': [{'requirement': 'Verify matching current source records',
                'requirement_kind': 'fact', 'evidence_subject_id': 'monitor',
                'eligible_evidence_tool_names': names}]}))
    if system.startswith('You are a semantic completion reviewer'):
        payload = json.loads(kwargs['messages'][0]['content'][0]['text'])
        row = payload['material_requirement_contract'][0]
        ids = [r['invocation_id'] for r in payload['tool_evidence']
               if r['tool_name'] in row['eligible_evidence_tool_names'] and r['status'] == 'completed']
        assert ids
        return text_response(json.dumps({'disposition': 'complete',
            'all_material_requirements_enumerated': True, 'unresolved_requirements': [],
            'material_requirements': [{'requirement_id': row['requirement_id'],
                'requirement': row['requirement'], 'requirement_kind': row['requirement_kind'],
                'satisfied': True, 'draft_covered': True, 'evidence_invocation_ids': ids[-1:]}]}))
    return None


@pytest.mark.parametrize('source_tool', ['web_fetch', 'browser_extract_text'])
@pytest.mark.parametrize('transport_ok,repair_ok', [(True, True), (False, True), (True, False)])
def test_alert_checkpoint_changes_only_after_verified_report_delivery(tmp_path, monkeypatch, transport_ok, repair_ok, source_tool):
    from types import SimpleNamespace
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.cron_delivery import CronRunDeliveryCallbacks, run_single_agent_cron_turn, run_cron_delivery_workflow
    from nullion.tools import ToolRegistry, ToolSpec, ToolRiskLevel, ToolSideEffectClass, ToolResult, _build_file_write_handler
    runtime, _ = runtime_and_registry(tmp_path, monkeypatch)
    monkeypatch.setenv('NULLION_MEMORY_ENABLED','0')
    monkeypatch.setenv('NULLION_TASK_PLANNER_FEED_MODE','off')
    from nullion.workspace_storage import workspace_storage_roots_for_principal
    roots = workspace_storage_roots_for_principal('telegram:123')
    checkpoint=roots.scratch/'checkpoint.json'; checkpoint.write_text('{"reported": []}')
    source='Source heading\n'+'older unrelated listings '*180+'\n公演 at BASEMENT\nNovember 7, 22:30\nhttps://example.com/tickets\n'
    report='**公演 at BASEMENT**\nNovember 7, 22:30\nVerified upcoming event. Price unavailable.\n[Tickets](https://example.com/tickets)'
    from datetime import UTC, datetime
    from nullion.policy import BoundaryKind, GLOBAL_PERMISSION_PRINCIPAL, BoundaryPolicyRule, PolicyMode
    runtime.store.add_boundary_policy_rule(BoundaryPolicyRule(
        rule_id='source-fixture',principal_id=GLOBAL_PERMISSION_PRINCIPAL,kind=BoundaryKind.OUTBOUND_NETWORK,
        mode=PolicyMode.ALLOW,selector='*',created_by='fixture-user',created_at=datetime.now(UTC)))
    registry=ToolRegistry(filesystem_allowed_roots=(tmp_path,))
    registry.register(ToolSpec(name=source_tool,description='Public source read',risk_level=ToolRiskLevel.LOW,
                              side_effect_class=ToolSideEffectClass.READ,requires_approval=False,timeout_seconds=2),
                      lambda inv:ToolResult(inv.invocation_id,inv.tool_name,'completed',{'text':source}))
    registry.register(ToolSpec(name='file_write',description='Write checkpoint',risk_level=ToolRiskLevel.LOW,
                              side_effect_class=ToolSideEffectClass.WRITE,requires_approval=False,timeout_seconds=2),
                      _build_file_write_handler(workspace_root=tmp_path,allowed_roots=[tmp_path],include_principal_workspace=False))
    class Client:
        calls=0
        repairs=0
        def create(self,**kwargs):
            protocol_reply = workflow_provider_reply(kwargs, completion=True)
            if protocol_reply is not None: return protocol_reply
            if not kwargs.get('tools'):
                completion = _monitor_completion_response(kwargs)
                if completion is not None:
                    return completion
                system=kwargs.get('system','')
                if 'Classify delivery' in system:
                    return text_response(json.dumps({'decision':'send','reason':'verified_match'}))
                prompt=kwargs['messages'][0]['content'][0]['text']
                assert 'November 7' in prompt and 'https://example.com/tickets' in prompt
                self.repairs += 1
                if not repair_ok:
                    # A composer's pessimistic completion claim is not the
                    # delivery authority when independent evidence is valid.
                    # Exercise an actual failed composition protocol instead.
                    return text_response('{"requirements_satisfied":')
                return text_response(json.dumps({'requirements_satisfied':repair_ok,'source_state':'available',
                    'evidence_refs':['e0'],'report':report}))
            self.calls+=1
            if self.calls==1:
                return {'stop_reason':'tool_use','content':[{'type':'tool_use','id':'source','name':source_tool,'input':{'url':'https://example.com/'}}]}
            if self.calls==2:
                return {'stop_reason':'tool_use','content':[{'type':'tool_use','id':'write','name':'file_write','input':{'path':str(checkpoint),'content':'{"reported": ["event"]}'}}]}
            raise TimeoutError('Simulated provider failure after source and checkpoint')
    client=Client(); job=SimpleNamespace(id='alert',name='Monitor',task='新しい公演を通知。価格は取得できれば記載。',artifact_delivery_options={'alert_delivery_mode':'verified_matches_only'})
    events=[];sent=[];wire=[]
    import asyncio
    from nullion.telegram_app import _deliver_reply
    from nullion.cron_delivery import cron_structured_result_block_reason, record_cron_delivery_chat_turn
    class Message:
        chat=SimpleNamespace(id=123)
        message_id=701
        async def reply_text(self,text,**kwargs):
            wire.append((text,kwargs))
        async def reply_document(self,*args,**kwargs):
            raise AssertionError('An internal checkpoint must never be uploaded')
    def run(job,conv,**kwargs):
        result=run_single_agent_cron_turn(job,conv,label='Scheduled task',orchestrator=AgentOrchestrator(model_client=client),
            runtime=runtime,tool_registry=registry,settings=SimpleNamespace(enabled_skill_packs=()),model_client=client)
        assert json.loads(checkpoint.read_text())=={'reported':[]}
        return result
    def send(job,channel,target,text):
        assert json.loads(checkpoint.read_text())=={'reported':[]}
        sent.append(text)
        if transport_ok:
            asyncio.run(_deliver_reply(Message(),text,principal_id='telegram:123'))
        return transport_ok
    callbacks=CronRunDeliveryCallbacks(effective_channel=lambda j:'telegram',delivery_target=lambda j,c:'123',
        run_agent_turn=run,record_event=lambda kind,*a,**kw:events.append(kind),block_reason=lambda result,text,artifacts: cron_structured_result_block_reason(result,text=text,artifacts=artifacts),
        save_web_delivery=lambda *a:False,send_platform_delivery=send,
        record_chat_turn=lambda job,conv,channel,target,text:record_cron_delivery_chat_turn(runtime.store,job,
            conversation_id=conv,delivery_channel=channel,delivery_target=target,delivered_text=text))
    result=run_cron_delivery_workflow(job,label='Scheduled task',callbacks=callbacks)
    assert json.loads(checkpoint.read_text())=={'reported':['event'] if transport_ok and repair_ok else []}, result
    if repair_ok:
        assert any('November 7' in text for text in sent), result
        if transport_ok:
            assert any('<b>公演 at BASEMENT</b>' in text and '<a href="https://example.com/tickets">Tickets</a>' in text
                       and kwargs.get('parse_mode')=='HTML' for text,kwargs in wire)
            assert all('could not be completed' not in text for text,_ in wire)
            history=runtime.store.list_recent_conversation_events('telegram:123')
            assert any(row.get('cron_id')=='alert' and 'November 7' in row.get('assistant_reply','') for row in history)
            receipts=Path(os.environ['NULLION_DATA_DIR'])/'delivery_receipts.jsonl'
            assert json.loads(receipts.read_text().splitlines()[-1])['status']=='succeeded'
        assert all('MEDIA:' not in text and 'checkpoint.json' not in text for text in sent)
        write = next(row for row in result['tool_results'] if row.tool_name == 'file_write')
        assert write.output['path'] == str(checkpoint)
        assert write.output['artifact_descriptors'][0]['role'] == 'source'
    else:
        assert result.get('cron_report_failed'), result
    assert bool('cron.delivery.sent' in events)==(transport_ok and repair_ok)
    if not repair_ok:
        assert result['cron_delivery_status'] == 'silent'
        assert not sent and not wire
        assert client.repairs == 2


def test_file_write_invalid_bracketed_source_is_validation_not_handler_exception(tmp_path,monkeypatch):
    from nullion.tools import ToolInvocation
    runtime,registry=runtime_and_registry(tmp_path,monkeypatch)
    malformed=registry.invoke(ToolInvocation('invalid-reference','file_write','web:author',{
        'path':str(tmp_path/'report.html'),'content':'<!doctype html><html><body><a href="https://[missing-host/">Source</a></body></html>'}))
    assert malformed.status=='failed' and malformed.output['reason']=='placeholder_source_urls'
    assert 'Invalid IPv6 URL' not in str(malformed.error)
    valid=registry.invoke(ToolInvocation('valid-reference','file_write','web:author',{
        'path':str(tmp_path/'report.html'),'content':'<!doctype html><html><body><h1>観測</h1><p>29 visits</p><a href="https://source.test/record">Source</a></body></html>'}))
    assert valid.status=='completed',valid
    assert '29 visits' in Path(valid.output['path']).read_text()


def test_generated_source_code_does_not_apply_rendered_reference_validation(tmp_path,monkeypatch):
    from nullion.tools import ToolInvocation
    runtime,registry=runtime_and_registry(tmp_path,monkeypatch)
    code='endpoint_template = "https://[host]/record"\nprint(endpoint_template)\n'
    created=registry.invoke(ToolInvocation('source-template','file_write','web:author',{
        'path':str(tmp_path/'build_document.py'),'content':code}))
    assert created.status=='completed',created
    assert Path(created.output['path']).read_text()==code


def test_recovery_keeps_planned_conditional_action_and_normal_approval(tmp_path, monkeypatch):
    import sqlite3
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.tools import ToolRegistry, ToolSpec, ToolRiskLevel, ToolSideEffectClass, ToolResult
    from nullion.approvals import approve, create_permission_grant
    runtime, _ = runtime_and_registry(tmp_path, monkeypatch)
    registry = ToolRegistry(); writes = []
    registry.register(ToolSpec('observe', 'Read selected state', ToolRiskLevel.LOW, ToolSideEffectClass.READ, False, 2),
        lambda inv: ToolResult(inv.invocation_id, inv.tool_name, 'completed', {'needs_action': True, 'value': 7}))
    def save(inv):
        writes.append(inv.arguments['value'])
        return ToolResult(inv.invocation_id, inv.tool_name, 'completed', {'value': 7,
            'action_receipt': {'type': 'action_receipt', 'action': 'saved', 'object_type': 'record',
                'object_id': 'selected', 'summary': 'Saved selected record.'}})
    registry.register(ToolSpec('conditional_save', 'Save after condition and approval', ToolRiskLevel.HIGH,
        ToolSideEffectClass.WRITE, True, 2), save)
    class Provider:
        step = 0
        reviews = 0
        def create(self, **kw):
            system = str(kw.get('system') or '')
            if 'material-requirements planner' in system:
                packet = json.loads(kw['messages'][0]['content'][0]['text'])
                assert 'conditional_save' in {r['name'] for r in packet['current_turn_tool_catalog']}
            if 'semantic completion reviewer' in system:
                self.reviews += 1
                if self.reviews == 1:
                    return text_response(json.dumps({'disposition': 'retry', 'unresolved_requirements': ['The selected conditional action is not committed.'],
                        'retry_tool_names': ['observe']}))
            auxiliary = workflow_provider_reply(kw, completion=True, action=True)
            if auxiliary is not None: return auxiliary
            self.step += 1
            if self.step == 1:
                return {'stop_reason': 'tool_use', 'content': [{'type': 'tool_use', 'id': 'read', 'name': 'observe', 'input': {}}]}
            if self.step == 2:
                assert 'conditional_save' in {r['name'] for r in kw['tools']}
                return {'stop_reason': 'tool_use', 'content': [{'type': 'tool_use', 'id': 'save', 'name': 'conditional_save', 'input': {'value': 7}}]}
            return text_response('Saved the selected value: 7.')
    model = Provider(); runner = AgentOrchestrator(model_client=model)
    kwargs = dict(conversation_id='web:conditional', principal_id='web:conditional', user_message='状態を確認し、必要なら選択した項目を保存。',
        tool_registry=registry, policy_store=runtime.store, approval_store=runtime.store, max_iterations=6,
        tool_flow_context={'planned_action_tool_names': ['conditional_save']})
    first = runner.run_turn(**kwargs, conversation_history=[])
    assert first.suspended_for_approval and not writes, first
    request = runtime.store.get_approval_request(first.approval_id)
    runtime.store.add_approval_request(approve(request, decided_by='fixture'))
    runtime.store.add_permission_grant(create_permission_grant(approval_id=first.approval_id, principal_id='web:conditional',
        permission='tool:conditional_save', granted_by='fixture'))
    final = runner.resume_turn(**kwargs, messages_snapshot=runtime.store.get_suspended_turn(first.approval_id).messages_snapshot, previous_result=first)
    assert writes == [7] and final.response_fulfilled is True, final
