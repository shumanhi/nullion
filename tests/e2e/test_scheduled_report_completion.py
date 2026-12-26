from __future__ import annotations

from tests.workflow_provider_protocol import workflow_provider_reply, fixture_source_plan, fixture_source_assessment
import asyncio
import json
import os
import sqlite3
import sys
import time
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace

import pytest

pytestmark = pytest.mark.skipif(os.environ.get('NULLION_RUN_E2E') != '1', reason='Container E2E only')


def text_response(text):
    return {'stop_reason': 'end_turn', 'content': [{'type': 'text', 'text': text}]}


def tool_response(name, arguments):
    return {'stop_reason': 'tool_use', 'content': [{'type': 'tool_use', 'id': name+'-call', 'name': name, 'input': arguments}]}


def report_layout_review(kwargs, required_fragment):
    """Script the external reviewer's content correction, leaving the owner real."""
    if 'semantic completion reviewer' not in (kwargs.get('system') or ''):
        return None
    packet = json.loads(kwargs['messages'][0]['content'][0]['text'])
    response = workflow_provider_reply(kwargs, completion=True)
    decision = json.loads(response['content'][0]['text'])
    if required_fragment not in packet['draft_final_response']:
        decision.update(disposition='retry', retry_tool_names=[],
            unresolved_requirements=['Compose the requested report from all retained source checks.'])
        for row in decision['material_requirements']:
            row.update(satisfied=True, draft_covered=False)
    return text_response(json.dumps(decision))


def setup_runtime(tmp_path, monkeypatch):
    from nullion import crons, chat_store
    from nullion.runtime import bootstrap_persistent_runtime
    checkpoint = tmp_path/'runtime.db'
    monkeypatch.setattr(crons, '_RUNTIME_DB_PATH', checkpoint)
    monkeypatch.setenv('NULLION_HOME', str(tmp_path/'home'))
    monkeypatch.setenv('NULLION_DATA_DIR', str(tmp_path/'data'))
    # Each app owns the history under its isolated home. A previous app's
    # singleton otherwise makes a silent run appear to have delivered a report.
    monkeypatch.setattr(chat_store, '_store', None)
    return bootstrap_persistent_runtime(checkpoint)


def telegram_boundary(monkeypatch, *, before_document=None):
    from nullion.telegram_entrypoint import _send_operator_telegram_delivery
    deliveries = []
    class Bot:
        def __init__(self, token): pass
        async def __aenter__(self): return self
        async def __aexit__(self, *args): pass
        async def send_message(self, chat_id, text, **kwargs):
            deliveries.append({'text': text, 'chat_id': chat_id})
            return SimpleNamespace(message_id=len(deliveries))
        async def send_document(self, chat_id, document, caption=None, **kwargs):
            if before_document is not None:
                before_document()
            deliveries.append({'bytes': document.read(), 'path': document.name, 'caption': caption, 'chat_id': chat_id})
            return SimpleNamespace(message_id=len(deliveries))
    import telegram as telegram_sdk
    monkeypatch.setattr(telegram_sdk, 'Bot', Bot)
    def send(job, channel, target, text, *, exact_artifact_paths=None, verified_artifact_digests=None):
        assert channel == 'telegram'
        return asyncio.run(_send_operator_telegram_delivery(
            'synthetic-token', target, text, principal_id='telegram:'+target,
            exact_artifact_paths=exact_artifact_paths, verified_artifact_digests=verified_artifact_digests,
        ))
    return deliveries, send


def test_scheduled_doctor_notice_reaches_telegram_with_task_name(tmp_path, monkeypatch):
    from nullion.agent_turn.telemetry import _notify_long_running_tool_loop
    from nullion.preferences import Preferences
    from nullion.tools import ToolResult

    setup_runtime(tmp_path, monkeypatch)
    monkeypatch.setattr("nullion.preferences.load_preferences", lambda: Preferences(emoji_level="minimal"))
    deliveries, send = telegram_boundary(monkeypatch)

    def deliver(conversation_id, text, **metadata):
        assert metadata["kind"] == "doctor_progress"
        return send(None, "telegram", conversation_id.split(":", 1)[1], text, exact_artifact_paths=())

    _notify_long_running_tool_loop(deliver, conversation_id="telegram:123", scheduled_task_name="Informe semanal",
        tool_results=[ToolResult(f"call-{i}", "code_mode", "completed", {}) for i in range(60)])

    notice, = deliveries
    assert str(notice["chat_id"]) == "123"
    assert notice["text"] == "🩺 Doctor is watching the scheduled task Informe semanal. It’s still active after 60 tool steps."


@pytest.mark.parametrize('mode', ['complete', 'complete_after_failed_probe', 'partial', 'unverified',
                                  'over_batch_limit', 'withheld', 'empty_manifest'])
def test_scheduled_manifest_owns_the_exact_telegram_uploads(tmp_path, monkeypatch, mode):
    from base64 import b64encode
    from PIL import Image
    from nullion.artifact_evidence import verified_html_delivery_variant
    from nullion.artifact_lifecycle import record_delivery_manifest
    from nullion.cron_delivery import (_CRON_RESPONSIVE_HTML_GUARD, CronRunDeliveryCallbacks,
        cron_delivery_block_reason, manual_cron_terminal_status_text, run_cron_delivery_workflow)
    from nullion.crons import CronJob
    from nullion.report_completion import bind_report_outcome, report_receipt_matches
    from nullion.tools import ToolResult

    setup_runtime(tmp_path, monkeypatch)
    if mode == 'over_batch_limit':
        monkeypatch.setenv('NULLION_MAX_AUTOMATIC_ATTACHMENT_BATCH', '2')
    root = tmp_path / 'workspaces' / 'workspace_admin' / 'artifacts'
    root.mkdir(parents=True)
    monkeypatch.setenv('NULLION_WORKSPACE_STORAGE_ROOT', str(root.parent.parent))
    asset = root / 'figure.png'
    Image.new('RGB', (2, 2), 'blue').save(asset)
    embedded, linked, data, draft = (root / name for name in
        ('preview.html', 'portable.html', 'data.csv', 'draft.csv'))
    embedded.write_text('<!doctype html><html><head></head><body><img src="data:image/png;base64,' +
        b64encode(asset.read_bytes()).decode() + '"></body></html>')
    linked.write_text('<!doctype html><html><head></head><img src="figure.png"></html>')
    assert linked.stat().st_size < 64
    assert verified_html_delivery_variant(linked) == 'linked'
    assert verified_html_delivery_variant(embedded) == 'embedded'
    data.write_text('value\n42\n')
    draft.write_text('value\nstale\n')
    selected = [str(p) for p in (embedded, linked, data, asset)]
    outputs = [ToolResult('produce', 'terminal_exec', 'completed', {
        'artifact_descriptors': [{'path': p, 'role': 'deliverable'} for p in [*selected, str(draft)]],
    })]
    if mode == 'complete_after_failed_probe':
        outputs.insert(0, ToolResult('alternate', 'terminal_exec', 'denied', {}, error='Alternate route denied'))
    record_delivery_manifest(outputs, [] if mode == 'empty_manifest' else selected, review_status='completed')
    expected = {p.name: p.read_bytes() for p in (embedded, linked, data, asset)}
    job = CronJob('artifact-fixture', '成果物', '* * * * *', '二種類のHTMLと表と画像を送信。',
        delivery_channel='telegram', delivery_target='123', html_image_delivery_mode='auto')
    complete = mode in {'complete', 'complete_after_failed_probe', 'over_batch_limit', 'empty_manifest'}
    producer = {'text': f'生成済み。\nMEDIA:{draft}', 'artifacts': selected, 'tool_results': outputs,
        'artifact_delivery_required': True, 'artifact_delivery_satisfied': complete,
        'response_fulfilled': complete, 'cron_report_request': job.task}
    if mode != 'unverified':
        producer['cron_report_content_receipt'] = bind_report_outcome(job.task,
            {'status': 'complete', 'content_status': 'complete'}, selected)
    if mode == 'withheld':
        producer['cron_failure_notice'] = True
        job.artifact_delivery_options['alert_delivery_mode'] = 'verified_matches_only'
    deliveries, send = telegram_boundary(monkeypatch)
    result = run_cron_delivery_workflow(job, label='Manual scheduled task run', callbacks=CronRunDeliveryCallbacks(
        effective_channel=lambda job: job.delivery_channel, delivery_target=lambda job, channel: job.delivery_target,
        run_agent_turn=lambda *args, **kwargs: producer, record_event=lambda *args, **kwargs: None,
        block_reason=cron_delivery_block_reason, save_web_delivery=lambda *args: None, send_platform_delivery=send,
        silent_delivery_text=(lambda *args: 'No verified results.') if mode == 'withheld' else None))
    actual = {Path(entry['path']).name: entry['bytes'] for entry in deliveries if 'bytes' in entry}
    guard = _CRON_RESPONSIVE_HTML_GUARD.encode()
    guarded = mode in {'complete', 'complete_after_failed_probe', 'partial', 'over_batch_limit'}
    current = {p.name: p.read_bytes() for p in (embedded, linked, data, asset)}
    if guarded:
        for path in (embedded, linked):
            expected[path.name] = expected[path.name].replace(b'</head>', guard + b'</head>')
    assert current == expected
    if guarded:
        assert report_receipt_matches(job.task, result['cron_report_content_receipt'], selected)
        assert verified_html_delivery_variant(linked) == 'linked'
        assert verified_html_delivery_variant(embedded) == 'embedded'
    assert result['cron_delivery_status'] == ('failed' if mode in {'over_batch_limit', 'empty_manifest'} else 'sent'), result.get('reason')
    no_files = mode in {'unverified', 'over_batch_limit', 'withheld', 'empty_manifest'}
    assert actual == ({} if no_files else current), (result.get('execution_outcome'), deliveries)
    assert set(map(Path, result['execution_outcome']['artifacts_delivered'])) == (
        set() if no_files else set(map(Path, selected)))
    if mode == 'partial':
        assert result['execution_outcome']['status'] == 'partially_succeeded'
        assert 'Partial result' in manual_cron_terminal_status_text(job, result=result)
    if mode == 'complete_after_failed_probe':
        assert result['execution_outcome']['status'] == 'succeeded'
        assert result['execution_outcome']['completion_verified'] is True
        assert 'Result delivered to this chat.' in manual_cron_terminal_status_text(job, result=result)


@pytest.mark.parametrize('mode', ['unsafe', 'structured_block', 'partial', 'matches_only',
    'changed_at_send', 'changed_alert_at_send', 'missing_with_old_receipt', 'redacted_with_old_receipt', 'state_only_alert'])
def test_scheduled_telegram_replaces_unsafe_caption_and_preserves_verified_file(tmp_path, monkeypatch, mode):
    from nullion import cron_delivery
    from nullion.artifact_lifecycle import record_delivery_manifest
    from nullion.artifacts import artifact_root_for_principal
    from nullion.cron_delivery import CronRunDeliveryCallbacks, cron_delivery_block_reason, run_cron_delivery_workflow
    from nullion.crons import CronJob
    from nullion.report_completion import bind_report_outcome
    from nullion.tools import ToolResult

    setup_runtime(tmp_path, monkeypatch)
    deliveries, send = telegram_boundary(monkeypatch)
    root = artifact_root_for_principal('telegram:2222')
    root.mkdir(parents=True, exist_ok=True)
    path = root / ('reminder-state.json' if mode == 'state_only_alert' else 'deadlines.csv')
    verified_bytes = b'{"checked": true}' if mode == 'state_only_alert' else b'deadline\n2028-04-09\n'
    path.write_bytes(verified_bytes)
    if mode in {'changed_at_send', 'changed_alert_at_send'}:
        verify_at_handoff = cron_delivery._verified_cron_delivery_state

        def rewrite_at_handoff(state, result, paths):
            path.write_bytes(b'deadline\n2028-04-10\n')
            return verify_at_handoff(state, result, paths)

        monkeypatch.setattr(cron_delivery, '_verified_cron_delivery_state', rewrite_at_handoff)
    internal_id = '19e4e04ed4b961f3'
    job = CronJob('caption-fixture', '期限', '* * * * *', '期限の表を添付。',
        delivery_channel='telegram', delivery_target='2222')
    if mode in {'matches_only', 'changed_alert_at_send', 'state_only_alert'}:
        job.artifact_delivery_options['alert_delivery_mode'] = 'verified_matches_only'
    if mode == 'state_only_alert':
        job.task = '確認した期限だけ通知。'
    files = [str(path)]
    outputs = [ToolResult('produce', 'file_write', 'completed', {'path': str(path)}),
               ToolResult('account', 'email_search', 'completed', {'messages': [{'id': internal_id}]})]
    record_delivery_manifest(outputs, files, review_status='completed')
    receipt = {'status': 'partial', 'remaining_work': ['Verify the second deadline']} if mode == 'partial' else {
        'status': 'complete'}
    producer = {'text': f'Provider source Gmail id {internal_id}', 'artifacts': files, 'tool_results': outputs,
        'artifact_delivery_required': True, 'artifact_delivery_satisfied': True,
        'raw_tool_payload_blocked': mode == 'structured_block',
        'response_fulfilled': mode in {'unsafe', 'matches_only', 'changed_at_send'},
        'cron_report_request': job.task,
        'cron_report_content_receipt': bind_report_outcome(job.task, receipt, files)}
    if mode == 'state_only_alert':
        producer.update(text='確認済みの期限は4月9日です。', response_fulfilled=True,
            cron_alert_delivery_decision='send', artifact_delivery_required=False)
    if mode == 'changed_alert_at_send':
        producer.update(text='Verified deadline on April 9.', response_fulfilled=True,
            cron_alert_delivery_decision='send', response_presentation={'scheduled_report_files_verified': True})
    if mode == 'missing_with_old_receipt':
        job.artifact_delivery_options['required_artifact_extensions'] = ['.csv']
        producer.update(artifacts=[], artifact_delivery_satisfied=False, tool_results=[],
            cron_finalized_attachment_paths=files, cron_verified_attachment_caption_replaced=True,
            response_presentation={'scheduled_report_files_verified': True})
    if mode == 'redacted_with_old_receipt':
        producer.update(artifacts=[], artifact_delivery_required=False, artifact_delivery_satisfied=False,
            response_fulfilled=True, tool_results=[outputs[1]])

    result = run_cron_delivery_workflow(job, label='Scheduled task', callbacks=CronRunDeliveryCallbacks(
        effective_channel=lambda job: job.delivery_channel, delivery_target=lambda job, channel: job.delivery_target,
        run_agent_turn=lambda *args, **kwargs: producer, record_event=lambda *args, **kwargs: None,
        block_reason=cron_delivery_block_reason, save_web_delivery=lambda *args: None, send_platform_delivery=send))

    if mode in {'matches_only', 'changed_alert_at_send'}:
        assert not deliveries and result['cron_delivery_status'] == 'silent'
        assert result['execution_outcome']['status'] == 'failed'
    elif mode == 'state_only_alert':
        notice, = deliveries
        assert '4月9日' in notice['text'] and path.name not in notice['text']
        assert 'bytes' not in notice
        assert result['cron_delivery_status'] == 'sent'
        assert result['execution_outcome']['artifacts_delivered'] == []
        assert path.read_bytes() == verified_bytes
    elif mode == 'missing_with_old_receipt':
        notice, = deliveries
        assert 'could not create the required report file' in notice['text']
        assert result['reason'] == 'cron_required_artifact_missing'
        assert result['execution_outcome']['status'] == 'failed'
        assert result['execution_outcome']['artifacts_delivered'] == []
    elif mode == 'redacted_with_old_receipt':
        notice, = deliveries
        assert 'account message identifiers' in notice['text'] and internal_id not in notice['text']
        assert result['reason'] == 'cron_run_raw_tool_payload'
        assert result['cron_finalized_attachment_paths'] == ()
        assert result['execution_outcome']['artifacts_delivered'] == []
    elif mode == 'changed_at_send':
        notice, = deliveries
        assert 'changed after verification' in notice['text']
        assert result['execution_outcome']['status'] == 'failed'
        assert result['execution_outcome']['artifacts_delivered'] == []
    else:
        upload, = deliveries
        assert upload['bytes'] == verified_bytes and internal_id not in upload['caption']
        if mode == 'partial':
            assert 'Partial report attached' in upload['caption']
            assert result['cron_report_content_receipt']['remaining_work'] == ['Verify the second deadline', 'Chat summary']
        else:
            assert 'Report attached' in upload['caption']
        assert result['execution_outcome']['status'] == 'partially_succeeded'
        assert result['execution_outcome']['artifacts_delivered'] == files


def run_scheduled(job, client, runtime, registry, send, *, agent_conversation_id=None, record_chat_turn=None,
                  notify_approval_required=None):
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.cron_delivery import run_single_agent_cron_turn, run_cron_delivery_workflow, CronRunDeliveryCallbacks, cron_delivery_block_reason
    from nullion.events import make_event
    def record(event, job, channel, target, conversation_id, **extra):
        runtime.store.add_event(make_event(event, 'cron_scheduler', {'cron_id': job.id, 'channel': channel, **extra}))
    return run_cron_delivery_workflow(job, label='Scheduled task', callbacks=CronRunDeliveryCallbacks(
        effective_channel=lambda job: job.delivery_channel, delivery_target=lambda job, channel: job.delivery_target,
        run_agent_turn=lambda job, conversation, delivery_conversation_id=None: run_single_agent_cron_turn(job, conversation, label='Scheduled task',
            orchestrator=AgentOrchestrator(model_client=client), runtime=runtime, tool_registry=registry,
            settings=SimpleNamespace(enabled_skill_packs=()), record_event=record,
            delivery_conversation_id=delivery_conversation_id),
        record_event=record, block_reason=cron_delivery_block_reason,
        save_web_delivery=lambda *args: None, send_platform_delivery=send,record_chat_turn=record_chat_turn,
        notify_approval_required=notify_approval_required, health_store_path=runtime.checkpoint_path,
    ), agent_conversation_id=agent_conversation_id)


def _html_report_boundary(tmp_path, monkeypatch):
    from nullion.policy import BoundaryKind, GLOBAL_PERMISSION_PRINCIPAL, BoundaryPolicyRule, PolicyMode
    from nullion.tools import ToolRegistry, ToolRiskLevel, ToolSideEffectClass, ToolSpec, _build_file_write_handler

    runtime = setup_runtime(tmp_path, monkeypatch)
    runtime.store.add_boundary_policy_rule(BoundaryPolicyRule(
        rule_id="file-report-fixture", principal_id=GLOBAL_PERMISSION_PRINCIPAL,
        kind=BoundaryKind.FILESYSTEM_ACCESS, mode=PolicyMode.ALLOW, selector="*",
        created_by="fixture", created_at=datetime.now(UTC)))
    deliveries, send = telegram_boundary(monkeypatch)
    registry = ToolRegistry(filesystem_allowed_roots=(tmp_path,))
    registry.register(ToolSpec("file_write", "Write the report", ToolRiskLevel.LOW, ToolSideEffectClass.WRITE,
        False, 10, capability_tags=("local_files",), produced_artifact_extensions=(".html",),
        input_schema={"type":"object", "properties":{"path":{"type":"string"}, "content":{"type":"string"}},
                      "required":["path","content"]}), _build_file_write_handler(allowed_roots=(tmp_path,)))
    return runtime, registry, deliveries, send


@pytest.mark.parametrize(("different", "caption_names_both", "saved_role"), [
    (False, False, True), (False, True, False), (True, True, False),
])
def test_scheduled_html_copies_yield_one_verified_telegram_attachment(tmp_path, monkeypatch,
                                                                    different, caption_names_both, saved_role):
    from nullion import crons
    from nullion.artifacts import artifact_root_for_principal
    runtime, registry, deliveries, send = _html_report_boundary(tmp_path, monkeypatch)
    delivery_options = {"requires_attachment_delivery": True, "required_artifact_extensions": [".html"],
            "deliver_required_extensions_only": True, "required_artifact_content_tokens": ["料金"],
            "html_image_mode": "self_contained"}
    if saved_role:
        delivery_options["artifact_deliverables"] = [{"role": "file", "extension": ".html"}]
    job = crons.add_cron("料金の要約", "* * * * *", "検証した料金をまとめた自己完結型の HTML レポートを添付してください。",
        enabled=False, delivery_channel="telegram", delivery_target="2222", artifact_delivery_options=delivery_options)
    root = artifact_root_for_principal("telegram:2222")
    copies = [root / "copy-one.html", root / "copy-two.html"]
    report = '<!doctype html><html lang="ja"><head><meta charset="utf-8"><title>料金</title></head><body><h1>料金</h1><p>料金 42 円</p></body></html>'
    final_report = report.replace("42", "43") if different else report

    class Client:
        phase = 0
        selections = 0

        def create(self, **kwargs):
            if protocol := workflow_provider_reply(kwargs, completion=True):
                return protocol
            names = {tool["name"] for tool in kwargs.get("tools", [])}
            if names == {"select_artifact_delivery"}:
                self.selections += 1
                return tool_response("select_artifact_delivery", {
                    "status": "selected" if different else "none_ready",
                    "selected_ids": ["a1"] if different else [], "reason": "Choose a distinct revision."
                })
            if not names:
                return text_response(json.dumps({"requirements_satisfied": True, "html": ""}))
            self.phase += 1
            if self.phase == 1:
                return tool_response("request_tool_scope", {
                    "capabilities": ["local_files"], "tool_names": ["file_write"], "required_tool_names": ["file_write"],
                    "artifact_extensions": [".html"], "artifact_deliverables": [{"role": "file", "extension": ".html"}],
                    "research_effort": "standard"})
            if self.phase in {2, 3}:
                index = self.phase - 2
                reply = tool_response("file_write", {"path": str(copies[index]), "content": (report, final_report)[index]})
                reply["content"][0]["id"] = f"write-html-{index}"
                return reply
            caption = "料金のレポートを作成しました。"
            if caption_names_both:
                caption += "".join(f"\nMEDIA:{path}" for path in copies)
            return text_response(caption)

    client = Client()
    result = run_scheduled(job, client, runtime, registry, send)
    from nullion.artifact_lifecycle import delivery_manifest
    evidence = {
        key: result.get(key) for key in ("reason", "text", "artifacts", "artifact_delivery_satisfied",
            "cron_artifact_validation_errors", "cron_artifact_deliverables", "cron_missing_artifact_deliverables",
            "response_presentation", "cron_report_partial", "cron_report_content_receipt", "cron_source_verification_feedback")
    } | {"selection_calls": client.selections, "manifest": delivery_manifest(result["tool_results"])}
    assert result["response_fulfilled"] is True and result["cron_delivery_status"] == "sent", json.dumps(
        evidence, ensure_ascii=False, default=str)
    assert client.selections == int(different)
    uploads = [delivery for delivery in deliveries if "bytes" in delivery]
    assert len(uploads) == 1
    assert uploads[0]["bytes"] == Path(result["execution_outcome"]["artifacts_delivered"][0]).read_bytes()
    assert ("料金 43 円" if different else "料金 42 円").encode() in uploads[0]["bytes"]
    assert "料金のレポート" in "\n".join(item.get("caption", "") or item.get("text", "") for item in deliveries)
    assert len([row for row in result["tool_results"] if row.tool_name == "file_write" and row.status == "completed"]) == 2
    assert all(path.is_file() for path in copies)


@pytest.mark.parametrize('persist_ok', [True, False])
def test_web_scheduler_records_delivery_only_after_actual_chat_storage(tmp_path, monkeypatch, persist_ok):
    from fastapi.testclient import TestClient
    from nullion import crons, config, web_app, chat_store
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.config import NullionSettings
    from nullion.policy import BoundaryKind, GLOBAL_PERMISSION_PRINCIPAL, BoundaryPolicyRule, PolicyMode
    from nullion.tools import ToolRegistry, register_market_quote_tool
    runtime=setup_runtime(tmp_path,monkeypatch)
    runtime.store.add_boundary_policy_rule(BoundaryPolicyRule(rule_id='fixture-network',principal_id=GLOBAL_PERMISSION_PRINCIPAL,
        kind=BoundaryKind.OUTBOUND_NETWORK,mode=PolicyMode.ALLOW,selector='*',created_by='fixture',created_at=datetime.now(UTC)))
    registry=ToolRegistry(filesystem_allowed_roots=(tmp_path,))
    register_market_quote_tool(registry,quote_fetcher=lambda symbol,timeout:{'symbol':symbol,'price':20})
    class Model:
        calls=0
        def create(self,**kwargs):
            protocol_reply = workflow_provider_reply(kwargs, completion=True)
            if protocol_reply is not None: return protocol_reply
            self.calls+=1
            if self.calls==1: return tool_response('market_quote',{'symbols':['AAA']})
            return text_response('**確認済み**\nAAA: 20 USD.')
    settings=NullionSettings(doctor_enabled=False)
    monkeypatch.setattr(config,'load_settings',lambda *a,**k:settings)
    monkeypatch.setattr(web_app,'load_settings',lambda *a,**k:settings)
    schedulers=[]
    monkeypatch.setattr(crons.CronScheduler,'start',lambda self:schedulers.append(self))
    app=web_app.create_app(runtime,orchestrator=AgentOrchestrator(model_client=Model()),registry=registry)
    with TestClient(app) as client:
        created=client.post('/api/crons',json={'name':'確認','schedule':'* * * * *','task':'AAAの価格を報告。',
            'enabled':True,'delivery_channel':'web','delivery_target':'web:operator'}).json()
        ident=created['job']['id']; job=crons.get_cron(ident)
        job.next_run=(datetime.now(UTC)-timedelta(minutes=1)).isoformat();crons.save_crons([job])
        if not persist_ok:
            def unavailable_storage(*args,**kwargs): raise OSError('Simulated unavailable storage boundary')
            monkeypatch.setattr(chat_store.ChatStore,'save_background_publication',unavailable_storage)
        schedulers[-1]._tick()
        from cron_scheduler_helpers import finish_scheduler
        finish_scheduler(schedulers[-1])
        events=[event for event in runtime.store.list_events() if event.payload.get('cron_id')==ident]
        assert any(event.event_type=='cron.delivery.saved' for event in events) is persist_ok
        assert any(event.event_type=='cron.delivery.failed' for event in events) is not persist_ok
        receipts=[row for row in runtime.store.list_recent_conversation_events('web:operator', event_type='conversation.chat_turn') if row.get('cron_id')==ident]
        assert bool(receipts) is persist_ok
        if persist_ok:
            assert '20 USD' in receipts[-1]['assistant_reply']
        else:
            assert str(crons.get_cron(ident).last_result).startswith('error:')


@pytest.mark.parametrize("status", ["unverified", "timeout", "partial", "stale-success-summary"])
def test_web_cron_publishes_only_verified_file_outcomes(tmp_path, monkeypatch, status):
    from fastapi.testclient import TestClient
    from cron_scheduler_helpers import finish_scheduler
    from nullion import config, cron_delivery, crons, web_app
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.artifact_lifecycle import record_delivery_manifest
    from nullion.artifacts import artifact_root_for_principal
    from nullion.config import NullionSettings
    from nullion.execution_outcome import prepare_answer
    from nullion.report_completion import bind_report_outcome
    from nullion.tools import ToolRegistry, ToolResult

    runtime = setup_runtime(tmp_path, monkeypatch)
    conversation_id = "web:operator"
    root = artifact_root_for_principal(conversation_id)
    root.mkdir(parents=True, exist_ok=True)
    artifact = root / "withheld-report.html"
    artifact.write_text("<!doctype html><html><body>有効なデータ 47</body></html>", encoding="utf-8")
    task = "確認済みのレポートを表示してください。"

    def incomplete_producer(*args, **kwargs):
        output = {
            "text": "生成中のレポート",
            "response_fulfilled": False,
            "artifacts": [str(artifact)],
            "tool_results": [ToolResult("draft-write", "file_write", "completed",
                                        {"artifact_path": str(artifact)})],
            **({"cron_run_failed": True, "reason": "cron_run_model_timeout"} if status == "timeout" else {}),
        }
        if status in ("partial", "stale-success-summary"):
            record_delivery_manifest(output["tool_results"], output["artifacts"], review_status="completed")
            output.update(text="レポートは完了し、添付されました。",
                cron_report_request=task, cron_report_partial=True,
                artifact_delivery_required=True, artifact_delivery_satisfied=True,
                cron_report_content_receipt=bind_report_outcome(task,
                    {"status": "unknown", "remaining_work": ["追加の測定値を確認する"]}, output["artifacts"]))
        if status == "stale-success-summary":
            output.update(model_response_failed=True, prepared_answer=prepare_answer(
                task, output["text"], output["tool_results"], output["artifacts"], complete=True))
        return output

    settings = NullionSettings(doctor_enabled=False)
    monkeypatch.setattr(cron_delivery, "run_single_agent_cron_turn", incomplete_producer)
    monkeypatch.setattr(config, "load_settings", lambda *args, **kwargs: settings)
    monkeypatch.setattr(web_app, "load_settings", lambda *args, **kwargs: settings)
    schedulers = []
    monkeypatch.setattr(crons.CronScheduler, "start", lambda self: schedulers.append(self))
    app = web_app.create_app(runtime, orchestrator=AgentOrchestrator(model_client=object()),
                             registry=ToolRegistry(filesystem_allowed_roots=(tmp_path,)))
    with TestClient(app) as client:
        created = client.post("/api/crons", json={"name": "確認", "schedule": "* * * * *",
            "task": task, "enabled": True,
            "delivery_channel": "web", "delivery_target": conversation_id})
        assert created.status_code == 200, created.text
        job_id = created.json()["job"]["id"]
        job = crons.get_cron(job_id)
        job.next_run = (datetime.now(UTC) - timedelta(minutes=1)).isoformat()
        crons.save_crons([job])
        schedulers[-1]._tick()
        finish_scheduler(schedulers[-1])

        history = client.get(f"/api/chat/history/{conversation_id}").json()
        notices = [row for row in history["messages"] if row["role"] == "bot"]
        assert len(notices) == 1, history
        if status in ("partial", "stale-success-summary"):
            notice = notices[0]
            assert "Partial report attached" in notice["text"], notice
            assert "レポートは完了し、添付されました。" not in notice["text"]
            delivered, = notice["artifacts"]
            content = client.get(delivered["url"])
            assert content.status_code == 200 and "有効なデータ 47" in content.text
            assert crons.get_cron(job_id).last_result == "partial_success"
            return
        assert ("timed out" if status == "timeout" else "report") in notices[0]["text"].lower(), notices
        assert not notices[0].get("artifacts")
        assert str(artifact) not in json.dumps(notices[0])
        assert "有効なデータ 47" not in notices[0]["text"]
        assert artifact.is_file()
        assert str(crons.get_cron(job_id).last_result).startswith("error:")


def test_web_scheduler_telegram_delivery_is_saved_in_actual_chat_history(tmp_path, monkeypatch):
    from fastapi.testclient import TestClient
    from nullion import crons, config, web_app
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.config import NullionSettings, TelegramSettings
    from nullion.policy import BoundaryKind, GLOBAL_PERMISSION_PRINCIPAL, BoundaryPolicyRule, PolicyMode
    from nullion.tools import ToolRegistry, register_market_quote_tool
    runtime = setup_runtime(tmp_path, monkeypatch)
    runtime.store.add_boundary_policy_rule(BoundaryPolicyRule(
        rule_id='history-network', principal_id=GLOBAL_PERMISSION_PRINCIPAL,
        kind=BoundaryKind.OUTBOUND_NETWORK, mode=PolicyMode.ALLOW, selector='*',
        created_by='fixture-user', created_at=datetime.now(UTC)))
    deliveries, _ = telegram_boundary(monkeypatch)
    registry = ToolRegistry(filesystem_allowed_roots=(tmp_path,))
    register_market_quote_tool(registry, quote_fetcher=lambda symbol, timeout: {'symbol': symbol, 'price': 20})
    class Client:
        calls = 0
        def create(self, **kwargs):
            protocol_reply = workflow_provider_reply(kwargs, completion=True)
            if protocol_reply is not None: return protocol_reply
            self.calls += 1
            if self.calls == 1:
                return tool_response('market_quote', {'symbols': ['AAA']})
            return text_response('AAA السعر 20 USD.')
    settings = NullionSettings(doctor_enabled=False, telegram=TelegramSettings(bot_token='synthetic-token'))
    monkeypatch.setattr(config, 'load_settings', lambda *args, **kwargs: settings)
    monkeypatch.setattr(web_app, 'load_settings', lambda *args, **kwargs: settings)
    schedulers = []
    monkeypatch.setattr(crons.CronScheduler, 'start', lambda self: schedulers.append(self))
    app = web_app.create_app(runtime, orchestrator=AgentOrchestrator(model_client=Client()), registry=registry)
    with TestClient(app) as client:
        created = client.post('/api/crons', json={'name': 'ملخص', 'schedule': '* * * * *',
            'task': 'أخبرني بسعر AAA', 'enabled': True, 'delivery_channel': 'telegram', 'delivery_target': '2222'}).json()
        ident = created['job']['id']
        job = crons.get_cron(ident)
        job.next_run = (datetime.now(UTC)-timedelta(minutes=1)).isoformat()
        crons.save_crons([job])
        schedulers[-1]._tick()
        from cron_scheduler_helpers import finish_scheduler
        finish_scheduler(schedulers[-1])
        with sqlite3.connect(tmp_path/'runtime.db') as connection:
            persisted = connection.execute(
                "SELECT payload FROM conversation_events WHERE json_extract(payload, '$.cron_id') = ? "
                "AND json_extract(payload, '$.event_type') = 'conversation.chat_turn'",
                (ident,),
            ).fetchall()
        assert len(persisted) == 1 and '20 USD' in json.loads(persisted[0][0])['assistant_reply']
        assert crons.get_cron(ident).last_result == 'ok'
        assert deliveries and '20 USD' in deliveries[-1]['text']
        turns = runtime.store.list_recent_conversation_events('telegram:2222', event_type='conversation.chat_turn', limit=10)
        assert any(turn.get('source') == 'cron' and turn.get('cron_id') == ident and '20 USD' in turn['assistant_reply'] for turn in turns)
        history = client.get('/api/chat/history/telegram%3A2222?sync_runtime=1').json()
        assert any(message['role'] == 'bot' and '20 USD' in message['text'] for message in history['messages'])


@pytest.mark.parametrize('instructions', ['AAA の価格とニュースを .html に保存', 'احفظ سعر AAA وأخباره في .html'])
@pytest.mark.parametrize('invalid_followup,producer', [
    (False, 'file_write'), (True, 'file_write'), (False, 'document_create'),
])
def test_scheduled_file_report_keeps_research_tools_until_sources_are_complete(
        tmp_path, monkeypatch, instructions, sourced_report_model_reply, invalid_followup, producer):
    from nullion import crons
    from nullion.artifacts import artifact_root_for_principal
    from nullion.policy import BoundaryKind, GLOBAL_PERMISSION_PRINCIPAL, BoundaryPolicyRule, PolicyMode
    from nullion.tools import (ToolRegistry, ToolSpec, ToolRiskLevel, ToolSideEffectClass,
                              register_market_quote_tool, register_web_fetch_tool,
                              _build_document_create_handler, _build_file_write_handler)
    runtime = setup_runtime(tmp_path, monkeypatch)
    for kind in (BoundaryKind.OUTBOUND_NETWORK, BoundaryKind.FILESYSTEM_ACCESS):
        runtime.store.add_boundary_policy_rule(BoundaryPolicyRule(
            rule_id='source-fixture-'+kind.value, principal_id=GLOBAL_PERMISSION_PRINCIPAL,
            kind=kind, mode=PolicyMode.ALLOW, selector='*', created_by='fixture-user', created_at=datetime.now(UTC)))
    runtime.checkpoint(force=True)
    deliveries, send = telegram_boundary(monkeypatch)
    registry = ToolRegistry(filesystem_allowed_roots=(tmp_path,))
    quotes = []
    def quote(symbol, timeout):
        quotes.append(symbol)
        return {'symbol': symbol, 'price': 20}
    register_market_quote_tool(registry, quote_fetcher=quote)
    reads = []
    def fetch(url, timeout):
        reads.append(url)
        return {'url': url, 'title': '新製品', 'text': 'AAA announced a new product on 2028-04-02.', 'status_code': 200}
    register_web_fetch_tool(registry, fetch)
    builder = _build_document_create_handler if producer == 'document_create' else _build_file_write_handler
    registry.register(ToolSpec(name=producer, description='Write report bytes', risk_level=ToolRiskLevel.MEDIUM,
        side_effect_class=ToolSideEffectClass.WRITE, requires_approval=False, timeout_seconds=20,
        produced_artifact_extensions=('.html',)), builder(allowed_roots=(tmp_path,)))
    # This fixture drives each run explicitly. Keep automatic timers from
    # executing the same job at a minute boundary while the suite is running.
    job = crons.add_cron('例', '* * * * *', instructions, enabled=False, delivery_channel='telegram', delivery_target='2222',
        artifact_delivery_options={'requires_attachment_delivery': True, 'required_artifact_extensions': ['.html'],
                                   'required_artifact_content_tokens': ['AAA']})
    path = artifact_root_for_principal('telegram:2222')/'complete-report.html'
    html = '<!doctype html><html><body><article>AAA 20: new product announced 2028-04-02.</article></body></html>'
    class Client:
        calls = 0
        def create(self, **kwargs):
            protocol_reply = workflow_provider_reply(kwargs, completion=True)
            if protocol_reply is not None: return protocol_reply
            review = sourced_report_model_reply(kwargs, source_tools=['market_quote', 'web_fetch'],
                producer_tool=producer, expected_tokens=['AAA 20', 'new product announced 2028-04-02'])
            if review is not None:
                return review
            names = {tool['name'] for tool in kwargs.get('tools', [])}
            if not names:
                payload = json.loads(kwargs['messages'][0]['content'][0]['text'])
                assert 'AAA 20: new product announced 2028-04-02.' in payload['existing_html']
                return text_response(json.dumps({'requirements_satisfied': True, 'html': ''}))
            self.calls += 1
            if self.calls == 1:
                return tool_response('market_quote', {'symbols': ['AAA']})
            if self.calls == 2:
                if 'web_fetch' not in names:
                    time.sleep(0.25)
                    raise TimeoutError('Forced file production before the news source could be read')
                return tool_response('web_fetch', {'url': 'https://example.org/news/aaa'})
            if self.calls == 3 and invalid_followup:
                response = tool_response('market_quote', {'symbols': ['!']})
                response['content'][0]['id'] = 'invalid-followup-quote'
                return response
            if self.calls == 3 + invalid_followup:
                if kwargs.get('timeout', 0) < 120:
                    raise TimeoutError('The report needs its file-generation budget while research tools remain visible')
                assert reads == ['https://example.org/news/aaa']
                history = json.dumps(kwargs['messages'])
                assert 'new product' in history
                if invalid_followup:
                    assert 'correct_arguments' in history
                if producer == 'document_create':
                    return tool_response(producer, {'output_path': str(path), 'title': 'AAA report', 'sections': [{
                        'heading': 'Source', 'body': 'AAA 20: new product announced 2028-04-02. https://example.org/news/aaa',
                    }]})
                return tool_response(producer, {'path': str(path), 'content': html})
            return text_response('Report attached.\nMEDIA:'+str(path))
    elapsed = []
    for _ in range(3):
        reads.clear()
        quotes.clear()
        client = Client()
        delivery_start = len(deliveries)
        started = time.monotonic()
        result = run_scheduled(job, client, runtime, registry, send)
        elapsed.append(time.monotonic()-started)
        assert reads == ['https://example.org/news/aaa']
        assert result['artifact_delivery_satisfied'] is True, result
        assert result['execution_outcome']['execution_succeeded'] is True, result
        assert client.calls <= 4 + invalid_followup
        assert quotes == ['AAA']
        if invalid_followup:
            failure, = [receipt for receipt in result['tool_results']
                        if receipt.tool_name == 'market_quote' and receipt.status == 'failed']
            assert failure.output['validation']['code'] == 'missing_symbols'
            assert failure.output['executed'] is False
        sent = deliveries[delivery_start:]
        assert len(sent) == 1, [{key: value for key, value in item.items() if key != 'bytes'} for item in sent]
    assert len(deliveries) == 3 and all(item['bytes'] == path.read_bytes() for item in deliveries)
    assert all(b'AAA 20: new product announced 2028-04-02.' in item['bytes'] for item in deliveries)
    assert sum(elapsed)/len(elapsed) < 2.5 and max(elapsed) < 3.5, elapsed
    assert 'AAA 20: new product announced 2028-04-02.' in path.read_text()
    if producer == 'document_create':
        assert all(b'<a href="https://example.org/news/aaa">' in item['bytes'] for item in deliveries)
    assert any(event.event_type == 'tool.invocation.completed' and event.payload.get('tool_name') == 'web_fetch'
               for event in runtime.store.list_events())


@pytest.mark.parametrize('instructions', ['価格と時刻を表示', 'اعرض السعر والوقت', 'Show price and time'])
@pytest.mark.parametrize('review_failure', ['reject', 'timeout', 'malformed'])
def test_completed_report_delivers_without_extra_model_review(tmp_path, monkeypatch, instructions, review_failure):
    from nullion import crons
    from nullion.artifacts import artifact_root_for_principal
    from nullion.policy import BoundaryKind, GLOBAL_PERMISSION_PRINCIPAL, BoundaryPolicyRule, PolicyMode
    from nullion.tools import ToolRegistry, ToolSpec, ToolRiskLevel, ToolSideEffectClass, register_market_quote_tool, _build_file_write_handler
    runtime = setup_runtime(tmp_path, monkeypatch)
    for kind in (BoundaryKind.OUTBOUND_NETWORK, BoundaryKind.FILESYSTEM_ACCESS):
        runtime.store.add_boundary_policy_rule(BoundaryPolicyRule(rule_id=kind.value, principal_id=GLOBAL_PERMISSION_PRINCIPAL,
            kind=kind, mode=PolicyMode.ALLOW, selector='*', created_by='fixture', created_at=datetime.now(UTC)))
    deliveries, send = telegram_boundary(monkeypatch)
    registry = ToolRegistry(filesystem_allowed_roots=(tmp_path,))
    register_market_quote_tool(registry, quote_fetcher=lambda symbol, timeout: {'symbol':symbol, 'price':20})
    registry.register(ToolSpec(name='file_write', description='Write a file', risk_level=ToolRiskLevel.MEDIUM,
        side_effect_class=ToolSideEffectClass.WRITE, requires_approval=False, timeout_seconds=20),
        _build_file_write_handler(allowed_roots=(tmp_path,)))
    job = crons.add_cron('例', '* * * * *', instructions, delivery_channel='telegram', delivery_target='2222',
        artifact_delivery_options={'requires_attachment_delivery':True, 'required_artifact_extensions':['.html']})
    path = artifact_root_for_principal('telegram:2222')/'report.html'
    document = '<!doctype html><html><body>AAA 20</body></html>'
    class Client:
        calls = 0
        reviews = 0
        def create(self, **kwargs):
            protocol_reply = workflow_provider_reply(kwargs, completion=True)
            if protocol_reply is not None: return protocol_reply
            if not kwargs.get('tools'):
                self.reviews += 1
                if review_failure == 'timeout': raise TimeoutError('Former review dependency')
                return text_response('broken-json' if review_failure == 'malformed' else '{"requirements_satisfied":false}')
            self.calls += 1
            if self.calls == 1: return tool_response('market_quote', {'symbols':['AAA']})
            if self.calls == 2: return tool_response('file_write', {'path':str(path), 'content':document})
            if review_failure == 'model-response':
                from nullion.model_clients import ModelClientResponseError
                raise ModelClientResponseError('fixture_failure_after_report')
            return text_response('Report attached.\nMEDIA:'+str(path))
    client = Client()
    elapsed = []
    repeats = 1 if review_failure == 'model-response' else 3
    for _ in range(repeats):
        client.calls = 0
        started = time.monotonic()
        result = run_scheduled(job, client, runtime, registry, send)
        elapsed.append(time.monotonic()-started)
        if review_failure != 'model-response':
            assert result['execution_outcome']['execution_succeeded'] is True, result
        assert result['artifact_delivery_satisfied'] is True
    assert client.reviews == 0
    assert len(deliveries) == repeats
    assert all(item['bytes'] == path.read_bytes() for item in deliveries)
    assert all(b'<body>AAA 20</body>' in item['bytes'] for item in deliveries)
    if review_failure == 'model-response':
        assert 'report attached' in deliveries[0]['caption'].lower()
        assert 'model request failed' not in deliveries[0]['caption']
    assert sum(elapsed)/len(elapsed) < 2.5 and max(elapsed) < 3.5, elapsed
    assert any(event.event_type == 'tool.invocation.completed' and event.payload.get('tool_name') == 'file_write'
               for event in runtime.store.list_events())


def test_written_cron_report_survives_a_failed_model_response(tmp_path, monkeypatch):
    test_completed_report_delivers_without_extra_model_review(tmp_path, monkeypatch, '価格と時刻を表示', 'model-response')


@pytest.mark.parametrize('recover', [True, False, None, 'inspection-timeout', 'slow-composition'])
def test_scheduled_email_report_empty_repair_delivers_correct_result_and_persists_status(tmp_path, monkeypatch, recover):
    from nullion import cron_delivery, crons
    from nullion.tools import ToolRegistry, register_email_plugin
    runtime = setup_runtime(tmp_path, monkeypatch)
    clock = [time.monotonic()]
    if recover in ('inspection-timeout', 'slow-composition'):
        monkeypatch.setattr(cron_delivery, 'time', SimpleNamespace(**{
            **vars(time), 'monotonic': lambda: clock[0]}))
    from nullion.policy import BoundaryKind, GLOBAL_PERMISSION_PRINCIPAL, BoundaryPolicyRule, PolicyMode
    for kind in (BoundaryKind.OUTBOUND_NETWORK, BoundaryKind.ACCOUNT_ACCESS):
        runtime.store.add_boundary_policy_rule(BoundaryPolicyRule(
            rule_id='fixture-'+kind.value, principal_id=GLOBAL_PERMISSION_PRINCIPAL,
            kind=kind, mode=PolicyMode.ALLOW, selector='*', created_by='fixture-user', created_at=datetime.now(UTC)))
    runtime.checkpoint(force=True)
    deliveries, send = telegram_boundary(monkeypatch)
    reads = []
    registry = ToolRegistry()
    def reader(identifier):
        reads.append(identifier)
        return {'subject': 'Renovación', 'from': 'Example service', 'date': '2028-04-02',
                'snippet': 'The renewal deadline is 2028-04-09; amount 45 USD.',
                'body': 'The renewal deadline is 2028-04-09; amount 45 USD.'}
    register_email_plugin(registry, email_searcher=lambda query, limit: [{'id': '9bf5c72109a44e92', 'subject': 'Renovación'}],
                          email_reader=reader)
    job = crons.add_cron('Reporte', '* * * * *', 'Lee el correo y resume fechas y obligaciones.',
                         delivery_channel='telegram', delivery_target='2222')
    job.next_run = (datetime.now(UTC)-timedelta(minutes=1)).isoformat()
    crons.save_crons([job])
    class Client:
        agent_calls = 0
        repair_calls = 0
        reasoning_effort = 'high' if recover in ('inspection-timeout', 'slow-composition') else None
        def create(self, **kwargs):
            protocol_reply = workflow_provider_reply(kwargs, completion=True)
            if protocol_reply is not None: return protocol_reply
            if not kwargs.get('tools'):
                # Only report synthesis may run here; no writes or source rereads.
                self.repair_calls += 1
                if recover in ('inspection-timeout', 'slow-composition'):
                    # The original 120-second total includes inspection (6 s) and the
                    # interrupted draft (5 s). Neither retry resets the clock.
                    assert kwargs['timeout'] == {1: 60, 2: 114, 3: 109}[self.repair_calls]
                    if self.repair_calls == 1:
                        clock[0] += 6
                        return text_response(json.dumps({'disposition': 'inspect_evidence',
                            'evidence_requests': [{'invocation_id': 'e0', 'json_pointer': '', 'offset': 0, 'length': 500}]}))
                    assert 'Additional retained evidence' in kwargs['messages'][0]['content'][0]['text']
                    if recover == 'slow-composition':
                        clock[0] += 75
                    elif self.repair_calls == 2:
                        clock[0] += 5
                        raise TimeoutError('Temporary writer timeout after successful evidence inspection')
                if recover is None:
                    raise TimeoutError('Private provider diagnostics must not appear in delivery')
                if self.repair_calls == 1 or not recover:
                    return {'stop_reason': 'end_turn', 'content': [{'type': 'thinking', 'text': 'reasoning only'}],
                            'completion': {'status': 'incomplete', 'reason': 'max_output_tokens'}}
                return text_response(json.dumps({'requirements_satisfied': True, 'source_state': 'available',
                    'evidence_refs': ['e0'], 'report': 'Renovación: vence el 2028-04-09, por 45 USD. No se creó ningún evento.'}))
            self.agent_calls += 1
            if self.agent_calls == 1: return tool_response('email_search', {'query': 'obligations', 'limit': 10})
            if self.agent_calls == 2: return tool_response('email_read', {'id': '9bf5c72109a44e92'})
            return text_response('I checked your email.\n\n**Renovación**\nFrom: Example service\nDate: 2028-04-02\n\nPreview: The renewal deadline is 2028-04-09; amount 45 USD.')
    client = Client()
    outcomes = []
    def fire(job):
        result = run_scheduled(job, client, runtime, registry, send)
        outcomes.append(result)
        return result
    scheduler=crons.CronScheduler(fire)
    scheduler._tick()
    from cron_scheduler_helpers import finish_scheduler
    finish_scheduler(scheduler)
    assert len(deliveries) == 1, ([(item.tool_name, item.status, item.output.get('reason'), item.error) for item in outcomes[0]['tool_results']], reads, client.agent_calls)
    assert reads == ['9bf5c72109a44e92']
    stored = crons.get_cron(job.id)
    result = outcomes[0]
    assert client.repair_calls == (3 if recover == 'inspection-timeout' else 2), result
    if recover in ('inspection-timeout', 'slow-composition'):
        trace = [e.payload for e in runtime.store.list_events() if e.event_type == 'cron.delivery.agent_preflight']
        assert sum(row.get('stage') == 'final_repair_evidence_inspected' for row in trace) == 1
        errors = [row for row in trace if row.get('stage') == 'final_repair_error']
        if recover == 'slow-composition':
            assert not errors
        else:
            assert len(errors) == 1 and errors[0]['phase'] == 'model_request' and errors[0]['timed_out']
    if not recover:
        assert not result.get('cron_completion_continuations'), result
    assert result['cron_delivery_status'] == 'sent'
    if recover:
        assert '2028-04-09' in deliveries[0]['text'] and '45 USD' in deliveries[0]['text']
        assert 'Preview:' not in deliveries[0]['text']
        assert stored.last_result == 'ok'
        assert result['execution_outcome']['execution_succeeded'] is True
    else:
        assert ('report writer timed out' if recover is None else 'Some source checks returned information') in deliveries[0]['text']
        assert '45 USD' not in deliveries[0]['text']
        assert str(stored.last_result).startswith('error:'), stored.last_result
        assert result['execution_outcome']['status']=='failed'
        assert result['cron_report_failed'] is True
        if recover is None:
            assert result['cron_agent_final_repair_failure']=='model_timeout'
            assert any(e.event_type=='cron.delivery.agent_preflight' and e.payload.get('stage')=='final_repair_error'
                and e.payload.get('error_type')=='TimeoutError' for e in runtime.store.list_events())
            assert 'Private provider diagnostics' not in deliveries[0]['text']
    assert any(event.event_type == 'cron.delivery.sent' for event in runtime.store.list_events())
    assert stored.next_run_dt() > datetime.now(UTC)


@pytest.mark.parametrize('name,prompt,label', [
    ('email_search', 'Vérifie les messages et résume le résultat.', 'Renouvellement du bail'),
    ('calendar_list', '予定表を確認し、結果を報告してください。', '契約更新の面談'),
])
def test_scheduled_code_mode_reuses_account_receipt_and_delivers_report(
        tmp_path, monkeypatch, record_property, name, prompt, label):
    from nullion import crons
    from nullion.policy import BoundaryKind, GLOBAL_PERMISSION_PRINCIPAL, BoundaryPolicyRule, PolicyMode
    from nullion.tools import ToolRegistry, register_calendar_plugin, register_email_plugin

    runtime = setup_runtime(tmp_path, monkeypatch)
    monkeypatch.setenv('NULLION_CODE_MODE', 'on')
    for kind in (BoundaryKind.OUTBOUND_NETWORK, BoundaryKind.ACCOUNT_ACCESS):
        runtime.store.add_boundary_policy_rule(BoundaryPolicyRule(
            rule_id='reuse-fixture-' + kind.value, principal_id=GLOBAL_PERMISSION_PRINCIPAL,
            kind=kind, mode=PolicyMode.ALLOW, selector='*', created_by='fixture', created_at=datetime.now(UTC)))
    runtime.checkpoint(force=True)
    from nullion.admin_settings import register_admin_settings_tools
    registry = ToolRegistry()
    register_admin_settings_tools(registry)
    reads = []

    def messages(query, limit):
        reads.append('email_search')
        return [{'id': '9bf5c72109a44e92', 'subject': label, 'snippet': '2028-04-09'}]

    def calendar(start, end, limit):
        reads.append('calendar_list')
        return [{'id': 'appointment-37', 'summary': label, 'start': {'dateTime': '2028-04-09T12:00:00Z'},
                 'end': {'dateTime': '2028-04-09T12:30:00Z'}}]

    register_email_plugin(registry, email_searcher=messages)
    register_calendar_plugin(registry, calendar_lister=calendar)
    deliveries, send = telegram_boundary(monkeypatch)
    job = crons.add_cron('報告', '* * * * *', prompt, enabled=False, delivery_channel='telegram', delivery_target='2222')
    inputs = {'query': 'renewal'} if name == 'email_search' else {
        'start': '2028-04-09T00:00:00Z', 'end': '2028-04-10T00:00:00Z'}
    title_field = 'subject' if name == 'email_search' else 'summary'

    class Client:
        steps = 0

        def create(self, **kwargs):
            if protocol := workflow_provider_reply(kwargs, completion=True):
                return protocol
            self.steps += 1
            if self.steps == 1:
                scope = next(tool for tool in kwargs['tools'] if tool['name'] == 'request_tool_scope')
                properties = scope['input_schema']['properties']
                assert 'scheduler_action' not in properties
                kinds = properties['required_outcomes']['items']['properties']['kind']['enum']
                assert {'action', 'fact', 'artifact'} <= set(kinds)
                assert 'scheduled_delivery' not in kinds and 'schedule_disabled' not in kinds
                return tool_response('request_tool_scope', {
                    'capabilities': ['email', 'calendar'], 'tool_names': ['email_search', 'calendar_list'],
                    'required_tool_names': [name]})
            if self.steps == 2:
                assert not {'settings_read', 'settings_update'} & {t['name'] for t in kwargs['tools']}
                body = (f"schema = describe_tool({name!r})['input_schema']\n"
                        f"assert {next(iter(inputs))!r} in schema['properties']\n"
                        f"first = call_tool({name!r}, {inputs!r})\n"
                        f"reused = call_tool({name!r}, {inputs!r})\n"
                        f"reused['output']['results'][0][{title_field!r}]")
                return tool_response('code_mode', {'tool_names': [name], 'code': body})
            return text_response(f'{label} · 2028-04-09')

    client = Client()
    started = time.monotonic()
    result = run_scheduled(job, client, runtime, registry, send)
    elapsed = time.monotonic() - started
    programs = [row for row in result['tool_results'] if row.tool_name == 'code_mode']
    assert len(programs) == 1 and programs[0].status == 'completed', json.dumps([row.output for row in programs])
    first, reused = programs[0].output['operations']
    assert first['invocation_id'] == reused['invocation_id']
    assert not first['reused'] and reused['reused'] and programs[0].output['value'] == label
    assert reads == [name] and client.steps == 3
    assert result['cron_delivery_status'] == 'sent'
    assert len(deliveries) == 1 and label in deliveries[0]['text']
    assert elapsed < 4, elapsed
    record_property('scheduled_receipt_reuse_seconds', elapsed)


@pytest.mark.parametrize('writer', ['ready', 'unavailable', 'echo', 'echo-missing-file'])
def test_private_scheduled_citation_failure_delivers_safe_report(tmp_path, monkeypatch, writer):
    from nullion import crons, preferences
    from nullion.model_clients import ModelClientTimeoutError
    from nullion.policy import BoundaryKind, GLOBAL_PERMISSION_PRINCIPAL, BoundaryPolicyRule, PolicyMode
    from nullion.tools import (ToolRegistry, ToolResult, ToolRiskLevel, ToolSideEffectClass,
                               ToolSpec, register_email_plugin)

    runtime = setup_runtime(tmp_path, monkeypatch)
    monkeypatch.setenv('NULLION_CODE_MODE', 'off')
    pref_path = tmp_path / 'prefs.json'
    pref_path.write_text(json.dumps({'emoji_level': 'expressive'}))
    monkeypatch.setattr(preferences, '_PREFS_PATH', pref_path)
    for kind in (BoundaryKind.OUTBOUND_NETWORK, BoundaryKind.ACCOUNT_ACCESS):
        runtime.store.add_boundary_policy_rule(BoundaryPolicyRule(
            rule_id='citation-fixture-' + kind.value, principal_id=GLOBAL_PERMISSION_PRINCIPAL,
            kind=kind, mode=PolicyMode.ALLOW, selector='*', created_by='fixture', created_at=datetime.now(UTC)))
    runtime.checkpoint(force=True)
    query = 'after:2028/04/01 {renewal invoice amount}'
    finding = 'Le renouvellement est dû le 9 avril.'
    action = 'Rappel ajouté au calendrier.'
    missing_file = writer == 'echo-missing-file'
    calls = []
    registry = ToolRegistry()

    def search(expression, limit):
        calls.append('read')
        assert expression == query
        return [{'id': 'fake-mail-id', 'subject': 'Renouvellement du bail', 'snippet': finding}]

    def create_reminder(invocation):
        calls.append('write')
        return ToolResult(invocation.invocation_id, invocation.tool_name, 'completed', {
            'action_receipt': {'type': 'action_receipt', 'action': 'created',
                               'object_type': 'calendar_event', 'summary': action}})

    register_email_plugin(registry, email_searcher=search)
    registry.register(ToolSpec('calendar_create', 'Create the reminder', ToolRiskLevel.LOW,
        ToolSideEffectClass.WRITE, False, 5, capability_tags=('calendar',),
        replay_safe_after_completion=True), create_reminder)
    job = crons.add_cron('Échéances', '* * * * *', 'Vérifie les échéances, ajoute le rappel et cite la source.',
        enabled=False, delivery_channel='telegram', delivery_target='2222',
        artifact_delivery_options={'alert_delivery_mode': 'report_each_run', **({
            'requires_attachment_delivery': True, 'required_artifact_extensions': ['.html'],
            'artifact_deliverables': [{'role': 'file', 'extension': '.html', 'required': True}],
        } if missing_file else {})})
    deliveries, send = telegram_boundary(monkeypatch)

    class Client:
        step = 0
        partial_writes = 0

        def create(self, **kwargs):
            if response := workflow_provider_reply(kwargs):
                return response
            system = kwargs['system']
            if system.startswith('You repair scheduled-task final answers'):
                self.partial_writes += 1
                assert 'Use relevant emoji accents on headings' in system
                assert 'preferred language' in system
                if writer == 'unavailable':
                    raise ModelClientTimeoutError('fixture writer unavailable')
                return text_response(json.dumps({'report': '✉️ ' + (query if writer.startswith('echo') else finding),
                    'requirements_satisfied': False,
                    'delivery_decision': 'send', 'source_state': 'available', 'evidence_refs': ['e0']}))
            self.step += 1
            if self.step == 1:
                return tool_response('request_tool_scope', {'capabilities': ['email', 'calendar'],
                    'tool_names': ['email_search', 'calendar_create'], 'required_tool_names': ['email_search'],
                    'research_effort': 'standard', 'required_outcomes': [
                        {'id': 'link', 'kind': 'source_link', 'description': 'Endereço original da fonte'}]})
            if self.step == 2:
                return tool_response('email_search', {'query': query})
            if self.step == 3:
                return tool_response('calendar_create', {'summary': 'Renouvellement',
                    'start': '2028-04-09T12:00:00Z', 'end': '2028-04-09T12:30:00Z'})
            if missing_file and self.step > 4:
                return text_response('Le fichier demandé reste à préparer.')
            if self.step < 8:
                updates = [{'id': 'link', 'status': 'verified', 'evidence': [{
                    'invocation_id': 'unopened-source', 'json_pointer': '/url',
                    'value': 'https://example.test/unopened'}]}] if missing_file else []
                return tool_response('present_research_answer', {
                    'answer': query, 'outcome_updates': updates})
            pytest.fail('The scheduled run should stop after preparing its partial report')

    client = Client()
    result = run_scheduled(job, client, runtime, registry, send)
    assert calls == ['read', 'write'] and client.partial_writes == 1, result
    assert result['response_fulfilled'] is False
    delivered, = deliveries
    reply = delivered['text']
    assert reply.count(action) == 1
    assert query not in reply and 'Endereço original da fonte' not in reply
    assert (finding in reply and '✉️' in reply) is (writer == 'ready')
    assert ('report file' if missing_file else 'incomplete') in reply.lower()


@pytest.mark.parametrize('mode,prompt', [
    ('partial', '確認できた予定と日付を報告。'),
    ('hard-budget', 'AAA の価格を確認し、確認日を予定に追加して報告。'),
    ('structured', 'Informe o preço confirmado.'),
    ('scope-stall', '記録に含まれる確認済みの金額と日付を報告。'),
    ('scope-stall-complete', 'Relevez le montant et la date confirmés.'),
    ('scope-stall-invalid', 'Bevestig de datum en het bedrag.'),
    ('scope-stall-remaining', 'Rapporte la fecha y el importe confirmados.'),
    ('scope-stall-empty', 'Indique la fecha y el importe del registro.'),
    ('scope-stall-empty-page', 'Prüfe alle Datensätze und berichte Datum und Betrag.'),
    ('scope-stall-action', 'Añada la fecha y revise los registros restantes.'),
    ('scope-stall-action-only', 'Añada la fecha y compruebe el registro.'),
    ('empty-account', '該当する受信メールがあれば報告。'),
    ('failed', 'Informa de los plazos verificados.'),
])
def test_scheduled_execution_loss_reports_only_retained_findings(tmp_path, monkeypatch, mode, prompt):
    from nullion import crons
    from nullion.policy import BoundaryKind, GLOBAL_PERMISSION_PRINCIPAL, BoundaryPolicyRule, PolicyMode
    from nullion.tools import (ToolRegistry, ToolSpec, ToolRiskLevel, ToolSideEffectClass,
        _build_file_read_handler, register_email_plugin, register_market_quote_tool, register_web_fetch_tool, ToolResult)
    from cron_scheduler_helpers import finish_scheduler

    runtime = setup_runtime(tmp_path, monkeypatch)
    monkeypatch.setenv('NULLION_CODE_MODE', 'on')
    if mode == 'hard-budget':
        monkeypatch.setenv('NULLION_CRON_AGENT_MAX_ITERATIONS', '1')
    runtime.store.add_boundary_policy_rule(BoundaryPolicyRule(
        rule_id='crash-source', principal_id=GLOBAL_PERMISSION_PRINCIPAL,
        kind=BoundaryKind.OUTBOUND_NETWORK, mode=PolicyMode.ALLOW, selector='*',
        created_by='fixture', created_at=datetime.now(UTC)))
    runtime.store.add_boundary_policy_rule(BoundaryPolicyRule(
        rule_id='crash-account-source', principal_id=GLOBAL_PERMISSION_PRINCIPAL,
        kind=BoundaryKind.ACCOUNT_ACCESS, mode=PolicyMode.ALLOW, selector='*',
        created_by='fixture', created_at=datetime.now(UTC)))
    runtime.store.add_boundary_policy_rule(BoundaryPolicyRule(
        rule_id='crash-filesystem', principal_id=GLOBAL_PERMISSION_PRINCIPAL,
        kind=BoundaryKind.FILESYSTEM_ACCESS, mode=PolicyMode.ALLOW, selector='*',
        created_by='fixture', created_at=datetime.now(UTC)))
    runtime.checkpoint(force=True)
    reads = []
    registry = ToolRegistry(filesystem_allowed_roots=(tmp_path,))
    captured = 'AAA was quoted at 37.' if mode == 'structured' else 'The renewal deadline is 2028-04-09.'
    source, capability, inputs, read_key = (
        ('market_quote', 'market_data', {'symbols': ['AAA']}, 'AAA') if mode in {'structured', 'hard-budget'}
        else ('web_fetch', 'web', {'url': 'https://example.test/renewal'}, 'https://example.test/renewal')
    )

    scope_stall = mode.startswith('scope-stall')
    scope_complete = mode == 'scope-stall-complete'
    hard_budget = mode == 'hard-budget'
    has_unfinished_page = mode == 'scope-stall-empty-page'
    with_action = hard_budget or mode in {'scope-stall-action', 'scope-stall-action-only'}
    empty_source = mode in {'scope-stall-empty', 'scope-stall-action-only'}
    completed_action = 'Calendar event created: Renewal deadline.'
    scope_claims_complete = mode in {'scope-stall-complete', 'scope-stall-invalid', 'scope-stall-remaining'}
    if scope_stall:
        fixture = tmp_path / 'observations.json'
        fixture.write_text('' if empty_source
                           else json.dumps({'records': [{'amount': 137, 'date': '2028-04-09'}]}))
        captured = '確認済みの金額は137、日付は2028-04-09です。'
        source, capability, inputs, read_key = 'file_read', 'local_files', {'path': str(fixture)}, fixture.name
        empty_page = tmp_path / 'empty-page.txt'
        if has_unfinished_page:
            empty_page.write_text('')
        reader = _build_file_read_handler(tmp_path, allowed_roots=(tmp_path,))
        def read(invocation):
            path = Path(invocation.arguments['path'])
            reads.append(path.name)
            result = reader(invocation)
            if has_unfinished_page:
                from nullion.workflow_reasoning import cursor_page_evidence
                is_empty = path == empty_page
                result.output['source_pagination'] = cursor_page_evidence(
                    scope={'fixture': path.name}, cursor=None, next_cursor='second-page' if is_empty else None,
                    result_count=0 if is_empty else 1)
                if is_empty:
                    result.output['next_page_request'] = {'path': str(path), 'page_token': 'second-page'}
            elif with_action:
                from nullion.workflow_reasoning import cursor_page_evidence
                result.output['source_pagination'] = cursor_page_evidence(
                    scope={'test': 'saved-source'}, cursor=None, next_cursor='second-page', result_count=1)
                result.output['next_page_request'] = {'path': str(fixture), 'page_token': 'second-page'}
            return result
        registry.register(ToolSpec('file_read', 'Read source file', ToolRiskLevel.LOW,
            ToolSideEffectClass.READ, False, 2, capability_tags=('local_files',)), read)

    if with_action:
        registry.register(ToolSpec('record_fixture_event', 'Create calendar event', ToolRiskLevel.LOW,
            ToolSideEffectClass.ACCOUNT_WRITE, False, 2, capability_tags=('local_files',)),
            lambda invocation: ToolResult(invocation.invocation_id, invocation.tool_name, 'completed',
                {'action_receipt': {'type': 'action_receipt', 'action': 'created', 'object_type': 'calendar_event',
                                    'object_id': 'calendar-fixture', 'summary': completed_action}}))

    if mode == 'empty-account':
        source, capability, inputs, read_key = 'email_search', 'email', {'query': 'renewal'}, 'renewal'
        captured = '該当メールは0件でした。'

    def search(query, limit):
        reads.append(query)
        return []

    def fetch(url, timeout):
        reads.append(url)
        return {'url': url, 'text': captured, 'status_code': 200}

    def quote(symbol, timeout):
        reads.append(symbol)
        return {'symbol': symbol, 'price': 37, 'change_percent': 2}

    register_email_plugin(registry, email_searcher=search)
    register_web_fetch_tool(registry, fetch)
    register_market_quote_tool(registry, quote_fetcher=quote)
    deliveries, send = telegram_boundary(monkeypatch)
    job = crons.add_cron('期限', '* * * * *', prompt, delivery_channel='telegram', delivery_target='2222')
    job.next_run = (datetime.now(UTC) - timedelta(minutes=1)).isoformat()
    crons.save_crons([job])

    class Client:
        execution_calls = 0
        writer_calls = 0

        def create(self, **kwargs):
            if protocol := workflow_provider_reply(kwargs, completion=True):
                return protocol
            if not kwargs.get('tools'):
                self.writer_calls += 1
                assert mode != 'failed' and not empty_source
                evidence = kwargs['messages'][0]['content'][0]['text']
                expected = {'structured': '37', 'empty-account': 'result_count', 'scope-stall': '137'}
                assert ('137' if scope_stall else expected.get(mode, captured)) in evidence
                decision = {'requirements_satisfied': scope_claims_complete,
                    'source_state': 'empty' if mode == 'empty-account' else 'available',
                    'evidence_refs': ['e0'], 'report': captured}
                if has_unfinished_page:
                    assert 'Pending facts:' not in evidence
                if scope_claims_complete:
                    assert 'Pending facts:' in evidence
                    invocation_id = evidence.split('"invocation_id": "', 1)[1].split('"', 1)[0]
                    decision['outcome_updates'] = [{'id': 'coverage', 'status': 'verified', 'evidence': [
                        {'invocation_id': invocation_id, 'json_pointer': '/content',
                         'text_match': 'unique_substring', 'value': value}
                        for value in ('2028-04-09', '999' if mode == 'scope-stall-invalid' else '137')]}]
                    if mode == 'scope-stall-remaining':
                        decision['remaining_work'] = ['Confirmar si el importe sigue vigente.']
                return text_response(json.dumps(decision))
            self.execution_calls += 1
            if self.execution_calls == 1:
                outcomes = [{'id': 'coverage', 'description': prompt}]
                if hard_budget:
                    outcomes.append({'id': 'record_date', 'kind': 'action', 'description': '確認日を予定に追加。'})
                return tool_response('request_tool_scope', {'capabilities': [capability],
                    'tool_names': [source, 'record_fixture_event'] if with_action else [source],
                    'required_tool_names': [source],
                    **({'research_effort': 'standard', 'research_questions': [prompt]} if scope_stall else {}),
                    'required_outcomes': outcomes})
            if scope_stall:
                if self.execution_calls == 2:
                    tools = [source, 'record_fixture_event'] if with_action else [source]
                    code = f"r = call_tool({source!r}, {inputs!r})\nr['status']"
                    if has_unfinished_page:
                        code += f"\ncall_tool({source!r}, {{'path': {str(empty_page)!r}}})"
                    if with_action:
                        code += "\ncall_tool('record_fixture_event', {})"
                    return tool_response('code_mode', {'tool_names': tools, 'code': code})
                if 'Tool discovery is paused for this response.' in json.dumps(kwargs['messages']):
                    assert all(tool['name'] != 'request_tool_scope' for tool in kwargs['tools'])
                    self.scope_correction_seen = True
                    if with_action or has_unfinished_page:
                        assert 'Pending native pages:' in json.dumps(kwargs['messages'])
                        assert 'do not restart completed listings or repeat any completed action' in json.dumps(kwargs['messages'])
                assert self.execution_calls <= 7
                response = tool_response('request_tool_scope', {'capabilities': [capability],
                    'tool_names': [source], 'required_tool_names': [source],
                    'research_effort': 'standard', 'research_questions': [prompt]})
                response['content'][0]['id'] = f'scope-{self.execution_calls}'
                return response
            assert self.execution_calls == 2
            if mode == 'hard-budget':
                return tool_response('code_mode', {'tool_names': [source],
                    'code': f"call_tool({source!r}, {inputs!r})['status']"})
            prefix = f"call_tool({source!r}, {inputs!r})\n" if mode != 'failed' else ''
            # Too large to save, so the session ends. After a time or memory limit the request would go on.
            return tool_response('code_mode', {'tool_names': [source], 'code': prefix + "huge='x'*20_000_000"})

    client = Client()
    results = []
    def fire(job):
        result = run_scheduled(job, client, runtime, registry, send)
        results.append(result)
        return result
    scheduler = crons.CronScheduler(fire)
    scheduler._tick()
    finish_scheduler(scheduler)
    result, = results
    assert result['response_fulfilled'] is scope_complete
    if scope_stall:
        assert getattr(client, 'scope_correction_seen', False) and client.execution_calls <= 7, [
            (row.tool_name, row.status, row.output.get('reason'), str(row.error)[:150])
            for row in result['tool_results']]
        assert result['response_presentation']['terminal_recovery_code'] == 'scope_selection_stalled'
        assert sum(row.tool_name == 'file_read' and row.status == 'completed' for row in result['tool_results']) == (
            2 if has_unfinished_page else 1)
        from nullion.runtime_persistence import load_runtime_store
        persisted = load_runtime_store(runtime.checkpoint_path)
        terminal, = [row for row in persisted.list_recent_conversation_events('telegram:2222', limit=200)
            if row.get('event_type') == 'conversation.cron_run' and row.get('cron_id') == job.id]
        assert terminal['remaining_work'] == ([] if scope_complete else [prompt.rstrip('. ')])
    elif mode == 'hard-budget':
        assert client.execution_calls == 2
        assert any(row.tool_name == 'market_quote' and row.status == 'completed' for row in result['tool_results'])
    else:
        assert client.execution_calls == 2
        assert any(row.tool_name == 'code_mode' and row.output.get('reason') == 'code_mode_host_failure'
                   for row in result['tool_results'])
    message, = deliveries
    assert result['cron_delivery_status'] == 'sent'
    if mode == 'scope-stall-empty':
        assert reads == [read_key] and client.writer_calls == 0
        assert 'Tool selection kept returning' in message['text']
        assert result['execution_outcome']['status'] == 'failed'
        assert result['cron_failure_notice_sent'] is True
    elif mode == 'scope-stall-action-only':
        assert reads == [read_key] and client.writer_calls == 0
        assert message['text'].count(completed_action) == 1 and captured not in message['text']
        assert result['execution_outcome']['status'] == 'partially_succeeded'
    elif mode == 'hard-budget':
        assert reads == ['AAA']
        assert client.writer_calls == 0, (result.get('reached_iteration_limit'),
            result.get('cron_source_action_contract'), result.get('response_presentation'))
        assert 'AAA' in message['text'] and '37' in message['text']
        assert 'Some checks remain incomplete.' in message['text'] and completed_action not in message['text']
        assert all(row.tool_name != 'record_fixture_event' for row in result['tool_results'])
        assert result['execution_outcome']['status'] == 'partially_succeeded'
        assert crons.get_cron(job.id).last_result == 'partial_success'
    elif scope_complete:
        assert reads == [read_key] and client.writer_calls == 1
        assert captured in message['text'] and 'unconfirmed' not in message['text']
        assert result['execution_outcome']['status'] == 'succeeded'
        outcomes = result['response_presentation']['request_outcomes']
        assert outcomes['satisfied'] is True
        assert {row['value'] for row in outcomes['outcomes'][0]['evidence']} == {'137', '2028-04-09'}
    elif mode != 'failed':
        assert reads == ([read_key, empty_page.name] if has_unfinished_page else [read_key])
        assert client.writer_calls == 1 and captured in message['text']
        if with_action:
            assert message['text'].count(completed_action) == 1
        if with_action or has_unfinished_page:
            assert 'Additional source result pages remain unchecked.' in message['text']
        else:
            assert 'Some checks remain incomplete.' in message['text']
        assert result['execution_outcome']['status'] == 'partially_succeeded'
        assert crons.get_cron(job.id).last_result == 'partial_success'
    else:
        assert not reads and client.writer_calls == 0
        assert captured not in message['text'] and result['cron_failure_notice_sent'] is True
        assert result['execution_outcome']['status'] == 'failed'
        assert crons.get_cron(job.id).last_result.startswith('error:')


@pytest.mark.parametrize('mode,prompt', [
    ('verified', '検証した値の要約と HTML を添付。'),
    ('cleanup-busy', '予定を一件登録し、検証結果の HTML を添付。'),
    ('artifact-only', 'HTML を添付。'),
    ('summary-timeout', 'Özet ve HTML dosyası gönder.'),
    ('summary-incomplete', 'Rapporteer de bevestigde waarde samen met het HTML-bestand.'),
    ('pending', 'Incluye el informe HTML y resume el valor.'),
    ('changed', 'Fournis un résumé et joins le rapport HTML.'),
    ('changed-timeout', 'Voeg het rapport en een samenvatting toe.'),
])
def test_verified_scheduled_file_ends_execution_before_final_summary(tmp_path, monkeypatch, record_property, caplog, mode, prompt):
    from contextlib import closing

    from nullion import code_mode, crons
    from nullion.artifacts import artifact_root_for_principal
    from nullion.cron_delivery import _responsive_html_with_delivery_guard
    from nullion.policy import BoundaryKind, GLOBAL_PERMISSION_PRINCIPAL, BoundaryPolicyRule, PolicyMode
    from nullion.tools import ToolRegistry, ToolSpec, ToolRiskLevel, ToolSideEffectClass, ToolResult, _build_file_write_handler

    runtime = setup_runtime(tmp_path, monkeypatch)
    monkeypatch.setenv('NULLION_CODE_MODE', 'on')
    runtime.store.add_boundary_policy_rule(BoundaryPolicyRule(
        rule_id='verified-file', principal_id=GLOBAL_PERMISSION_PRINCIPAL,
        kind=BoundaryKind.FILESYSTEM_ACCESS, mode=PolicyMode.ALLOW, selector='*',
        created_by='fixture', created_at=datetime.now(UTC)))
    registry = ToolRegistry(filesystem_allowed_roots=(tmp_path,))
    reads, writes, calendar_events, contested_sessions = [], [], [], []
    cleanup_busy = mode == 'cleanup-busy'
    path = artifact_root_for_principal('telegram:2222') / 'verified.html'
    html = _responsive_html_with_delivery_guard('<!doctype html><html><body><h1>Value</h1><p>37</p></body></html>')

    def read(invocation):
        reads.append(invocation.invocation_id)
        return ToolResult(invocation.invocation_id, invocation.tool_name, 'completed', {'value': 37})

    handler = _build_file_write_handler(allowed_roots=(tmp_path,))
    def write(invocation):
        writes.append(invocation.invocation_id)
        return handler(invocation)

    registry.register(ToolSpec('report_value', 'Load report value', ToolRiskLevel.LOW, ToolSideEffectClass.READ,
        False, 5, capability_tags=('web',), input_schema={'type': 'object'}), read)
    registry.register(ToolSpec('file_write', 'Save report', ToolRiskLevel.LOW, ToolSideEffectClass.WRITE,
        False, 5, capability_tags=('local_files',), produced_artifact_extensions=('.html',),
        input_schema={'type': 'object'}), write)
    if cleanup_busy:
        def create_event(invocation):
            calendar_events.append(invocation.invocation_id)
            return ToolResult(invocation.invocation_id, invocation.tool_name, 'completed', {
                'action_receipt': {'type': 'action_receipt', 'action': 'created', 'object_type': 'calendar_event',
                                   'object_id': 'fixture-event', 'summary': '予定を一件登録しました。'}})

        registry.register(ToolSpec('record_fixture_event', 'Create calendar event', ToolRiskLevel.LOW,
            ToolSideEffectClass.ACCOUNT_WRITE, False, 5, capability_tags=('local_files',),
            input_schema={'type': 'object'}), create_event)

        finish_request = code_mode.finish_request
        def finish_with_competing_writer(state):
            identity = state.get('code_mode_session_id')
            if not identity:
                return finish_request(state)
            assert len(calendar_events) == 1 and path.read_text() == html
            contested_sessions.append(identity)
            with closing(sqlite3.connect(runtime.checkpoint_path)) as writer:
                writer.execute('BEGIN IMMEDIATE')
                return finish_request(state)

        monkeypatch.setattr(code_mode, 'finish_request', finish_with_competing_writer)
    execution_tools = ['report_value', 'file_write']
    if cleanup_busy:
        execution_tools.append('record_fixture_event')

    deliveries, send = telegram_boundary(monkeypatch)
    job = crons.add_cron('Report', '* * * * *', prompt, enabled=False,
        delivery_channel='telegram', delivery_target='2222', artifact_delivery_options={
            'requires_attachment_delivery': True, 'required_artifact_extensions': ['.html']})

    class Client:
        calls = 0
        summary_calls = 0
        def create(self, **kwargs):
            if protocol := workflow_provider_reply(kwargs, completion=True):
                return protocol
            self.calls += 1
            if self.calls == 1:
                required = [{'id': 'file', 'kind': 'artifact', 'description': 'HTML report'}]
                if mode != 'artifact-only':
                    required.insert(0, {'id': 'value', 'description': 'Value'})
                return tool_response('request_tool_scope', {
                    'capabilities': ['web', 'local_files'], 'tool_names': execution_tools,
                    'required_tool_names': execution_tools, 'artifact_extensions': ['.html'],
                    'required_outcomes': required})
            if self.calls == 2:
                program = "call_tool('report_value', {})\n"
                if cleanup_busy:
                    program += "call_tool('record_fixture_event', {})\n"
                program += f"call_tool('file_write', {{'path':{str(path)!r},'content':{html!r}}})"
                return tool_response('code_mode', {'tool_names': execution_tools, 'code': program})
            if self.calls == 3 or mode == 'pending' and self.calls == 4:
                assert kwargs.get('tools')
                facts = {'id': 'value', 'status': 'verified', 'evidence': [
                    {'invocation_id': reads[0], 'json_pointer': '/value', 'value': 37}]}
                artifact = {'id': 'file', 'status': 'verified', 'evidence': [
                    {'invocation_id': writes[0], 'json_pointer': '/artifact_path', 'value': str(path)}]}
                updates = ([artifact] if mode == 'artifact-only' or self.calls == 3 and mode == 'pending' else
                           [facts] if mode == 'pending' else [facts, artifact])
                reply = tool_response('request_tool_scope', {'capabilities': [], 'outcome_updates': updates})
                reply['content'][0]['id'] += f'-{self.calls}'
                return reply
            assert not kwargs.get('tools'), 'Production tools were reopened after verification'
            assert "use the language of the saved task" in kwargs["system"]
            self.summary_calls += 1
            assert self.summary_calls == 1
            if mode.startswith('changed'):
                path.write_text(html.replace('37', '99'))
            if mode in {'summary-timeout', 'changed-timeout'}:
                raise TimeoutError('The final summary request timed out')
            if mode == 'summary-incomplete':
                return {**text_response('The report included'),
                    'completion': {'status': 'incomplete', 'reason': 'max_output_tokens'}}
            return text_response('Verified value 37.')

    client = Client()
    started = time.monotonic()
    result = run_scheduled(job, client, runtime, registry, send)
    elapsed = time.monotonic() - started
    assert client.summary_calls == (0 if mode == 'artifact-only' else 1)
    assert len(reads) == len(writes) == 1
    assert elapsed < 4, elapsed
    record_property('verified_scheduled_report_seconds', elapsed)
    if cleanup_busy:
        assert len(calendar_events) == len(contested_sessions) == 1
        assert 'SQLITE_BUSY' in caplog.text
        assert result['cron_delivery_status'] == 'sent'
    if mode.startswith('changed'):
        assert all('bytes' not in item for item in deliveries)
        assert result['cron_report_failed'] and result['response_fulfilled'] is False
    else:
        summary_unavailable = mode in {'summary-timeout', 'summary-incomplete'}
        assert result['response_fulfilled'] is not summary_unavailable, result.get('execution_outcome')
        assert [item['bytes'] for item in deliveries if 'bytes' in item] == [html.encode()]
        if summary_unavailable:
            assert result['execution_outcome']['status'] == 'partially_succeeded'
            assert any('chat summary' in (item.get('caption') or '') for item in deliveries)


@pytest.mark.parametrize('recover', [True, False])
@pytest.mark.parametrize('transient_phase', [None, 'generate', 'review', 'generate_stream',
                                          'generate_complete_stream', 'generate_incomplete',
                                          'generate_stream_two', 'review_budget'])
def test_legacy_html_job_recovers_after_source_success_or_reports_failure_without_false_ok(tmp_path, monkeypatch, recover, transient_phase):
    from nullion import crons
    from nullion.tools import ToolRegistry, register_market_quote_tool
    from playwright.sync_api import sync_playwright
    runtime = setup_runtime(tmp_path, monkeypatch)
    monkeypatch.setenv('NULLION_ARTIFACT_MODEL_TIMEOUT_SECONDS', '120')
    deliveries, send = telegram_boundary(monkeypatch)
    registry = ToolRegistry()
    quote_calls = []
    def quotes(symbol, timeout):
        quote_calls.append(symbol)
        return {'symbol': symbol, 'price': 20 if symbol == 'AAA' else 10, 'change_percent': 2 if symbol == 'AAA' else -2,
                'regular_market_time': '2028-04-02T12:00:00Z'}
    register_market_quote_tool(registry, quote_fetcher=quotes)
    instructions = 'AAAとBBBの .html を添付。上昇は緑、下落は赤、時刻と価格を表示。'
    job = crons.add_cron('例', '* * * * *', instructions, delivery_channel='telegram', delivery_target='2222')
    job.next_run = (datetime.now(UTC)-timedelta(minutes=1)).isoformat()
    crons.save_crons([job])
    html = '<!doctype html><html><body><main><article style="background:green">AAA 20 +2% 2028-04-02 12:00 UTC</article><article style="background:red">BBB 10 -2% 2028-04-02 12:00 UTC</article></main></body></html>'
    # Split at a space: dropping prefix/suffix whitespace would corrupt the
    # visible source-backed value, even if the resulting HTML still parses.
    prefix = html[:html.index(' 20') + 1]
    class Client:
        agent_calls = 0
        contract_calls = 0
        recovery_calls = 0
        phase_calls = {}
        def create(self, **kwargs):
            protocol_reply = workflow_provider_reply(kwargs, completion=True)
            if protocol_reply is not None: return protocol_reply
            if not kwargs.get('tools'):
                payload = json.loads(kwargs['messages'][0]['content'][0]['text'])
                if 'extensions' in payload:
                    self.contract_calls += 1
                    return text_response(json.dumps({'delivery_kind': 'attachment', 'required_artifact_extensions': ['.html'],
                                                    'required_artifact_content_tokens': ['AAA', 'BBB']}))
                self.recovery_calls += 1
                assert payload['instructions'] == instructions
                assert payload['verification_scope'] == ['document_content', 'layout', 'source_grounding', 'required_source_checks', 'required_actions']
                assert payload['delivery_state'] == 'pending_runtime_delivery'
                rows = payload['verified_source_records']
                assert any(row.get('symbol') == 'AAA' and row.get('price') == 20 for row in rows)
                assert any(row.get('symbol') == 'BBB' and row.get('change_percent') == -2 for row in rows)
                from nullion.report_completion import MARKER
                contract = payload['report_outcome_contract']
                metadata = {'contract_id': contract['contract_id'], 'status': 'complete',
                    'all_material_requirements_enumerated': True, 'remaining_work': []}
                document = html.replace('</html>', '<!--'+MARKER+json.dumps(metadata)+'--></html>')
                self.generated_document = document
                phase = 'generate' if payload['existing_html'] is None else 'review'
                self.phase_calls[phase] = self.phase_calls.get(phase, 0) + 1
                if phase == 'review' and transient_phase == 'review_budget':
                    # External provider consumes reasoning tokens before its
                    # decision. The former 4k cap returned no output at all.
                    if kwargs['max_tokens'] < 4600:
                        response = text_response('')
                        response['completion'] = {
                            'status': 'incomplete', 'reason': 'max_output_tokens',
                            'usage': {'output_tokens': kwargs['max_tokens'],
                                      'reasoning_tokens': kwargs['max_tokens']},
                        }
                        return response
                if phase == 'generate' and transient_phase in {
                    'generate_stream', 'generate_complete_stream', 'generate_incomplete',
                    'generate_stream_two'
                }:
                    if self.phase_calls[phase] == 1:
                        fragment = document if transient_phase == 'generate_complete_stream' else prefix
                        kwargs['text_delta_callback'](fragment)
                        time.sleep(0.03)
                        if transient_phase == 'generate_incomplete':
                            response = text_response(fragment)
                            response['completion'] = {'status': 'incomplete', 'incomplete_reason': 'max_output_tokens'}
                            return response
                        from nullion.model_clients import ModelClientTimeoutError
                        raise ModelClientTimeoutError('Stream interrupted after document progress')
                    assert 'document_prefix' not in payload
                    received_prefix = kwargs['messages'][0]['content'][1]['text']
                    expected_prefix = prefix if self.phase_calls[phase] == 2 else html[:len(prefix) + 12]
                    assert received_prefix == expected_prefix
                    assert kwargs['timeout'] == (180 if self.phase_calls[phase] == 2 else 90)
                    assert 'raw HTML, never a JSON-escaped string' in kwargs['system']
                    if transient_phase == 'generate_stream_two' and self.phase_calls[phase] == 2:
                        kwargs['text_delta_callback'](html[len(prefix):len(prefix) + 12])
                        time.sleep(0.03)
                        from nullion.model_clients import ModelClientTimeoutError
                        raise ModelClientTimeoutError('Second stream made progress before interruption')
                    return text_response(document[len(received_prefix):])
                if phase == transient_phase and self.phase_calls[phase] == 1:
                    from nullion.model_clients import ModelClientTimeoutError
                    time.sleep(0.03)
                    raise ModelClientTimeoutError('Previously discarded artifact after a transient timeout')
                if phase == transient_phase:
                    assert kwargs['timeout'] == 180
                if phase == 'generate' and recover:
                    assert 'Do not output JSON' in kwargs['system']
                    return text_response(document)
                return text_response(json.dumps({'requirements_satisfied': recover, 'html': html if recover else ''}))
            self.agent_calls += 1
            if self.agent_calls == 1: return tool_response('market_quote', {'symbols': ['AAA', 'BBB']})
            raise TimeoutError('external provider timed out after the source results')
    client = Client()
    results = []
    def fire(job):
        result = run_scheduled(job, client, runtime, registry, send)
        results.append(result)
        return result
    runs = 3 if recover and transient_phase else 1
    elapsed = []
    for _ in range(runs):
        client.agent_calls = 0
        client.phase_calls = {}
        due = crons.get_cron(job.id)
        # Each run is its own occurrence, due after the previous one was delivered.
        due.next_run = datetime.now(UTC).isoformat()
        crons.save_crons([due])
        started = time.monotonic()
        scheduler=crons.CronScheduler(fire)
        scheduler._tick()
        from cron_scheduler_helpers import finish_scheduler
        finish_scheduler(scheduler)
        elapsed.append(time.monotonic() - started)
    result = results[0]
    assert client.contract_calls == 1
    assert sorted(quote_calls) == sorted(['AAA', 'BBB'] * runs)
    assert len(deliveries) == runs, result
    if transient_phase in {'generate_stream', 'generate_complete_stream', 'generate_incomplete',
                           'generate_stream_two'}:
        trace = result['cron_artifact_review_attempts']
        assert trace[0]['partial_document_chars'] == len(client.generated_document if transient_phase == 'generate_complete_stream' else prefix)
        if transient_phase != 'generate_complete_stream':
            assert trace[1]['prefix_chars'] == len(prefix)
        assert all(attempt['phase'] == 'generate' for attempt in trace)
    if runs > 1:
        assert sum(elapsed)/len(elapsed) < 2.5 and max(elapsed) < 3.5, elapsed
    stored = crons.get_cron(job.id)
    if recover or transient_phase in {'generate_stream', 'generate_complete_stream', 'generate_incomplete', 'generate_stream_two'}:
        assert stored.last_result == 'ok'
        assert 'bytes' in deliveries[0]
        delivered_html = deliveries[0]['bytes'].decode()
        assert 'AAA 20' in delivered_html and 'BBB 10' in delivered_html
        assert 'MEDIA:' not in (deliveries[0]['caption'] or '')
        with sync_playwright() as api:
            browser = api.chromium.launch()
            page = browser.new_page(viewport={'width': 390, 'height': 844})
            page.set_content(delivered_html)
            assert page.locator('article').count() == 2
            colors = page.locator('article').evaluate_all('nodes => nodes.map(n => getComputedStyle(n).backgroundColor)')
            assert colors == ['rgb(0, 128, 0)', 'rgb(255, 0, 0)']
            assert page.evaluate('document.body.scrollWidth <= innerWidth')
            browser.close()
        receipts = [json.loads(line) for line in (tmp_path/'data'/'delivery_receipts.jsonl').read_text().splitlines()]
        assert receipts[-1]['status'] == 'succeeded' and receipts[-1]['attachment_count'] == 1
    else:
        assert stored.last_result == 'partial_success', (deliveries, {
            key: result.get(key) for key in ('text', 'reason', 'response_presentation', 'cron_failure_notice',
                'model_timed_out', 'raw_tool_payload_blocked', 'cron_report_partial', 'cron_report_failed')})
        delivered_html = deliveries[0]['bytes'].decode()
        assert 'Partial report attached.' in deliveries[0]['caption']
        assert 'Partial report' in delivered_html and 'AAA' in delivered_html and 'BBB' in delivered_html
        assert result['execution_outcome']['status'] == 'partially_succeeded'
        assert result['response_fulfilled'] is False and result['artifact_delivery_satisfied'] is True
        assert result['execution_outcome']['delivery_succeeded'] is True
        assert len(result['execution_outcome']['artifacts_delivered']) == 1
    assert result['cron_delivery_status'] == 'sent'


@pytest.mark.parametrize('instructions', ['全メールの期限と対応を要約', 'لخّص مواعيد وإجراءات كل الرسائل'])
def test_email_report_after_43_source_calls_preserves_last_read_and_delivers_summary(tmp_path, monkeypatch, instructions):
    from nullion import crons
    from nullion.policy import BoundaryKind, GLOBAL_PERMISSION_PRINCIPAL, BoundaryPolicyRule, PolicyMode
    from nullion.tools import ToolRegistry, register_email_plugin, register_calendar_plugin
    runtime = setup_runtime(tmp_path, monkeypatch)
    for kind in (BoundaryKind.OUTBOUND_NETWORK, BoundaryKind.ACCOUNT_ACCESS):
        runtime.store.add_boundary_policy_rule(BoundaryPolicyRule(
            rule_id='many-read-'+kind.value, principal_id=GLOBAL_PERMISSION_PRINCIPAL,
            kind=kind, mode=PolicyMode.ALLOW, selector='*', created_by='fixture-user', created_at=datetime.now(UTC)))
    runtime.checkpoint(force=True)
    deliveries, send = telegram_boundary(monkeypatch)
    ids = [f'{i+1:016x}' for i in range(28)]
    reads, searches, calendars = [], [], []
    registry = ToolRegistry()
    def search(query, limit):
        searches.append(query)
        return [{'id': identifier, 'subject': f'更新 {i}', 'snippet': 'Search preview without deadline.'}
                for i, identifier in enumerate(ids[:limit])]
    def reader(identifier):
        reads.append(identifier)
        i = ids.index(identifier)
        return {'subject': f'更新 {i}', 'from': 'Example service', 'date': '2028-04-02',
                'body': f'Unique obligation {i:02}: renewal due 2028-05-{i+1:02}; amount {i+1} USD. '+('Supporting detail ' * 28)}
    def calendar(time_min, time_max, limit):
        calendars.append((time_min, time_max))
        return []
    register_email_plugin(registry, email_searcher=search, email_reader=reader)
    register_calendar_plugin(registry, calendar_lister=calendar)
    job = crons.add_cron('Reporte', '* * * * *', instructions, delivery_channel='telegram', delivery_target='2222')
    job.next_run = (datetime.now(UTC)-timedelta(minutes=1)).isoformat()
    crons.save_crons([job])
    class Client:
        agent_calls = 0
        repair_calls = 0
        def create(self, **kwargs):
            reviewed = report_layout_review(kwargs, '28 renovaciones')
            if reviewed is not None: return reviewed
            protocol_reply = workflow_provider_reply(kwargs, completion=True)
            if protocol_reply is not None: return protocol_reply
            if not kwargs.get('tools'):
                self.repair_calls += 1
                evidence = kwargs['messages'][0]['content'][0]['text']
                assert all(f'Unique obligation {i:02}:' in evidence for i in range(28))
                assert evidence.count('\"tool_name\": \"calendar_list\"') == 2
                if self.repair_calls == 1:
                    return {'stop_reason': 'end_turn', 'content': [],
                            'completion': {'status': 'incomplete', 'reason': 'max_output_tokens'}}
                return text_response(json.dumps({'requirements_satisfied': True, 'source_state': 'available',
                    'evidence_refs': [f'e{i}' for i in range(28)], 'report': '28 renovaciones: próximas fechas del 1 al 28 de mayo de 2028. La última vence el 2028-05-28 por 28 USD. No hay eventos existentes ni se creó ninguno.'}))
            self.agent_calls += 1
            if self.agent_calls == 1:
                return {'stop_reason': 'tool_use', 'content': [
                    {'type':'tool_use', 'id':'comprehensive-research', 'name':'request_tool_scope',
                     'input':{'capabilities':['connector'], 'tool_names':['email_search','email_read','calendar_list'],
                              'research_effort':'exhaustive', 'research_questions':['All 28 dated obligations and matching calendar entries']}},
                    *[
                    {'type': 'tool_use', 'id': f's{i}', 'name': 'email_search', 'input': {'query': f'fixture-{i}', 'limit': 28}}
                    for i in range(13)]]}
            if self.agent_calls == 2:
                calls = [{'type': 'tool_use', 'id': f'r{i}', 'name': 'email_read', 'input': {'id': identifier}}
                         for i, identifier in enumerate(ids)]
                calls += [{'type': 'tool_use', 'id': f'c{i}', 'name': 'calendar_list',
                           'input': {'start': f'2028-05-0{i+1}T00:00:00Z', 'end': '2028-06-01T00:00:00Z', 'max': 20}}
                          for i in range(2)]
                return {'stop_reason': 'tool_use', 'content': calls}
            return text_response('Unique obligation 27: renewal due 2028-05-28; amount 28 USD. Matching calendar events were checked.')
    client = Client()
    results = []
    def fire(job):
        result = run_scheduled(job, client, runtime, registry, send)
        results.append(result)
        return result
    scheduler=crons.CronScheduler(fire)
    scheduler._tick()
    from cron_scheduler_helpers import finish_scheduler
    finish_scheduler(scheduler)
    assert len(reads) == 28 and set(reads) == set(ids), results
    assert len(searches) == 13 and len(calendars) == 2, results
    assert client.repair_calls == 0
    assert len(deliveries) == 1 and '2028-05-28' in deliveries[0]['text'] and '28 USD' in deliveries[0]['text']
    assert 'Preview:' not in deliveries[0]['text']
    assert crons.get_cron(job.id).last_result == 'ok'
    assert results[0]['execution_outcome']['execution_succeeded'] is True
    completed = [event for event in runtime.store.list_events() if event.event_type == 'tool.invocation.completed']
    assert sum(event.payload.get('tool_name') == 'email_read' for event in completed) == 28


def test_scheduled_email_keeps_approval_path_after_research_closes(tmp_path, monkeypatch):
    from nullion import crons
    from nullion.policy import BoundaryKind, GLOBAL_PERMISSION_PRINCIPAL, BoundaryPolicyRule, PolicyMode
    from nullion.research_budget import current_budget
    from nullion.tools import ToolRegistry, ToolResult, ToolRiskLevel, ToolSideEffectClass, ToolSpec, register_email_plugin

    runtime = setup_runtime(tmp_path, monkeypatch)
    monkeypatch.setenv('NULLION_CODE_MODE', 'off')
    monkeypatch.setenv('NULLION_RESEARCH_WRITING_SECONDS', '60')
    for kind in (BoundaryKind.OUTBOUND_NETWORK, BoundaryKind.ACCOUNT_ACCESS):
        runtime.store.add_boundary_policy_rule(BoundaryPolicyRule(
            rule_id='scheduled-action-' + kind.value, principal_id=GLOBAL_PERMISSION_PRINCIPAL,
            kind=kind, mode=PolicyMode.ALLOW, selector='*', created_by='fixture', created_at=datetime.now(UTC)))
    runtime.checkpoint(force=True)
    deliveries, send = telegram_boundary(monkeypatch)
    registry = ToolRegistry()
    budgets = []

    def read_fares(invocation):
        budget, = budgets
        budget.finish_research('native_call_limit')
        budget.writing_started -= 45
        return ToolResult(invocation.invocation_id, invocation.tool_name, 'completed',
                          {'results': [{'title': '経路 A — 318 USD', 'url': 'https://example.test/fares'}]})

    registry.register(ToolSpec('web_search', 'Read available fares', ToolRiskLevel.LOW,
        ToolSideEffectClass.READ, False, 5, capability_tags=('web',)), read_fares)
    register_email_plugin(registry, email_searcher=lambda *args: [],
        email_sender=lambda *args: pytest.fail('An unapproved scheduled email was sent'))
    job = crons.add_cron('予約情報', '* * * * *',
        '料金を確認し、確認済みの結果を HTML メールで guest@example.test に送ってください。',
        enabled=False, delivery_channel='telegram', delivery_target='2222')
    html = '<html><body><h1>確認済みの料金</h1><p>経路 A — 318 USD</p></body></html>'

    class Client:
        rounds = 0

        def create(self, **kwargs):
            if response := workflow_provider_reply(kwargs, completion=True):
                return response
            self.rounds += 1
            if self.rounds == 1:
                return tool_response('request_tool_scope', {'capabilities': ['web', 'connector'],
                    'tool_names': ['web_search', 'email_send'], 'research_effort': 'standard',
                    'required_outcomes': [{'id': 'deliver', 'kind': 'action', 'description': '料金レポートを送信'}]})
            if self.rounds == 2:
                budgets.append(current_budget())
                return tool_response('web_search', {'query': '経路 A'})
            tools = {tool['name'] for tool in kwargs.get('tools', ())}
            if self.rounds == 3:
                assert 'email_send' in tools
                assert 'web_search' not in tools
                return tool_response('email_send', {'to': ['guest@example.test'],
                    'subject': '料金レポート', 'body': '経路 A — 318 USD', 'html_body': html})
            return text_response('料金レポートの承認が必要です。')

    from nullion.config import NullionSettings, TelegramSettings
    from nullion.workspace_notifications import broadcast_pending_approval

    settings = NullionSettings(telegram=TelegramSettings(bot_token='123456:synthetic', operator_chat_id='2222'))

    def notify_approval(job, channel, target, result):
        broadcast_pending_approval(runtime, result['approval_id'], settings=settings, include_origin=True)

    client = Client()
    result = run_scheduled(job, client, runtime, registry, send, notify_approval_required=notify_approval)
    email, = [row for row in result['tool_results'] if row.tool_name == 'email_send']
    assert email.output['reason'] == 'approval_required'
    approval = runtime.store.get_approval_request(result['approval_id'])
    assert approval.status.value == 'pending' and approval.context['tool_arguments']['html_body'] == html
    preview = Path(approval.context['html_preview_path']).read_bytes()
    upload, = [row for row in deliveries if 'bytes' in row]
    assert upload['bytes'] == preview and '318 USD' in preview.decode()


@pytest.mark.parametrize('instructions', [
    'Report new matching events with date, ticket link and price; otherwise stay silent.',
    '新しい該当イベントの日付、チケットリンク、価格を報告。該当なしなら通知不要。',
    'Informa eventos nuevos coincidentes con fecha, enlace y precio; si no hay, no envíes nada.',
])
@pytest.mark.parametrize('has_match', [True, False])
@pytest.mark.parametrize('legacy', [True, False])
@pytest.mark.parametrize('discovery', ['files', 'previews'])
def test_scheduled_monitor_recovers_sources_without_internal_docs_and_respects_silence(tmp_path, monkeypatch, instructions, has_match, legacy, discovery):
    from nullion import crons
    from nullion.policy import BoundaryKind, GLOBAL_PERMISSION_PRINCIPAL, BoundaryPolicyRule, PolicyMode
    from nullion.tools import (ToolRegistry, ToolSpec, ToolRiskLevel, ToolSideEffectClass,
                              _build_skill_pack_read_handler, _build_file_read_handler,
                              _build_web_search_handler, register_web_fetch_tool)
    from nullion.skill_pack_installer import read_skill_pack_reference
    runtime = setup_runtime(tmp_path, monkeypatch)
    for kind in (BoundaryKind.OUTBOUND_NETWORK, BoundaryKind.FILESYSTEM_ACCESS):
        runtime.store.add_boundary_policy_rule(BoundaryPolicyRule(
            rule_id='monitor-'+kind.value, principal_id=GLOBAL_PERMISSION_PRINCIPAL,
            kind=kind, mode=PolicyMode.ALLOW, selector='*', created_by='fixture-user', created_at=datetime.now(UTC)))
    runtime.checkpoint(force=True)
    registry = ToolRegistry(filesystem_allowed_roots=(tmp_path,))
    registry.register(ToolSpec('file_read', 'Read saved checkpoint', ToolRiskLevel.LOW, ToolSideEffectClass.READ, False, 2),
                      _build_file_read_handler(tmp_path, allowed_roots=(tmp_path,)))
    registry.register(ToolSpec('skill_pack_read', 'Read installed reference', ToolRiskLevel.LOW, ToolSideEffectClass.READ, False, 2,
                              capability_tags=('skill_pack',)), _build_skill_pack_read_handler())
    checkpoints = []
    for i in range(22 if discovery == 'files' else 2):
        path = tmp_path / f'checkpoint-{i}.json'
        path.write_text('Previous unrelated state ' * 200 if discovery == 'files' else
                        json.dumps({'reported_events': [{'id': 'already-reported-'+str(i)}]}))
        checkpoints.append(path)
    searches = []
    def search(query, limit):
        searches.append(query)
        return [{'title': f'Preview {i}', 'snippet': 'Repeated discovery context ' * 60,
                 'url': f'https://example.org/preview/{i}'} for i in range(6)]
    registry.register(ToolSpec('web_search', 'Search public listings', ToolRiskLevel.LOW,
                               ToolSideEffectClass.READ, False, 2), _build_web_search_handler(search))
    docs = read_skill_pack_reference('nullion/web-research', 'README.md')
    source = 'SOURCE_EVENT: Club Q, 2028-04-09, Venue Q, USD 25, https://example.org/tickets/q.' if has_match else 'SOURCE_EVENT: Other current listings are present. None matches the monitored event.'
    reads = []
    def fetch(url, timeout):
        reads.append(url)
        return {'url': url, 'title': 'Current event listings', 'text': source, 'status_code': 200}
    register_web_fetch_tool(registry, fetch)
    deliveries, send = telegram_boundary(monkeypatch)
    job = crons.add_cron('Monitor', '* * * * *', instructions, enabled=False, delivery_channel='telegram', delivery_target='2222',
                         artifact_delivery_options={} if legacy else {'alert_delivery_mode': 'verified_matches_only'})
    elapsed = []
    for _ in range(3):
        class Client:
            agent_calls = 0
            repair_calls = 0
            policy_calls = 0
            def create(self, **kwargs):
                protocol_reply = workflow_provider_reply(kwargs, completion=False)
                if protocol_reply is not None: return protocol_reply
                if not kwargs.get('tools'):
                    system = str(kwargs.get('system', ''))
                    if system.startswith('You are a material-requirements planner'):
                        packet=json.loads(kwargs['messages'][0]['content'][0]['text'])
                        return text_response(json.dumps({**fixture_source_plan(packet,scope='evidence_summary'), 'all_material_requirements_enumerated': True,
                            'material_requirements': [{'requirement': 'Verify current monitored source records',
                                'requirement_kind': 'fact', 'evidence_subject_id': 'monitor',
                                'eligible_evidence_tool_names': ['web_fetch']}]}))
                    if system.startswith('You are a semantic completion reviewer'):
                        payload = json.loads(kwargs['messages'][0]['content'][0]['text'])
                        row = payload['material_requirement_contract'][0]
                        ids = [r['invocation_id'] for r in payload['tool_evidence']
                               if r['tool_name'] == 'web_fetch' and r['status'] == 'completed']
                        assert ids and 'SOURCE_EVENT' in json.dumps(payload['tool_evidence'])
                        complete = payload['draft_final_response'] != docs
                        return text_response(json.dumps({**fixture_source_assessment(payload,conclusion='limited'), 'disposition': 'complete' if complete else 'retry',
                            'all_material_requirements_enumerated': True, 'unresolved_requirements': [],
                            'material_requirements': [{'requirement_id': row['requirement_id'],
                                'requirement': row['requirement'], 'requirement_kind': row['requirement_kind'],
                                'satisfied': complete, 'draft_covered': complete,
                                'evidence_invocation_ids': ids if complete else []}]}))
                    prompt = kwargs['messages'][0]['content'][0]['text']
                    if str(kwargs.get('system', '')).startswith('Classify delivery'):
                        self.policy_calls += 1
                        assert 'SOURCE_EVENT' in prompt
                        return text_response(json.dumps({'decision': 'send' if has_match else 'silent',
                            'reason': 'verified_match' if has_match else 'no_verified_match'}))
                    self.repair_calls += 1
                    evidence_text = prompt.split('Verified compact tool evidence from this run:\n', 1)[1].split('\n\n', 1)[0]
                    rows = json.loads(evidence_text)
                    assert 'SOURCE_EVENT' in evidence_text and 'skill_pack_read' not in evidence_text
                    assert docs not in evidence_text
                    if discovery == 'previews':
                        assert 'already-reported-0' in evidence_text and 'already-reported-1' in evidence_text
                    if self.repair_calls == 1:
                        return text_response(json.dumps({'requirements_satisfied': True, 'source_state': 'empty',
                            'evidence_refs': ['e0'], 'report': 'No new matching events.'}))
                    assert 'report_not_grounded_or_complete' in prompt
                    refs = [row['evidence_id'] for row in rows if row.get('tool_name') == 'web_fetch']
                    assert refs
                    report = 'Club Q — 2028-04-09, Venue Q, USD 25. Tickets: https://example.org/tickets/q.' if has_match else 'No new matching event was found in the checked listings.'
                    return text_response(json.dumps({'requirements_satisfied': True, 'source_state': 'available',
                        'evidence_refs': refs, 'report': report if has_match or not legacy else '',
                        **({'delivery_decision': 'send' if has_match else 'silent',
                            'delivery_reason': 'report' if has_match else 'no_verified_match'} if legacy else {})}))
                self.agent_calls += 1
                if self.agent_calls == 1:
                    calls = [{'type': 'tool_use', 'id': 'checkpoint-'+str(i), 'name': 'file_read', 'input': {'path': str(path)}}
                             for i, path in enumerate(checkpoints)]
                    if discovery == 'previews':
                        calls = [{'type': 'tool_use', 'id': 'preview-'+str(i), 'name': 'web_search',
                                  'input': {'query': f'listing {i}', 'limit': 6}} for i in range(20)] + calls
                    calls.append({'type': 'tool_use', 'id': 'reference', 'name': 'skill_pack_read',
                                  'input': {'pack_id': 'nullion/web-research', 'path': 'README.md'}})
                    return {'stop_reason': 'tool_use', 'content': calls}
                if self.agent_calls == 2:
                    return tool_response('web_fetch', {'url': 'https://example.org/events'})
                return text_response(docs)
        client = Client()
        before = len(deliveries)
        started = time.monotonic()
        outcome = run_scheduled(job, client, runtime, registry, send)
        elapsed.append(time.monotonic()-started)
        assert outcome['response_fulfilled'] is True, outcome
        assert outcome['execution_outcome']['execution_succeeded'] is True, outcome
        assert client.repair_calls == 2 and client.policy_calls == (0 if legacy else 1)
        assert any(r.tool_name == 'web_fetch' and r.status == 'completed' for r in outcome['tool_results'])
        if has_match:
            assert outcome['cron_delivery_status'] == 'sent'
            assert len(deliveries) == before + 1
            text = deliveries[-1]['text']
            assert '2028-04-09' in text and 'USD 25' in text and 'https://example.org/tickets/q' in text
            assert 'Skill pack:' not in text and 'still open' not in text and 'could not finish' not in text
        else:
            assert outcome['cron_delivery_status'] == 'silent'
            assert len(deliveries) == before
        runtime.checkpoint(force=True)
    assert reads == ['https://example.org/events'] * 3
    assert len(searches) == (60 if discovery == 'previews' else 0)
    assert sum(elapsed)/len(elapsed) < 2.5 and max(elapsed) < 3.5, elapsed
    assert any(event.event_type == 'cron.delivery.agent_preflight' and event.payload.get('stage') == 'final_repaired'
               for event in runtime.store.list_events())
    from nullion.runtime_persistence import load_runtime_store
    restored = load_runtime_store(tmp_path/'runtime.db')
    assert any(event.event_type == ('cron.delivery.sent' if has_match else 'cron.delivery.silent')
               for event in restored.list_events())


@pytest.mark.parametrize(('prompt', 'quote_request'), [
    ('Run this saved report.', 'Give me the BBB quote.'),
    ('保存済みのレポートを実行して。', 'BBBの株価も教えて。'),
    ('Ejecuta este informe guardado.', 'Dime también el precio de BBB.'),
])
@pytest.mark.parametrize('foreground_mode', ['implicit', 'declared', 'mixed', 'mixed-local',
                                             'mixed-first', 'mixed-after'])
def test_manual_report_start_receipt_survives_extra_foreground_source_requirements(tmp_path, monkeypatch, prompt, quote_request, foreground_mode):
    from fastapi.testclient import TestClient
    from nullion import crons, config, web_app
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.config import NullionSettings
    from nullion.policy import BoundaryKind, GLOBAL_PERMISSION_PRINCIPAL, BoundaryPolicyRule, PolicyMode
    from nullion.tools import (ToolRegistry, ToolSpec, ToolRiskLevel, ToolSideEffectClass,
        _build_file_read_handler, register_market_quote_tool)
    runtime = setup_runtime(tmp_path, monkeypatch)
    monkeypatch.setenv('NULLION_MEMORY_ENABLED', '0')
    monkeypatch.setenv('NULLION_CODE_MODE', 'off')
    monkeypatch.setenv('NULLION_ENV_FILE', str(tmp_path/'home'/'.env'))
    from nullion import preferences
    monkeypatch.setattr(preferences, '_PREFS_PATH', tmp_path/'home'/'preferences.json')
    from nullion import turn_context_policy
    monkeypatch.setattr(turn_context_policy, '_active_connector_provider_context', lambda: ({
        'provider_id': 'fixture-account', 'active_app_ids': ['google-mail'],
        'structured_tools': ['email_read', 'email_search'],
    },))
    runtime.store.add_boundary_policy_rule(BoundaryPolicyRule(
        rule_id='manual-history-network', principal_id=GLOBAL_PERMISSION_PRINCIPAL,
        kind=BoundaryKind.OUTBOUND_NETWORK, mode=PolicyMode.ALLOW, selector='*',
        created_by='fixture-user', created_at=datetime.now(UTC)))
    registry = ToolRegistry(filesystem_allowed_roots=(tmp_path,))
    register_market_quote_tool(registry, quote_fetcher=lambda symbol, timeout: {
        'symbol': symbol, 'price': 37 if symbol == 'BBB' else 20})
    local_read = foreground_mode == 'mixed-local'
    mixed = foreground_mode in {'mixed', 'mixed-local', 'mixed-first', 'mixed-after'}
    separated = foreground_mode in {'mixed-first', 'mixed-after'}
    foreground_tool = 'file_read' if local_read else 'market_quote'
    foreground_value = 'fixture-local-680' if local_read else '37 USD'
    foreground_arguments = {'symbols': ['BBB']}
    capabilities = ['scheduler_run']
    required_tools = ['run_cron']
    if local_read:
        fixture = tmp_path / 'foreground.txt'
        fixture.write_text(foreground_value + '\n')
        runtime.store.add_boundary_policy_rule(BoundaryPolicyRule(
            rule_id='manual-history-filesystem', principal_id=GLOBAL_PERMISSION_PRINCIPAL,
            kind=BoundaryKind.FILESYSTEM_ACCESS, mode=PolicyMode.ALLOW, selector='*',
            created_by='fixture-user', created_at=datetime.now(UTC)))
        registry.register(ToolSpec('file_read', 'Read a fixture', ToolRiskLevel.LOW,
            ToolSideEffectClass.READ, False, 5, capability_tags=('local_files',)),
            _build_file_read_handler(tmp_path, allowed_roots=(tmp_path,)))
        registry.register(ToolSpec('terminal_exec', 'Shell', ToolRiskLevel.HIGH,
            ToolSideEffectClass.DANGEROUS_EXEC, True, 5), lambda _: pytest.fail('Native file read was replaced by shell.'))
        foreground_arguments = {'path': str(fixture)}
        capabilities.append('local_files')
        required_tools.append(foreground_tool)
        prompt = f'{prompt} {fixture}'
    elif mixed:
        capabilities.append('market_data')
        prompt = f'{prompt} {quote_request}'
    requested_tools = list(dict.fromkeys(['email_read', 'email_search', *required_tools,
        *([foreground_tool] if mixed else [])]))
    def unused_account_adapter(invocation):
        raise AssertionError('The foreground dispatch must not execute background source reads')
    for name in ('email_read', 'email_search'):
        registry.register(ToolSpec(name=name, description='Connected account read', risk_level=ToolRiskLevel.LOW,
            side_effect_class=ToolSideEffectClass.READ, requires_approval=False, timeout_seconds=10), unused_account_adapter)
    task = 'أخبرني بسعر AAA'
    class Client:
        ident = ''
        scoped = False
        dispatched = False
        foreground_started = False
        calls = []
        def create(self, **kwargs):
            protocol_reply = workflow_provider_reply(kwargs, completion=True)
            if protocol_reply is not None: return protocol_reply
            names = {row['name'] for row in kwargs.get('tools', [])}
            system = str(kwargs.get('system') or '')
            messages = json.dumps(kwargs.get('messages', []), ensure_ascii=False)
            self.calls.append({'names': sorted(names), 'dispatched': self.dispatched,
                'task_in_messages': task in messages})
            if 'select_attachment_format' in names:
                return tool_response('select_attachment_format', {'extension': None, 'confidence': 1})
            if not names and 'web_action' in system and 'scheduler_action' in system:
                return text_response(json.dumps({'web_action': 'none', 'scheduler_action': 'run',
                    'scheduler_selection_policy': 'user_selected', 'skill_pack_action': 'connector',
                    'connector_app_ids': ['google-mail'], 'connector_source_user_requested': True,
                    'connector_source_evidence': f'{prompt} id={self.ident}',
                    'requested_tool_names': requested_tools,
                    'required_tool_names': required_tools, 'confidence': 1}))
            if not names:
                return text_response('{}')
            if self.dispatched and 'market_quote' in names and 'run_cron' not in names:
                if '"tool_result"' not in messages:
                    return tool_response('market_quote', {'symbols': ['AAA']})
                return text_response('AAA السعر 20 USD.')
            if 'request_tool_scope' in names and not self.scoped:
                self.scoped = True
                return tool_response('request_tool_scope', {'capabilities': capabilities,
                    'tool_names': requested_tools, 'required_tool_names': required_tools,
                    'scheduler_action': 'run', 'scheduler_selection_policy': 'user_selected',
                    **({'required_outcomes': [
                        {'id': 'dispatch', 'description': '保存済みレポートの実行開始', 'kind': 'action'},
                        {'id': 'delivery', 'description': 'Entrega programada', 'kind': 'scheduled_delivery'},
                        {'id': 'unchanged', 'description': '無効のままにする', 'kind': 'schedule_disabled'},
                    ]} if foreground_mode == 'declared' else {})})
            if 'run_cron' in names and separated and not self.foreground_started:
                if (foreground_mode == 'mixed-after') is self.dispatched:
                    self.foreground_started = True
                    assert foreground_tool in names
                    return tool_response(foreground_tool, foreground_arguments)
            if 'run_cron' in names and not self.dispatched:
                self.dispatched = True
                dispatch = tool_response('run_cron', {'id': self.ident})
                if mixed and not separated:
                    assert foreground_tool in names
                    if local_read:
                        assert 'terminal_exec' not in names
                    dispatch['content'].extend(tool_response(foreground_tool, foreground_arguments)['content'])
                return dispatch
            if mixed and 'run_cron' in names:
                if local_read:
                    assert foreground_value in messages
                    return text_response(f'{foreground_value}. بدأ التقرير المحفوظ.')
                assert 'BBB' in messages and '37' in messages
                return text_response('BBB السعر 37 USD. بدأ التقرير المحفوظ.')
            raise AssertionError('Foreground request continued after the scheduler accepted the saved report')
    model = Client()
    class ObservedOrchestrator(AgentOrchestrator):
        def __init__(self, **kwargs):
            super().__init__(**kwargs)
            self.results = []
        def run_turn(self, *args, **kwargs):
            result = super().run_turn(*args, **kwargs)
            self.results.append(result)
            return result
    orchestrator = ObservedOrchestrator(model_client=model)
    settings = NullionSettings(doctor_enabled=False)
    monkeypatch.setattr(config, 'load_settings', lambda *args, **kwargs: settings)
    monkeypatch.setattr(web_app, 'load_settings', lambda *args, **kwargs: settings)
    monkeypatch.setattr(crons.CronScheduler, 'start', lambda self: None)
    app = web_app.create_app(runtime, orchestrator=orchestrator, registry=registry)
    with TestClient(app) as client:
        created = client.post('/api/crons', json={'name': 'ملخص', 'schedule': '* * * * *',
            'task': task, 'enabled': False, 'delivery_channel': 'web', 'delivery_target': 'web:receipt-history'}).json()
        model.ident = created['job']['id']
        result = client.post('/api/chat', json={'text': f'{prompt} id={model.ident}', 'conversation_id': 'web:receipt-history', 'turn_id': 'manual-start'})
        assert result.status_code == 200, result.text
        body = result.json()
        turns = runtime.store.list_recent_conversation_events('web:receipt-history', event_type='conversation.chat_turn', limit=20)
        foreground = next(row for row in turns if row.get('turn_id') == 'manual-start')
        receipt = next(row['output'] for row in foreground['tool_results'] if row['tool_name'] == 'run_cron')
        assert receipt['delivery_status'] == 'deferred'
        assert (foreground_value if mixed else receipt['message']) in json.dumps(body, ensure_ascii=False)
        if mixed:
            assert foreground_value in foreground['assistant_reply']
            assert foreground['manual_cron_independent_outcomes'] is True
            source = next(row for row in foreground['tool_results'] if row['tool_name'] == foreground_tool)
            assert source['status'] == 'completed'
            if local_read:
                assert source['output']['content'].strip() == foreground_value
        else:
            assert foreground['assistant_reply'] == receipt['message']
        scope = next(row['output'] for row in foreground['tool_results'] if row['tool_name'] == 'request_tool_scope')
        assert set(scope['requested_required_tool_names']) == set(required_tools)
        if mixed:
            assert not (scope.get('request_outcomes') or {}).get('outcomes')
        dispatched = next(result for result in orchestrator.results
                          if any(tool.tool_name == 'run_cron' for tool in result.tool_results))
        if dispatched.response_fulfilled is not True:
            from pathlib import Path
            from dataclasses import asdict
            Path('/outputs/request-outcome-contract/scheduler-outcome-failure.json').write_text(json.dumps({
                'calls': model.calls,
                'results': [asdict(row) for row in dispatched.tool_results],
                'metadata': dispatched.invocation_metadata}, ensure_ascii=False, indent=2, default=str))
        assert dispatched.response_fulfilled is True
        expected_last = foreground_tool if mixed and foreground_mode != 'mixed-first' else 'run_cron'
        assert dispatched.tool_results[-1].tool_name == expected_last
        assert foreground['artifact_paths'] == []
        deadline = time.monotonic()+5
        while time.monotonic() < deadline:
            turns = runtime.store.list_recent_conversation_events('web:receipt-history', event_type='conversation.chat_turn', limit=20)
            if any(row.get('cron_id') == model.ident for row in turns): break
            time.sleep(0.02)
        report = next(row for row in turns if row.get('cron_id') == model.ident)
        assert '20 USD' in report['assistant_reply']
        # This endpoint backfills from durable SQLite, while chat/report
        # completion deliberately persists off the response hot path.
        from nullion.runtime_checkpoints import wait_runtime_checkpoints
        assert wait_runtime_checkpoints(runtime, timeout=5)
        cache_key = str(runtime.checkpoint_path.resolve())
        web_app._RUNTIME_HISTORY_SYNC_MTIMES[cache_key] = runtime.checkpoint_path.stat().st_mtime
        web_app._RUNTIME_HISTORY_SYNC_CHECKED_AT[cache_key] = time.monotonic()
        history = client.get('/api/chat/history/web%3Areceipt-history?sync_runtime=1').json()
        def is_foreground_reply(row):
            return row['role'] == 'bot' and (foreground_value in row['text'] if mixed else row['text'] == receipt['message'])
        if not any(map(is_foreground_reply, history['messages'])):
            import sqlite3
            from pathlib import Path
            from nullion.chat_store import get_chat_store
            with sqlite3.connect(runtime.checkpoint_path) as db:
                durable = [json.loads(row[0]) for row in db.execute('SELECT payload FROM conversation_events')]
            Path('/outputs/request-outcome-contract/manual-history-failure.json').write_text(json.dumps({
                'receipt': receipt, 'memory_turns': turns, 'durable': durable, 'history': history,
                'history_path': str(get_chat_store()._path), 'runtime_path': str(runtime.checkpoint_path)},
                ensure_ascii=False, indent=2))
        assert any(map(is_foreground_reply, history['messages'])), history
        assert crons.get_cron(model.ident).enabled is False


@pytest.mark.parametrize('instructions', ['Report the complete quote list and source timestamps.', 'すべての銘柄価格と取得時刻を報告。', 'Informa todos los precios y sus horas de origen.'])
@pytest.mark.parametrize('writer_recovers', [True, False], ids=['writer-recovers', 'writer-also-times-out'])
def test_model_timeout_report_retains_all_completed_quote_rows(tmp_path, monkeypatch, instructions, writer_recovers):
    from nullion import crons
    from nullion.model_clients import ModelClientTimeoutError
    from nullion.policy import BoundaryKind, GLOBAL_PERMISSION_PRINCIPAL, BoundaryPolicyRule, PolicyMode
    from nullion.research_budget import current_budget
    from nullion.tools import ToolRegistry, register_market_quote_tool
    monkeypatch.setenv("NULLION_RESEARCH_WRITING_SECONDS", "60")
    runtime = setup_runtime(tmp_path, monkeypatch)
    runtime.store.add_boundary_policy_rule(BoundaryPolicyRule(
        rule_id='complete-quotes-network', principal_id=GLOBAL_PERMISSION_PRINCIPAL,
        kind=BoundaryKind.OUTBOUND_NETWORK, mode=PolicyMode.ALLOW, selector='*',
        created_by='fixture-user', created_at=datetime.now(UTC)))
    deliveries, send = telegram_boundary(monkeypatch)
    symbols = [f'SYM{i:02}' for i in range(16)]
    reads = []
    def fetch(symbol, timeout):
        reads.append(symbol)
        return {'symbol': symbol, 'price': 20, 'previous_close': 19, 'change': 1, 'change_percent': 4.5,
            'day_high': 21, 'day_low': 19, 'volume': 200000, 'currency': 'USD', 'exchange': 'NASDAQ',
            'regular_market_time': '2026-10-05T19:23:00Z',
            'source_url': f'https://example.test/finance/chart/{symbol}?interval=1d&range=5d'}
    registry = ToolRegistry(filesystem_allowed_roots=(tmp_path,))
    register_market_quote_tool(registry, quote_fetcher=fetch)
    job = crons.add_cron('価格', '* * * * *', instructions, enabled=False,
        delivery_channel='telegram', delivery_target='2222')
    class Client:
        calls = 0
        def create(self, **kwargs):
            protocol_reply = workflow_provider_reply(kwargs, completion=True)
            if protocol_reply is not None: return protocol_reply
            if not kwargs.get('tools'):
                assert current_budget().writing_remaining() == 0
                assert 1 < kwargs['timeout'] <= 60
                evidence = kwargs['messages'][0]['content'][0]['text'].split('Verified compact tool evidence from this run:\n',1)[1].split('\n\n',1)[0]
                rows = json.loads(evidence)
                quotes = rows[0]['source_records']
                assert {row['symbol'] for row in quotes if row.get('symbol')} == set(symbols)
                assert all(row['regular_market_time'] == '2026-10-05T19:23:00Z' for row in quotes if row.get('symbol'))
                if not writer_recovers:
                    raise ModelClientTimeoutError('Simulated fallback writer timeout')
                return text_response(json.dumps({'requirements_satisfied': True, 'source_state': 'available',
                    'evidence_refs': ['e0'], 'delivery_decision': 'send', 'delivery_reason': 'report',
                    'report': '\n'.join(f'{symbol}: 20 USD as of 2026-10-05T19:23:00Z' for symbol in symbols)}))
            self.calls += 1
            if self.calls == 1:
                return tool_response('market_quote', {'symbols': symbols})
            budget = current_budget()
            budget.finish_research('simulated_prior_writer')
            budget.writing_started -= 120
            raise ModelClientTimeoutError('Simulated provider timeout after all quote reads completed')
    elapsed = []
    for _ in range(3):
        reads.clear()
        start = time.monotonic()
        result = run_scheduled(job, Client(), runtime, registry, send)
        elapsed.append(time.monotonic()-start)
        assert sorted(reads) == symbols
        message = deliveries[-1]['text']
        if writer_recovers:
            assert result['execution_outcome']['execution_succeeded'] is True, result
            assert all(symbol+': 20 USD' in message for symbol in symbols)
        else:
            assert not result.get('cron_report_failed')
            assert result['response_fulfilled'] is False
            assert result['execution_outcome']['status'] == 'partially_succeeded'
            assert result['cron_agent_final_repair_failure'] == 'model_timeout'
            assert result['cron_agent_final_repair_attempts'] == 2
            assert all(symbol+': $20.00' in message for symbol in symbols), message
            assert message.count('2026-10-05T19:23:00Z') == len(symbols), message
            assert 'Some checks remain incomplete.' in message, message
    assert len(deliveries) == 3
    assert sum(elapsed)/len(elapsed) < 2.5 and max(elapsed) < 3.5, elapsed


@pytest.mark.parametrize('instructions', ['Attach an .html report with source ranges and timestamps.', '出典の年間範囲と時刻を含む .html を添付。', 'Adjunta un informe .html con rangos y horas de origen.'])
def test_html_producer_preserves_annual_ranges_without_review_or_regeneration(tmp_path, monkeypatch, instructions):
    from nullion import crons
    from nullion.artifacts import artifact_root_for_principal
    from nullion.policy import BoundaryKind, GLOBAL_PERMISSION_PRINCIPAL, BoundaryPolicyRule, PolicyMode
    from nullion.tools import ToolRegistry, ToolSpec, ToolRiskLevel, ToolSideEffectClass, register_market_quote_tool, _build_file_write_handler
    runtime = setup_runtime(tmp_path, monkeypatch)
    for kind in (BoundaryKind.OUTBOUND_NETWORK, BoundaryKind.FILESYSTEM_ACCESS):
        runtime.store.add_boundary_policy_rule(BoundaryPolicyRule(
            rule_id='range-report-'+kind.value, principal_id=GLOBAL_PERMISSION_PRINCIPAL,
            kind=kind, mode=PolicyMode.ALLOW, selector='*', created_by='fixture-user', created_at=datetime.now(UTC)))
    registry = ToolRegistry(filesystem_allowed_roots=(tmp_path,))
    register_market_quote_tool(registry, quote_fetcher=lambda symbol, timeout: {
        'symbol': symbol, 'price': 20, 'day_low': 19, 'day_high': 21,
        'fifty_two_week_low': 10, 'fifty_two_week_high': 50,
        'regular_market_time': '2026-10-05T20:00:00Z', 'source_url': 'https://example.test/quote/AAA'})
    registry.register(ToolSpec('file_write', 'Write report', ToolRiskLevel.MEDIUM,
        ToolSideEffectClass.WRITE, False, 20), _build_file_write_handler(allowed_roots=(tmp_path,)))
    deliveries, send = telegram_boundary(monkeypatch)
    job = crons.add_cron('Ranges', '* * * * *', instructions, enabled=False,
        delivery_channel='telegram', delivery_target='2222', artifact_delivery_options={
            'requires_attachment_delivery': True, 'required_artifact_extensions': ['.html'],
            'required_artifact_content_tokens': ['AAA'], 'deliver_required_extensions_only': True})
    path = artifact_root_for_principal('telegram:2222')/'range-report.html'
    incomplete = '<!doctype html><html><body>AAA 20; range 19–21</body></html>'
    complete = '<!doctype html><html><body>AAA 20; annual range 10–50; 2026-10-05T20:00:00Z; news unavailable</body></html>'
    class Client:
        calls = 0
        reviews = 0
        def create(self, **kwargs):
            protocol_reply = workflow_provider_reply(kwargs, completion=True)
            if protocol_reply is not None: return protocol_reply
            if not kwargs.get('tools'):
                payload = json.loads(kwargs['messages'][0]['content'][0]['text'])
                quotes = [row for row in payload['verified_source_records'] if row.get('symbol') == 'AAA']
                assert len(quotes) == 1
                assert (quotes[0]['fifty_two_week_low'], quotes[0]['fifty_two_week_high']) == (10, 50)
                assert quotes[0]['regular_market_time'] == '2026-10-05T20:00:00Z'
                if payload['existing_html'] is None:
                    assert 'Use annual range and quote timestamp' in payload['prior_review_issues']
                    return text_response(complete)
                self.reviews += 1
                accepted = payload['existing_html'] == complete
                return text_response(json.dumps({'requirements_satisfied': accepted, 'html': '',
                    'issues': [] if accepted else ['Use annual range and quote timestamp'], 'edits': []}))
            self.calls += 1
            if self.calls == 1: return tool_response('market_quote', {'symbols': ['AAA']})
            if self.calls == 2: return tool_response('file_write', {'path': str(path), 'content': complete})
            return text_response('Report attached.\nMEDIA:'+str(path))
    client = Client()
    result = run_scheduled(job, client, runtime, registry, send)
    assert result['execution_outcome']['execution_succeeded'] is True, result
    assert result['artifact_delivery_satisfied'] is True, result
    assert client.reviews == 0 and client.calls == 3
    assert len(deliveries) == 1
    uploaded = deliveries[0]['bytes']
    assert uploaded == path.read_bytes()
    assert 'AAA 20; annual range 10–50; 2026-10-05T20:00:00Z; news unavailable'.encode() in uploaded
    assert 'range 19–21'.encode() not in uploaded
    assert any(event.event_type == 'tool.invocation.completed' and event.payload.get('tool_name') == 'market_quote'
               for event in runtime.store.list_events())
    assert any(event.event_type == 'tool.invocation.completed' and event.payload.get('tool_name') == 'file_write'
               for event in runtime.store.list_events())


@pytest.mark.parametrize(("answer", "verified_match"), [
    ("\u200b", False), ("\u200b", True), ("Observación confirmada.", False),
])
def test_invisible_cron_output_does_not_send_a_header_only_notice(tmp_path, monkeypatch, answer, verified_match):
    from nullion import crons
    from nullion.cron_delivery import CronRunDeliveryCallbacks, run_cron_delivery_workflow, scheduled_task_delivery_text
    from nullion.events import make_event
    from nullion.runtime_persistence import load_runtime_store
    from nullion.tools import ToolResult

    runtime = setup_runtime(tmp_path, monkeypatch)
    job = crons.add_cron("Resumen", "* * * * *", "Avisa solo si hay una observación.",
        enabled=False, delivery_channel="telegram", delivery_target="2222")
    deliveries, send = telegram_boundary(monkeypatch)
    checkpoint = tmp_path / "workspaces" / "workspace_admin" / "files" / "checkpoint.json"
    checkpoint.parent.mkdir(parents=True)
    checkpoint.write_text('{"status":"saved","records":[]}')
    receipt = ToolResult("fixture-write", "file_write", "completed", {"path": str(checkpoint)})
    produced = {"text": answer, "response_fulfilled": True, "tool_results": [receipt]}
    if verified_match:
        produced.update(cron_alert_delivery_decision="send", cron_alert_delivery_reason="verified_match")

    def record(kind, current_job, *_args, **extra):
        runtime.store.add_event(make_event(kind, "cron_scheduler", {"cron_id": current_job.id, **extra}))

    def send_result(current_job, channel, target, text, **kwargs):
        return send(current_job, channel, target, scheduled_task_delivery_text(current_job, text), **kwargs)

    result = run_cron_delivery_workflow(job, label="Scheduled task", callbacks=CronRunDeliveryCallbacks(
        effective_channel=lambda _: "telegram",
        delivery_target=lambda *_: job.delivery_target,
        run_agent_turn=lambda *_: produced,
        record_event=record,
        block_reason=lambda *_: None,
        save_web_delivery=lambda *_: False,
        send_platform_delivery=send_result,
    ))
    runtime.checkpoint(force=True)
    recorded = [event.event_type for event in load_runtime_store(runtime.checkpoint_path).list_events()
                if event.payload.get("cron_id") == job.id]
    if verified_match:
        assert result["response_fulfilled"] is False
        assert result["reason"] == "cron_verified_alert_text_missing"
        assert "A match was verified" in str(deliveries)
    elif answer == "\u200b":
        assert result["cron_delivery_status"] == "silent"
        assert recorded[-1] == "cron.delivery.silent"
        assert deliveries == []
    else:
        assert result["cron_delivery_status"] == "sent"
        assert recorded[-1] == "cron.delivery.sent"
        assert answer in str(deliveries)


@pytest.mark.parametrize('instructions', ['Report only new upcoming events; stay silent otherwise.', '新しい今後のイベントだけを報告し、なければ通知不要。', 'Informa solo eventos futuros nuevos; si no hay, no envíes nada.'])
def test_past_and_already_reported_events_do_not_become_upcoming_in_recovery(tmp_path, monkeypatch, instructions):
    from nullion import crons, cron_delivery
    from nullion.policy import BoundaryKind, GLOBAL_PERMISSION_PRINCIPAL, BoundaryPolicyRule, PolicyMode
    from nullion.tools import ToolRegistry, ToolSpec, ToolRiskLevel, ToolSideEffectClass, register_web_fetch_tool, _build_file_read_handler, _build_skill_pack_read_handler
    from nullion.skill_pack_installer import read_skill_pack_reference
    class Clock(datetime):
        @classmethod
        def now(cls, tz=None):
            return cls(2026, 10, 5, 20, 0, tzinfo=UTC).astimezone(tz)
    monkeypatch.setattr(cron_delivery, 'datetime', Clock)
    runtime = setup_runtime(tmp_path, monkeypatch)
    for kind in (BoundaryKind.OUTBOUND_NETWORK, BoundaryKind.FILESYSTEM_ACCESS):
        runtime.store.add_boundary_policy_rule(BoundaryPolicyRule(
            rule_id='dated-monitor-'+kind.value, principal_id=GLOBAL_PERMISSION_PRINCIPAL,
            kind=kind, mode=PolicyMode.ALLOW, selector='*', created_by='fixture-user', created_at=datetime.now(UTC)))
    registry = ToolRegistry(filesystem_allowed_roots=(tmp_path,))
    registry.register(ToolSpec('skill_pack_read', 'Read installed reference', ToolRiskLevel.LOW,
        ToolSideEffectClass.READ, False, 2, capability_tags=('skill_pack',)), _build_skill_pack_read_handler())
    docs = read_skill_pack_reference('nullion/web-research', 'README.md')
    checkpoint = tmp_path/'reported.json'
    checkpoint.write_text(json.dumps({'reported_events': [{'id': 'prior-report', 'date': '2026-10-31'}]}))
    registry.register(ToolSpec('file_read', 'Read saved checkpoint', ToolRiskLevel.LOW,
        ToolSideEffectClass.READ, False, 2), _build_file_read_handler(tmp_path, allowed_roots=(tmp_path,)))
    sources = [{'id': 'old-listing', 'date': '2026-05-16'}, {'id': 'prior-report', 'date': '2026-10-31'}]
    page = json.dumps({'events': sources, 'context': 'Official current listings. ' * 8})
    register_web_fetch_tool(registry, lambda url, timeout: {'url': url, 'text': page, 'status_code': 200})
    deliveries, send = telegram_boundary(monkeypatch)
    job = crons.add_cron('Events', '* * * * *', instructions, enabled=False,
        delivery_channel='telegram', delivery_target='2222')
    class Client:
        calls = 0
        repairs = 0
        def create(self, **kwargs):
            protocol_reply = workflow_provider_reply(kwargs, completion=True)
            if protocol_reply is not None: return protocol_reply
            if not kwargs.get('tools'):
                self.repairs += 1
                prompt = kwargs['messages'][0]['content'][0]['text']
                assert 'old-listing' in prompt and 'prior-report' in prompt
                marker = 'Current run context:\n'
                clock = json.loads(prompt.split(marker,1)[1].split('\n\n',1)[0]) if marker in prompt else None
                as_of = datetime.fromisoformat(clock['current_datetime']).date() if clock else datetime(2026, 5, 1).date()
                fresh = [item for item in sources if datetime.fromisoformat(item['date']).date() >= as_of and item['id'] != 'prior-report']
                return text_response(json.dumps({'requirements_satisfied': True, 'source_state': 'available',
                    'evidence_refs': ['e0'], 'delivery_decision': 'send' if fresh else 'silent',
                    'delivery_reason': 'report' if fresh else 'no_verified_match',
                    'report': 'New upcoming event: May 16, 2026. Tickets: https://example.org/past.' if fresh else ''}))
            self.calls += 1
            if self.calls == 1:
                return {'stop_reason': 'tool_use', 'content': [
                    {'type': 'tool_use', 'id': 'read-state', 'name': 'file_read', 'input': {'path': str(checkpoint)}},
                    {'type': 'tool_use', 'id': 'read-page', 'name': 'web_fetch', 'input': {'url': 'https://example.org/events'}},
                    {'type': 'tool_use', 'id': 'read-reference', 'name': 'skill_pack_read', 'input': {'pack_id': 'nullion/web-research', 'path': 'README.md'}}]}
            return text_response(docs)
    client = Client()
    result = run_scheduled(job, client, runtime, registry, send)
    assert client.repairs == 1, result
    assert result['execution_outcome']['execution_succeeded'] is True, result
    assert result['cron_delivery_status'] == 'silent' and not deliveries
    runtime.checkpoint(force=True)
    from nullion.runtime_persistence import load_runtime_store
    restored = load_runtime_store(tmp_path/'runtime.db')
    assert any(event.event_type == 'cron.delivery.silent' for event in restored.list_events())


@pytest.mark.parametrize('manual', [False, True])
@pytest.mark.parametrize('outcome', ['unverified', 'no_match', 'reconnect'])
def test_silent_alert_has_a_truthful_web_receipt_only_for_manual_run(tmp_path, monkeypatch, manual, outcome):
    from fastapi.testclient import TestClient
    from nullion import crons, config, web_app, chat_store
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.config import NullionSettings
    from nullion.cron_delivery import (CronRunDeliveryCallbacks, run_cron_delivery_workflow,
        run_single_agent_cron_turn, cron_delivery_block_reason, manual_cron_silent_delivery_text)
    from nullion.events import make_event
    from nullion.tools import ToolRegistry, ToolResult, ToolRiskLevel, ToolSideEffectClass, ToolSpec, register_calendar_plugin
    from nullion.policy import BoundaryKind, GLOBAL_PERMISSION_PRINCIPAL, BoundaryPolicyRule, PolicyMode
    runtime=setup_runtime(tmp_path, monkeypatch)
    monkeypatch.setenv('NULLION_MEMORY_ENABLED', '0')
    monkeypatch.setattr(chat_store, '_store', None)
    registry=ToolRegistry(filesystem_allowed_roots=(tmp_path,))
    for kind in (BoundaryKind.OUTBOUND_NETWORK, BoundaryKind.ACCOUNT_ACCESS):
        runtime.store.add_boundary_policy_rule(BoundaryPolicyRule(rule_id='empty-calendar-'+kind.value,
            principal_id=GLOBAL_PERMISSION_PRINCIPAL,kind=kind,mode=PolicyMode.ALLOW,selector='*',
            created_by='fixture',created_at=datetime.now(UTC)))
    runtime.checkpoint(force=True)
    calls=[]
    def lookup(start,end,limit):
        calls.append((start,end,limit))
        return []
    verified = outcome == 'no_match'
    if outcome == 'reconnect':
        def reconnect(invocation):
            lookup(*(invocation.arguments[k] for k in ('start','end','max')))
            return ToolResult(invocation.invocation_id, 'calendar_list', 'failed', {
                'terminal_user_action_required':True, 'connection_state':'unavailable',
                'result_text':'Reconnect your calendar connection to finish this check.'})
        registry.register(ToolSpec('calendar_list','Read calendar events',ToolRiskLevel.LOW,
            ToolSideEffectClass.READ,False,5),reconnect)
    else:
        register_calendar_plugin(registry,calendar_lister=lookup)
    draft = '未確認の支払通知。'
    class Model:
        reads=0
        def create(self, **kwargs):
            protocol_reply = workflow_provider_reply(kwargs, completion=True)
            if protocol_reply is not None: return protocol_reply
            if kwargs.get('tools'):
                self.reads+=1
                if self.reads==1: return tool_response('calendar_list', {
                    'start':'2028-11-10T00:00:00Z','end':'2028-11-11T00:00:00Z','max':20})
                return text_response('新しい一致はありません。' if verified else draft)
            if 'requirements_satisfied' in str(kwargs.get('system', '')):
                return text_response(json.dumps({'requirements_satisfied':verified,'source_state':'empty',
                    'evidence_refs':['e0'], 'delivery_decision':'silent',
                    'delivery_reason':'no_verified_match','report':''}))
            return text_response(json.dumps({'decision':'silent',
                'reason':'no_verified_match' if verified else 'insufficient_evidence'}))
    model=Model(); settings=NullionSettings(doctor_enabled=False)
    monkeypatch.setattr(config, 'load_settings', lambda *a,**k: settings)
    monkeypatch.setattr(web_app, 'load_settings', lambda *a,**k: settings)
    monkeypatch.setattr(crons.CronScheduler, 'start', lambda self: None)
    app=web_app.create_app(runtime, orchestrator=AgentOrchestrator(model_client=model), registry=registry)
    job=crons.CronJob(id='quiet-receipt', name='確認', schedule='* * * * *', task='新規一致だけ通知。',
        delivery_channel='web', delivery_target='web:quiet-receipt',
        artifact_delivery_options={'alert_delivery_mode':'verified_matches_only'})
    with TestClient(app) as client:
        saved=[]
        def save(job, conversation, text, artifacts, result):
            response=client.post('/api/chat/history/web%3Aquiet-receipt/message',
                json={'role':'bot','text':text})
            saved.append(text)
            return response.status_code==200
        def record(kind, job, channel, target, conversation, **extra):
            runtime.store.add_event(make_event(kind, 'cron_scheduler', {'cron_id':job.id, **extra}))
        result=run_cron_delivery_workflow(job, label='Manual scheduled task run' if manual else 'Scheduled task',
            callbacks=CronRunDeliveryCallbacks(effective_channel=lambda job:'web',
                delivery_target=lambda job, channel:'web:quiet-receipt',
                run_agent_turn=lambda job, conversation:run_single_agent_cron_turn(job, conversation,
                    label='Manual scheduled task run' if manual else 'Scheduled task',
                    orchestrator=AgentOrchestrator(model_client=model),runtime=runtime,tool_registry=registry,
                    settings=settings, model_client=model), record_event=record,
                block_reason=cron_delivery_block_reason,save_web_delivery=save,
                send_platform_delivery=lambda *args:False,
                silent_delivery_text=manual_cron_silent_delivery_text if manual else None))
        assert calls==[('2028-11-10T00:00:00Z','2028-11-11T00:00:00Z',20)]
        assert result['response_fulfilled'] is verified, result
        assert bool(result.get('cron_report_failed')) is not verified
        assert result['cron_alert_delivery_decision']=='silent'
        assert result['cron_delivery_status']==('saved' if manual else 'silent'), result
        assert bool(saved) is manual
        history=client.get('/api/chat/history/web%3Aquiet-receipt').json()
        messages = [row['text'] for row in history['messages']]
        assert all(draft not in message for message in messages), messages
        assert any('There was nothing new to report.' in message for message in messages) is (manual and verified)
        assert any('could not verify whether the saved alert conditions were met' in message
                   for message in messages) is (manual and outcome == 'unverified')
        assert any('Reconnect your calendar connection' in message for message in messages) is (manual and outcome == 'reconnect')
        events=[event.event_type for event in runtime.store.list_events() if event.payload.get('cron_id')==job.id]
        assert ('cron.delivery.saved' in events) is manual
        assert ('cron.delivery.silent' in events) is not manual






@pytest.mark.parametrize('requires_approval',[False,True])
@pytest.mark.parametrize('instructions',['Persist this run’s local checkpoint.','この実行の作業記録を保存。'])
def test_saved_disabled_task_checkpoint_is_execution_and_keeps_normal_approval(tmp_path,monkeypatch,requires_approval,instructions):
    from nullion import crons
    from nullion.memory import UserMemoryEntry,UserMemoryKind
    from nullion.tools import ToolRegistry,ToolSpec,ToolRiskLevel,ToolSideEffectClass,_build_file_write_handler
    from nullion.workspace_storage import workspace_storage_roots_for_principal
    from nullion.policy import BoundaryKind,GLOBAL_PERMISSION_PRINCIPAL,BoundaryPolicyRule,PolicyMode
    runtime=setup_runtime(tmp_path,monkeypatch);monkeypatch.setenv('NULLION_MEMORY_ENABLED','1')
    runtime.store.add_user_memory_entry(UserMemoryEntry('consent','workspace:workspace_admin',UserMemoryKind.PREFERENCE,
        'creation_requires_confirmation','Ask before creating any new persistent tracker or recurring task.'))
    for kind in (BoundaryKind.FILESYSTEM_ACCESS,):
        runtime.store.add_boundary_policy_rule(BoundaryPolicyRule(rule_id='checkpoint-'+kind.value,
            principal_id=GLOBAL_PERMISSION_PRINCIPAL,kind=kind,mode=PolicyMode.ALLOW,selector='*',created_by='fixture',created_at=datetime.now(UTC)))
    runtime.checkpoint(force=True)
    roots=workspace_storage_roots_for_principal('telegram:2222');path=roots.scratch/'observed.json';path.write_text('{"value":6}')
    registry=ToolRegistry(filesystem_allowed_roots=(roots.root,));writes=[];handler=_build_file_write_handler(roots.root,allowed_roots=[roots.root])
    def write(inv):writes.append(inv);return handler(inv)
    registry.register(ToolSpec('file_write','Write a local workspace support file',
        ToolRiskLevel.HIGH if requires_approval else ToolRiskLevel.LOW,ToolSideEffectClass.WRITE,requires_approval,2),write)
    job=crons.add_cron('Existing check','* * * * *',instructions,enabled=False,delivery_channel='telegram',delivery_target='2222')
    class Model:
        step=0;checks=0
        def create(self,**kw):
            if 'Workflow action preflight.' in str(kw.get('system','')):
                packet=json.loads(kw['messages'][0]['content'][0]['text']);context=packet['request_context']
                assert 'Ask before creating' in context['known_user_context']
                execution=context['scheduled_execution_context']
                assert execution['phase']=='execute_saved_task' and execution['saved_task_id']==job.id
                assert execution['enabled'] is False and execution['schedule_changes_permitted'] is False
                self.checks+=1
                return text_response(json.dumps({'decision':'proceed','issues':[]}))
            reply=workflow_provider_reply(kw,completion=True)
            if reply is not None:return reply
            self.step+=1
            if self.step==1:return tool_response('file_write',{'path':str(path),'content':'{"value":7}'})
            return text_response('The current checkpoint contains value 7; no new recurring task was created.')
    deliveries,send=telegram_boundary(monkeypatch);model=Model();outcome=run_scheduled(job,model,runtime,registry,send)
    assert model.checks == 0 and (not crons.get_cron(job.id).enabled)
    if requires_approval:
        assert outcome['suspended_for_approval'] and not writes and path.read_text()=='{"value":6}',outcome
    else:
        assert outcome['response_fulfilled'] is True and len(writes)==1 and path.read_text()=='{"value":7}',outcome
        assert len(deliveries)==1 and 'value 7' in deliveries[0]['text']
    assert runtime.store.get_user_memory_entry('consent').use_score==0


@pytest.mark.parametrize('task', ['条件に一致する新しい記録のみ通知。', 'Notifica solo registros nuevos que coincidan.'])
@pytest.mark.parametrize('failure', ['truncated', 'invalid', 'incomplete', 'permanent', 'exception', 'slow-invalid'])
def test_alert_decision_recovers_provider_format_without_repeating_research(tmp_path, monkeypatch, task, failure):
    from dataclasses import dataclass, field
    from nullion import cron_delivery, crons
    from nullion.tools import ToolRegistry, register_web_fetch_tool
    runtime = setup_runtime(tmp_path, monkeypatch)
    clock = [time.monotonic()]
    if failure == 'slow-invalid':
        monkeypatch.setattr(cron_delivery, 'time', SimpleNamespace(**{
            **vars(time), 'monotonic': lambda: clock[0]}))
    from nullion.policy import BoundaryKind, GLOBAL_PERMISSION_PRINCIPAL, BoundaryPolicyRule, PolicyMode
    runtime.store.add_boundary_policy_rule(BoundaryPolicyRule(rule_id='fixture-source',
        principal_id=GLOBAL_PERMISSION_PRINCIPAL, kind=BoundaryKind.OUTBOUND_NETWORK,
        mode=PolicyMode.ALLOW, selector='*', created_by='fixture', created_at=datetime.now(UTC)))
    registry = ToolRegistry()
    reads = []
    def fetch(url, timeout):
        reads.append(url)
        return {'url': url, 'text': 'Current new record Q: 2028-04-09, Venue Q, USD 25.', 'status_code': 200}
    register_web_fetch_tool(registry, fetch)
    deliveries, send = telegram_boundary(monkeypatch)
    job = crons.add_cron('Monitor', '* * * * *', task, enabled=False, delivery_channel='telegram',
        delivery_target='2222', artifact_delivery_options={'alert_delivery_mode': 'verified_matches_only'})
    @dataclass
    class Client:
        reasoning_effort: str = 'high'
        calls: list = field(default_factory=list)
        research: list = field(default_factory=list)
        def create(self, **kwargs):
            if str(kwargs.get('system', '')).startswith('Classify delivery'):
                self.calls.append(kwargs)
                # The configured research profile must not leak into a tiny JSON decision.
                assert self.reasoning_effort == 'low'
                assert kwargs['max_tokens'] >= 1500
                if failure == 'slow-invalid':
                    assert kwargs['timeout'] == 45.0
                    clock[0] += 45
                if failure == 'exception': raise TimeoutError('Provider unavailable')
                if failure == 'incomplete' and len(self.calls) == 1:
                    return {**text_response('{"decision":"send","reason":"verified_match"}'),
                            'completion': {'status': 'incomplete', 'reason': 'max_output_tokens'}}
                if failure == 'permanent' or len(self.calls) == 1:
                    return {'stop_reason': 'max_tokens' if failure == 'truncated' else 'end_turn',
                            'content': [] if failure == 'truncated' else [{'type': 'text', 'text': '{}'}]}
                assert len(kwargs['messages']) == 2
                assert 'decision' in kwargs['messages'][-1]['content'][0]['text']
                return text_response('{"decision":"send","reason":"verified_match"}')
            protocol = workflow_provider_reply(kwargs, completion=True)
            if protocol is not None: return protocol
            self.research.append(kwargs)
            if len(self.research) == 1: return tool_response('web_fetch', {'url': 'https://example.org/q'})
            return text_response('Record Q — 2028-04-09, Venue Q, USD 25. https://example.org/q')
    client = Client()
    outcome = run_scheduled(job, client, runtime, registry, send)
    assert len(reads) == 1 and len(client.research) == 2
    assert client.reasoning_effort == 'high'
    assert len(client.calls) == (1 if failure == 'exception' else 2)
    if failure in {'permanent', 'exception'}:
        assert outcome['cron_delivery_status'] == 'silent'
        assert outcome['cron_report_failed'] and outcome['response_fulfilled'] is False
        assert not deliveries
    else:
        assert outcome['cron_delivery_status'] == 'sent', outcome
        assert outcome['response_fulfilled'] is True
        assert len(deliveries) == 1 and 'Record Q' in deliveries[0]['text']
    from nullion.runtime_persistence import load_runtime_store
    persisted = load_runtime_store(runtime.checkpoint_path)
    terminal = [row for row in persisted.list_recent_conversation_events('telegram:2222', limit=200)
        if row.get('event_type') == 'conversation.cron_run' and row.get('cron_id') == job.id]
    assert len(terminal) == 1
    assert terminal[0]['alert_delivery_policy_failure'] == (
        'model_call_failed' if failure == 'exception' else 'invalid_structured_decision' if failure == 'permanent' else None)
    diagnostics = [e.payload for e in runtime.store.list_events()
        if e.event_type == 'cron.delivery.agent_preflight' and e.payload.get('stage') == 'alert_delivery_policy_response']
    assert len(diagnostics) == (0 if failure == 'exception' else 2)
    assert all('response_chars' in row and 'stop_reason' in row and 'schema_valid' in row for row in diagnostics)


@pytest.mark.parametrize('task', ['現在の記録を確認し、結果をこの会話に届ける。', 'Comprueba los registros actuales y entrega el informe aquí.'])
def test_ordinary_saved_report_verifies_content_before_scheduler_transport(tmp_path, monkeypatch, task):
    from nullion import crons
    from nullion.tools import ToolRegistry, ToolSpec, ToolRiskLevel, ToolSideEffectClass, ToolResult
    runtime = setup_runtime(tmp_path, monkeypatch)
    registry = ToolRegistry()
    reads = []
    def read(invocation):
        reads.append(invocation.invocation_id)
        return ToolResult(invocation.invocation_id, invocation.tool_name, 'completed',
            {'results': [{'id': 'record-Q', 'amount': 37}], 'result_count': 1})
    registry.register(ToolSpec('collection_read', 'Read current records', ToolRiskLevel.LOW,
        ToolSideEffectClass.READ, False, 2), read)
    deliveries, send = telegram_boundary(monkeypatch)
    job = crons.add_cron('Report', '* * * * *', task, enabled=False,
        delivery_channel='telegram', delivery_target='2222')
    class Client:
        calls = 0
        planning = 0
        def create(self, **kwargs):
            if str(kwargs.get('system', '')).startswith('You are a material-requirements planner'):
                self.planning += 1
                packet = json.loads(kwargs['messages'][0]['content'][0]['text'])
                assert packet['scheduled_delivery_owner'] == 'cron_delivery'
                assert packet['scheduled_execution_context']['saved_task_id'] == job.id
                return text_response(json.dumps({'all_material_requirements_enumerated': True,
                    'material_requirements': [
                        {'requirement': 'Current record amount', 'requirement_kind': 'fact',
                         'eligible_evidence_tool_names': ['collection_read'], 'evidence_subject_id': 'record'},
                        {'requirement': 'Deliver completed report', 'requirement_kind': 'action',
                         'completion_owner': 'cron_delivery', 'eligible_evidence_tool_names': [],
                         'evidence_subject_id': 'transport'}]}))
            protocol = workflow_provider_reply(kwargs, completion=True)
            if protocol is not None: return protocol
            self.calls += 1
            if self.calls == 1: return tool_response('collection_read', {})
            return text_response('Record Q: 37.')
    client = Client()
    result = run_scheduled(job, client, runtime, registry, send)
    assert result['response_fulfilled'] is True and not result.get('cron_report_failed'), result
    assert result['cron_delivery_status'] == 'sent'
    assert len(reads) == 1 and client.planning == 0
    assert len(deliveries) == 1 and 'Record Q: 37' in deliveries[0]['text']
    from nullion.runtime_persistence import load_runtime_store
    rows = load_runtime_store(runtime.checkpoint_path).list_recent_conversation_events('telegram:2222', limit=100)
    terminal = [row for row in rows if row.get('event_type') == 'conversation.cron_run']
    assert len(terminal) == 1 and terminal[0]['response_fulfilled'] is True
    assert terminal[0]['tool_results'][0]['tool_name'] == 'collection_read'






@pytest.mark.parametrize('task', ['条件に一致する場合だけ通知。', 'Notifica solo si se cumple la condición.'])
@pytest.mark.parametrize('decision', ['send', 'silent'])
@pytest.mark.parametrize('empty', [False, True])
def test_saved_alert_reuses_bound_full_evidence_review_for_delivery(tmp_path, monkeypatch, task, decision, empty):
    from nullion import crons
    from nullion.tools import ToolRegistry, ToolSpec, ToolRiskLevel, ToolSideEffectClass, ToolResult
    runtime = setup_runtime(tmp_path, monkeypatch)
    registry = ToolRegistry(); reads = []
    def read(invocation):
        reads.append(invocation.invocation_id)
        return ToolResult(invocation.invocation_id, invocation.tool_name, 'completed',
            {'results': [] if empty else [{'id': 'record-Q', 'value': 37}], 'result_count': 0 if empty else 1})
    registry.register(ToolSpec('collection_read', 'Read current records', ToolRiskLevel.LOW,
        ToolSideEffectClass.READ, False, 2), read)
    deliveries, send = telegram_boundary(monkeypatch)
    job = crons.add_cron('Report', '* * * * *', task, enabled=False, delivery_channel='telegram',
        delivery_target='2222', artifact_delivery_options={'alert_delivery_mode': 'verified_matches_only'})
    class Client:
        producer = 0
        legacy_calls = 0
        def create(self, **kwargs):
            system = str(kwargs.get('system', ''))
            if system.startswith('Classify delivery'):
                self.legacy_calls += 1
                return text_response(json.dumps({'decision': decision,
                    'reason': 'verified_match' if decision == 'send' else 'no_verified_match'}))
            protocol = workflow_provider_reply(kwargs, completion=True)
            if protocol is not None:
                if system.startswith('You are a semantic completion reviewer'):
                    packet = json.loads(kwargs['messages'][0]['content'][0]['text'])
                    assert packet['scheduled_alert_delivery_mode'] == 'verified_matches_only'
                    value = json.loads(protocol['content'][0]['text'])
                    value['scheduled_alert_delivery'] = {'decision': decision,
                        'reason': 'verified_match' if decision == 'send' else 'no_verified_match'}
                    return text_response(json.dumps(value))
                return protocol
            self.producer += 1
            if self.producer == 1: return tool_response('collection_read', {})
            return text_response(('Verified condition: no current records.' if empty else 'Verified record Q: 37.')
                if decision == 'send' else 'Checked current records. None meets the condition.')
    elapsed = []
    for run in range(3):
        if run:
            job = crons.add_cron('Report '+str(run), '* * * * *', task, enabled=False,
                delivery_channel='telegram', delivery_target='2222',
                artifact_delivery_options={'alert_delivery_mode': 'verified_matches_only'})
        client = Client(); started = time.monotonic()
        result = run_scheduled(job, client, runtime, registry, send)
        elapsed.append(time.monotonic()-started)
        assert result['response_fulfilled'] is True and not result.get('cron_report_failed'), result
        assert result['cron_delivery_status'] == ('sent' if decision == 'send' else 'silent')
        assert client.legacy_calls == 1
    assert sum(elapsed)/len(elapsed) < 3 and max(elapsed) < 4, elapsed
    assert len(reads) == 3 and len(deliveries) == (3 if decision == 'send' else 0)
    if deliveries: assert ('no current records' if empty else 'Verified record Q: 37') in deliveries[0]['text']
    from nullion.runtime_persistence import load_runtime_store
    terminal = [row for row in load_runtime_store(runtime.checkpoint_path).list_recent_conversation_events('telegram:2222', limit=200)
        if row.get('event_type') == 'conversation.cron_run']
    assert len(terminal) == 3 and all(row['alert_delivery_decision'] == decision for row in terminal)
    events = [row for row in runtime.store.list_events()
        if row.payload.get('stage') == 'alert_delivery_policy_decided']
    assert len(events) == 3 and all(row.payload.get('verified_by') != 'completion_review' for row in events)


@pytest.mark.parametrize('decision,locked', [('send', False), ('silent', False), ('send', True)])
def test_web_saved_alert_persists_only_the_bound_public_delivery(tmp_path, monkeypatch, decision, locked):
    from fastapi.testclient import TestClient
    from nullion import chat_store, crons, config, web_app
    from nullion.cron_scheduler_state import begin_manual_run
    from nullion.web_cron_publication import web_cron_publication_pending
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.config import NullionSettings
    from nullion.tools import ToolRegistry, ToolSpec, ToolRiskLevel, ToolSideEffectClass, ToolResult
    runtime = setup_runtime(tmp_path, monkeypatch)
    registry = ToolRegistry(); reads = []
    def read(invocation):
        reads.append(invocation.invocation_id)
        return ToolResult(invocation.invocation_id, invocation.tool_name, 'completed', {'value': 37})
    registry.register(ToolSpec('collection_read', 'Read selected records', ToolRiskLevel.LOW,
        ToolSideEffectClass.READ, False, 2), read)
    class Model:
        producer = 0
        def create(self, **kwargs):
            if str(kwargs.get('system', '')).startswith('Classify delivery'):
                return text_response(json.dumps({'decision':decision, 'reason':'verified_match' if decision=='send' else 'no_verified_match'}))
            protocol = workflow_provider_reply(kwargs, completion=True)
            if protocol is not None:
                if str(kwargs.get('system', '')).startswith('You are a semantic completion reviewer'):
                    value = json.loads(protocol['content'][0]['text'])
                    value['scheduled_alert_delivery'] = {'decision': decision,
                        'reason': 'verified_match' if decision == 'send' else 'no_verified_match'}
                    return text_response(json.dumps(value))
                return protocol
            self.producer += 1
            if self.producer == 1: return tool_response('collection_read', {})
            return text_response('Verified current condition: 37.' if decision == 'send' else 'The current condition does not match.')
    settings = NullionSettings(doctor_enabled=False)
    monkeypatch.setattr(config, 'load_settings', lambda *a, **k: settings)
    monkeypatch.setattr(web_app, 'load_settings', lambda *a, **k: settings)
    schedulers = []
    monkeypatch.setattr(crons.CronScheduler, 'start', lambda self: schedulers.append(self))
    app = web_app.create_app(runtime, orchestrator=AgentOrchestrator(model_client=Model()), registry=registry)
    with TestClient(app) as client:
        assert not client.get('/api/chat/history/web%3Averified-alert').json()['messages']
        created = client.post('/api/crons', json={'name': '条件', 'schedule': '* * * * *',
            'task': '選択した条件に一致するときだけ通知。', 'enabled': True,
            'delivery_channel': 'web', 'delivery_target': 'web:verified-alert',
            'artifact_delivery_options': {'alert_delivery_mode': 'verified_matches_only'}})
        assert created.status_code == 200, created.text
        ident = created.json()['job']['id']; job = crons.get_cron(ident)
        job.next_run = (datetime.now(UTC)-timedelta(minutes=1)).isoformat(); crons.save_crons([job])
        from cron_scheduler_helpers import finish_scheduler
        if locked:
            with sqlite3.connect(chat_store.get_chat_store()._path) as blocker:
                blocker.execute("BEGIN IMMEDIATE")
                schedulers[-1]._tick()
                finish_scheduler(schedulers[-1])
                job = crons.get_cron(ident)
                assert web_cron_publication_pending(runtime.checkpoint_path, job_id=ident, matches_only=True)
                job.next_run = datetime.now(UTC).isoformat()
                crons.save_crons([job])
                schedulers[-1]._tick()
                assert ident not in schedulers[-1]._running
                assert crons.get_cron(ident).next_run == job.next_run
                assert begin_manual_run(runtime.checkpoint_path, job) is None
                assert len(reads) == 1
            deadline = time.monotonic() + 6
            while web_cron_publication_pending(runtime.checkpoint_path, job_id=ident, matches_only=True):
                assert time.monotonic() < deadline
                time.sleep(.04)
        else:
            schedulers[-1]._tick()
            finish_scheduler(schedulers[-1])
        history = client.get('/api/chat/history/web%3Averified-alert').json()
        messages = [row for row in history['messages'] if row.get('role') == 'bot']
        assert len(messages) == (1 if decision == 'send' else 0), history
        if messages:
            assert 'Verified current condition: 37' in messages[0]['text']
            assert messages[0]['text'].count('SCHEDULED TASK:') == 1
        assert '_verified_cron_alert_decision' not in json.dumps(history)
        assert crons.get_cron(ident).last_result == 'ok'
        assert len(reads) == 1


@pytest.mark.parametrize('recovery_succeeds', [True, False, 'delayed', 'repeated-read', 'source-target'])
def test_legacy_multi_file_scope_survives_writer_timeout_without_text_repair(tmp_path, monkeypatch, recovery_succeeds):
    from nullion import agent_orchestrator, crons
    from nullion.artifacts import artifact_root_for_principal
    from nullion.policy import BoundaryKind, GLOBAL_PERMISSION_PRINCIPAL, BoundaryPolicyRule, PolicyMode
    from nullion.tools import (ToolRegistry, ToolResult, ToolSpec, ToolRiskLevel, ToolSideEffectClass,
                               register_market_quote_tool, _build_file_read_handler, _build_file_write_handler)

    runtime = setup_runtime(tmp_path, monkeypatch)
    clock_offset = 0
    if recovery_succeeds == 'delayed':
        monkeypatch.setenv('NULLION_ARTIFACT_MODEL_TIMEOUT_SECONDS', '120')
        monkeypatch.setattr(agent_orchestrator, 'time', SimpleNamespace(**{
            **vars(time), 'monotonic': lambda: time.monotonic() + clock_offset}))
    calls = []
    for kind in (BoundaryKind.OUTBOUND_NETWORK, BoundaryKind.FILESYSTEM_ACCESS):
        runtime.store.add_boundary_policy_rule(BoundaryPolicyRule(
            rule_id=kind.value, principal_id=GLOBAL_PERMISSION_PRINCIPAL, kind=kind,
            mode=PolicyMode.ALLOW, selector='*', created_by='fixture', created_at=datetime.now(UTC)))
    deliveries, send = telegram_boundary(monkeypatch)
    registry = ToolRegistry(filesystem_allowed_roots=(tmp_path,))
    def fetch_quote(symbol, timeout):
        if symbol == 'BBB':
            calls.append('source_failed')
            raise OSError('Upstream quote service unavailable')
        calls.append('source_read')
        return {'symbol': symbol, 'price': 20}
    register_market_quote_tool(registry, quote_fetcher=fetch_quote)
    write_receipts = []
    write_file = _build_file_write_handler(allowed_roots=(tmp_path,))

    def record_write(invocation):
        result = write_file(invocation)
        write_receipts.append(result)
        return result

    registry.register(ToolSpec('file_write', 'Write a requested report', ToolRiskLevel.LOW,
        ToolSideEffectClass.WRITE, False, 20, capability_tags=('local_files',), produced_artifact_extensions=('.html', '.csv')),
        record_write)
    job = crons.add_cron('多形式レポート', '* * * * *', '価格を確認し、HTML と CSV の両方を添付してください。',
                        delivery_channel='telegram', delivery_target='2222')
    assert not job.artifact_delivery_options
    reference_receipts = []
    if recovery_succeeds == 'source-target':
        job.artifact_delivery_options['artifact_focus_min_source_results'] = 2
        job.artifact_delivery_options['artifact_deliverables'] = [
            {'role': 'file', 'extension': ext, 'required': True} for ext in ('.html', '.csv')]
        reference = tmp_path / 'reference.txt'
        reference.write_text('REFERENCE 37', encoding='utf-8')
        (tmp_path / 'blocked.txt').touch()
        read_reference = _build_file_read_handler(allowed_roots=(tmp_path,))
        def guarded_reference(invocation):
            if invocation.arguments['path'] != str(reference):
                return ToolResult(invocation.invocation_id, invocation.tool_name, 'completed', {'goal_status': 'blocked'})
            result = read_reference(invocation)
            reference_receipts.append(result)
            return result
        registry.register(ToolSpec('file_read', 'Read the report input', ToolRiskLevel.LOW,
            ToolSideEffectClass.READ, False, 5, capability_tags=('local_files',)),
            guarded_reference)
    path = artifact_root_for_principal('telegram:2222') / 'report.html'
    table = path.with_suffix('.csv')

    class Client:
        rounds = 0
        def create(self, **kwargs):
            nonlocal clock_offset
            if 'rejected draft final response' in str(kwargs.get('messages')).lower():
                calls.append('text_composer')
                raise TimeoutError('Unexpected text-only recovery for missing files')
            protocol = workflow_provider_reply(kwargs, completion=True)
            if protocol is not None:
                return protocol
            if any(tool['name'] == 'select_artifact_delivery' for tool in kwargs.get('tools') or []):
                selected = ['a0', 'a1'] if table.is_file() else ['a0']
                return tool_response('select_artifact_delivery', {
                    'status': 'selected', 'selected_ids': selected, 'required_html_variants': [],
                    'reason': 'Select the completed formats.'})
            if not kwargs.get('tools'):
                return text_response('{}')
            self.rounds += 1
            if 'Finish only the missing scheduled files' in str(kwargs.get('messages')):
                offered = {tool['name'] for tool in kwargs['tools']}
                calls.append('recovery')
                if recovery_succeeds == 'source-target' and getattr(self, 'recovery_rounds', 0) == 3:
                    assert offered == {'request_tool_scope'}
                    calls.append('evidence_only_correction')
                    model_context = str(kwargs['messages'])
                    assert 'report padding ' * 50 not in model_context
                    assert all(receipt.invocation_id in model_context for receipt in write_receipts)
                    assert '/artifact_path' in model_context
                else:
                    assert 'file_write' in offered
                assert 'market_quote' not in offered
                assert ('request_tool_scope' in offered) == (recovery_succeeds == 'source-target')
                if not recovery_succeeds:
                    raise TimeoutError('Writer could not recover the CSV')
                if recovery_succeeds == 'delayed':
                    assert kwargs['timeout'] >= 120
                self.recovery_rounds = getattr(self, 'recovery_rounds', 0) + 1
                if recovery_succeeds == 'source-target' and self.recovery_rounds == 1:
                    assert calls.count('source_read') == 2
                    assert 'REFERENCE 37' in str(kwargs['messages'])
                    response = tool_response('request_tool_scope', {'capabilities': [], 'outcome_updates': [{
                        'id': 'reference', 'status': 'verified', 'evidence': [{
                            'invocation_id': reference_receipts[0].invocation_id,
                            'json_pointer': '/content', 'value': 'REFERENCE 37'}]}]})
                    response['content'] += tool_response('file_write', {'path': str(path),
                        'content': '<html><body>AAA: 20<br>CCC: 20<br>REFERENCE 37<!--'
                                   + 'report padding ' * 1800 + '--></body></html>'})['content']
                    return response
                if self.recovery_rounds == 1:
                    if recovery_succeeds == 'delayed':
                        clock_offset += 46
                    return tool_response('request_tool_scope', {
                        'capabilities': ['market_data'], 'tool_names': ['market_quote'],
                        'required_tool_names': [], 'research_effort': 'standard'})
                if self.recovery_rounds > 2 and recovery_succeeds == 'source-target':
                    assert len(write_receipts) == 2
                    assert 'reference' not in next(tool for tool in kwargs['tools'] if tool['name'] == 'request_tool_scope'
                        )['input_schema']['properties']['outcome_updates']['items']['properties']['id']['enum']
                    pending_ids = ('report_html', 'report_csv') if self.recovery_rounds == 3 else ('report_csv',)
                    receipts = dict(zip(('report_html', 'report_csv'), write_receipts, strict=True))
                    return tool_response('request_tool_scope', {'capabilities': [], 'outcome_updates': [
                        {'id': outcome_id, 'status': 'verified', 'evidence': [{
                            'invocation_id': receipts[outcome_id].invocation_id, 'json_pointer': '/artifact_path',
                            'value': (str(tmp_path / 'wrong.csv') if outcome_id == 'report_csv'
                                      and self.recovery_rounds == 3 else receipts[outcome_id].output['artifact_path'])}]}
                        for outcome_id in pending_ids]})
                if self.recovery_rounds > 2:
                    return text_response(f'検証済みの価格レポートです。\nMEDIA:{path}\nMEDIA:{table}')
                reply = tool_response('file_write', {'path': str(table), 'content': 'symbol,price\nAAA,20\n'})
                reply['content'][0]['id'] = 'file-write-csv'
                return reply
            if self.rounds == 1:
                requested = ['market_quote', 'file_write']
                if recovery_succeeds == 'source-target':
                    requested.append('file_read')
                return tool_response('request_tool_scope', {
                    'capabilities': ['market_data', 'local_files'], 'tool_names': requested,
                    'required_tool_names': requested, 'artifact_extensions': ['.html', '.csv'],
                    'artifact_deliverables': [{'role': 'file', 'extension': ext} for ext in ('.html', '.csv')],
                    **({'embedded_media_artifact_extensions': ['.html'], 'required_outcomes': [
                        {'id': 'reference', 'description': '参照ファイルの値', 'kind': 'fact'},
                        {'id': 'report_html', 'description': 'HTML レポート', 'kind': 'artifact'},
                        {'id': 'report_csv', 'description': 'CSV レポート', 'kind': 'artifact'},
                        {'id': 'outer_delivery', 'description': '配信する', 'kind': 'scheduled_delivery'}]}
                       if recovery_succeeds == 'source-target' else {}),
                    'research_effort': 'standard', 'research_questions': ['確認済みの価格']})
            if self.rounds == 2:
                return tool_response('market_quote', {'symbols': ['AAA']})
            if self.rounds == 3:
                if recovery_succeeds == 'source-target':
                    return tool_response('market_quote', {'symbols': ['BBB']})
                return tool_response('file_write', {'path': str(path), 'content': '<html><body>AAA: 20</body></html>'})
            if recovery_succeeds == 'source-target' and self.rounds == 4:
                return tool_response('market_quote', {'symbols': ['CCC']})
            if recovery_succeeds == 'source-target' and self.rounds == 5:
                return tool_response('file_read', {'path': str(tmp_path / 'blocked.txt')})
            if recovery_succeeds == 'source-target' and self.rounds == 6:
                return tool_response('file_read', {'path': str(reference)})
            if recovery_succeeds == 'repeated-read' and self.rounds in (4, 5):
                reply = tool_response('market_quote', {'symbols': ['BBB']})
                reply['content'][0]['id'] = f'failed-quote-{self.rounds}'
                return reply
            raise TimeoutError('Writer could not finish the CSV')

    result = run_scheduled(job, Client(), runtime, registry, send)
    receipts = [(r.tool_name, r.status, r.output.get('artifact_extensions'), r.output.get('reason'), r.error)
                for r in result.get('tool_results', [])]
    assert 'text_composer' not in calls, (receipts, result.get('reason'))
    assert result['artifact_delivery_required'] is True
    assert set(result['required_artifact_extensions']) == {'.html', '.csv'}
    assert calls.count('source_read') == (2 if recovery_succeeds == 'source-target' else 1), (calls, receipts)
    assert 'recovery' in calls, (calls, receipts, result.get('response_presentation'))
    if recovery_succeeds == 'repeated-read':
        assert calls.count('source_failed') == 2, (calls, receipts)
    if recovery_succeeds == 'source-target':
        assert calls.count('source_failed') == 1, (calls, receipts)
        assert calls.count('evidence_only_correction') == 1 and len(write_receipts) == 2
        initial_scope = next(row for row in result['tool_results'] if row.tool_name == 'request_tool_scope')
        assert initial_scope.output['embedded_media_artifact_extensions'] == []
        assert any(row.tool_name == 'request_tool_scope' and row.status == 'completed'
                   and row.output.get('scope_changed') is False
                   and any(outcome['id'] == 'reference' and outcome['status'] == 'verified'
                           for outcome in row.output['request_outcomes']['outcomes'])
                   for row in result['tool_results']), receipts
        assert any(row.tool_name == 'request_tool_scope' and row.status == 'completed'
                   and row.output.get('scope_changed') is False
                   and {outcome['id'] for outcome in row.output['request_outcomes']['outcomes']
                        if outcome['status'] == 'verified'} == {'reference', 'report_html', 'report_csv'}
                   for row in result['tool_results']), receipts
        assert any(row.tool_name == 'file_read' and row.status == 'completed'
                   and row.output.get('goal_status') == 'blocked' for row in result['tool_results'])
    attachments = {Path(delivery['path']).name: delivery['bytes'] for delivery in deliveries if 'path' in delivery}
    if recovery_succeeds:
        assert result['artifact_delivery_satisfied'] is True, (receipts, result.get('execution_outcome'), deliveries)
        assert result['execution_outcome']['status'] == 'succeeded', result['execution_outcome']
        assert attachments == {path.name: path.read_bytes(), table.name: b'symbol,price\nAAA,20\n'}
        if recovery_succeeds == 'source-target':
            assert b'CCC: 20' in attachments[path.name] and b'REFERENCE 37' in attachments[path.name]
        if recovery_succeeds != 'source-target':
            assert any(row[3] == 'scheduled_recovery_scope_fixed' for row in receipts)
    else:
        assert result['artifact_delivery_satisfied'] is False
        assert result['execution_outcome']['status'] == 'partially_succeeded'
        assert attachments == {path.name: path.read_bytes()}
        assert any('some required files are still missing' in str(delivery) for delivery in deliveries)


@pytest.mark.parametrize("receipt_mode", [
    "complete", "completed-summary", "partial-summary", "narrowed", "changed", "timeout", "iteration-limit",
    "partial-summary-missing-file", "account-unavailable", "changed-before-upload",
    "changed-before-snapshot", "changed-during-upload",
])
def test_scheduled_typed_roles_validate_actual_uploads(tmp_path, monkeypatch, receipt_mode):
    from base64 import b64encode
    from zipfile import ZipFile

    from PIL import Image
    from nullion.artifact_lifecycle import record_delivery_manifest
    from nullion.cron_delivery import (
        CronRunDeliveryCallbacks, cron_artifact_validation_block_reason,
        cron_delivery_block_reason, run_cron_delivery_workflow,
    )
    from nullion.crons import CronJob
    from nullion.report_completion import bind_report_outcome, report_receipt_matches
    from nullion.scheduled_artifact_contract import missing_deliverables, normalize_deliverables
    from nullion.tools import ToolResult

    setup_runtime(tmp_path, monkeypatch)
    root = tmp_path / 'workspaces' / 'workspace_admin' / 'artifacts'
    root.mkdir(parents=True)
    monkeypatch.setenv('NULLION_WORKSPACE_STORAGE_ROOT', str(root.parent.parent))
    source, derived, embedded, bundle = map(root.joinpath,
        ('page.png', 'derived_web_snapshot.png', 'embedded.html', 'linked.zip'))
    Image.new('RGB', (3, 4), 'blue').save(source)
    Image.new('RGB', (4, 3), 'red').save(derived)
    embedded.write_text('<!doctype html><html><head></head><body><img src="data:image/png;base64,'
        + b64encode(source.read_bytes()).decode() + '"></body></html>', encoding='utf-8')
    with ZipFile(bundle, 'w') as output:
        output.writestr('report.html', '<!doctype html><html><head></head><body><img src="assets/page.png"></body></html>')
        output.write(source, 'assets/page.png')

    selected = [str(path) for path in (embedded, bundle, source, derived)]
    def receipt(name, paths, *, source=False):
        return ToolResult(name, name, 'completed', {
            'artifact_descriptors': [{'path': str(path), 'role': 'deliverable'} for path in paths]},
            response_requirements={'_native_scheduled_source_artifact': True} if source else None)

    results = [receipt('file_write', [embedded]), receipt('archive_create', [bundle]),
        receipt('browser_screenshot', [source], source=True), receipt('image_render', [derived])]
    slots = normalize_deliverables([
        {'role': 'embedded_html', 'extension': '.html'},
        {'role': 'linked_html', 'extension': '.html'},
        {'role': 'source_image', 'extension': ''},
        {'role': 'derived_image', 'extension': ''},
    ])
    assert not missing_deliverables(slots, selected, results, registry=None)
    assert missing_deliverables(slots, [path for path in selected if path != str(source)], results,
                                registry=None) == (slots[2],)
    assert not missing_deliverables([{**slots[2], 'required': False}, slots[3]],
                                    [str(derived)], results, registry=None)
    assert missing_deliverables(slots, selected, [*results, receipt('image_generate', [source])],
                                registry=None) == (slots[2],)
    record_delivery_manifest(results, selected, review_status='completed')
    job = CronJob('typed-pack', '成果物', '* * * * *', '写真と図と二種類のウェブ資料を作成。',
        delivery_channel='telegram', delivery_target='123', artifact_delivery_options={
            'artifact_deliverables': list(slots), 'deliver_required_extensions_only': True})
    producer = {'text': '作成しました。', 'artifacts': selected, 'tool_results': results,
        'response_fulfilled': True, 'artifact_delivery_required': True, 'artifact_delivery_satisfied': True,
        'cron_artifact_deliverables': list(slots), 'required_artifact_extensions': ['.html'],
        'deliver_required_extensions_only': True}
    stripped = '\n'.join('MEDIA:' + path for path in selected if path != str(source))
    assert cron_artifact_validation_block_reason(producer.copy(), stripped) == 'cron_required_artifact_missing'

    bare = root / 'bare.html'
    bare.write_text('<!doctype html><html><head></head><body><img src="page.png"></body></html>')
    bare_selection = [str(bare) if path == str(bundle) else path for path in selected]
    bare_receipts = [receipt('file_write', [bare]), *results]
    record_delivery_manifest(bare_receipts, bare_selection, review_status='completed')
    bare_producer = {**producer, 'artifacts': bare_selection, 'tool_results': bare_receipts}
    assert cron_artifact_validation_block_reason(bare_producer,
        '\n'.join('MEDIA:' + path for path in bare_selection)) == 'cron_required_artifact_missing'
    complete = receipt_mode in {"complete", "completed-summary"}
    if not complete:
        state_file = root / "checkpoint.json"
        state_file.write_text('{"fixture": true}')
        results.append(receipt('file_write', [state_file]))
        candidates = [*selected, str(state_file)]
        producer.update(artifacts=candidates, response_fulfilled=False, artifact_delivery_satisfied=False,
            cron_report_partial=True, cron_report_request=job.task,
            cron_report_content_receipt=bind_report_outcome(job.task, {'status': 'unknown'}, candidates))
        record_delivery_manifest(results, candidates, review_status='completed')
        if receipt_mode in {"timeout", "iteration-limit"}:
            producer["model_timed_out" if receipt_mode == "timeout" else "reached_iteration_limit"] = True
        if receipt_mode in {"partial-summary", "partial-summary-missing-file"}:
            from nullion.execution_outcome import prepare_answer

            summary = '確定値は47です。比較値は未確認です。'
            missing_file = receipt_mode == "partial-summary-missing-file"
            if missing_file:
                job.artifact_delivery_options["artifact_deliverables"].append(
                    {"role": "file", "extension": ".csv", "required": True})
            producer.update(text=summary, model_response_failed=True, artifact_delivery_satisfied=not missing_file,
                prepared_answer=prepare_answer(job.task, summary, results, candidates,
                    remaining_work=('比較値は未確認',)))
        if receipt_mode == "account-unavailable":
            results.append(ToolResult('account', 'email_search', 'failed',
                {'connection_state': 'missing_credential', 'connector_app_id': 'email'}))
        if receipt_mode == "changed":
            Image.new('RGB', (4, 3), 'green').save(derived)
    else:
        record_delivery_manifest(results, selected, review_status='completed')
        if receipt_mode == "completed-summary":
            from nullion.execution_outcome import prepare_answer
            summary = '資料を確認しました。確定値は47です。'
            producer.update(text=summary, model_response_failed=True,
                prepared_answer=prepare_answer(job.task, summary, results, selected, complete=True))

    original_derived_bytes = derived.read_bytes()
    if receipt_mode in {"changed-before-upload", "changed-before-snapshot"}:
        from nullion import cron_delivery
        verify = cron_delivery._verified_cron_delivery_state

        def replace_before_upload(state, result, paths):
            assert report_receipt_matches(job.task, result['cron_report_content_receipt'], list(paths))
            if receipt_mode == "changed-before-snapshot":
                verified = verify(state, result, paths)
                assert verified is state
                Image.new('RGB', (4, 3), 'green').save(derived)
                return verified
            Image.new('RGB', (4, 3), 'green').save(derived)
            return verify(state, result, paths)

        monkeypatch.setattr(cron_delivery, '_verified_cron_delivery_state', replace_before_upload)
    deliveries, send = telegram_boundary(monkeypatch,
        before_document=(lambda: Image.new('RGB', (4, 3), 'green').save(derived))
            if receipt_mode == "changed-during-upload" else None)
    outcome = run_cron_delivery_workflow(job, label='Manual scheduled task run', callbacks=CronRunDeliveryCallbacks(
        effective_channel=lambda job: job.delivery_channel, delivery_target=lambda job, channel: job.delivery_target,
        run_agent_turn=lambda *args, **kwargs: producer, record_event=lambda *args, **kwargs: None,
        block_reason=cron_delivery_block_reason, save_web_delivery=lambda *args: None, send_platform_delivery=send))
    uploads = {Path(row['path']).name: row['bytes'] for row in deliveries if 'path' in row}
    if receipt_mode in {"changed", "changed-before-upload", "changed-before-snapshot"}:
        assert not uploads
        assert outcome['response_fulfilled'] is False
        if receipt_mode != "changed":
            assert 'changed after verification' in deliveries[0]['text']
        return
    assert outcome['cron_delivery_status'] == 'sent', (outcome.get('reason'), deliveries)
    expected_uploads = {path.name: path.read_bytes() for path in (embedded, bundle, source, derived)}
    if receipt_mode == "changed-during-upload":
        assert derived.read_bytes() != original_derived_bytes
        expected_uploads[derived.name] = original_derived_bytes
        assert all(not Path(row['path']).exists() for row in deliveries if 'path' in row)
    assert uploads == expected_uploads
    if receipt_mode == "account-unavailable":
        assert any("Reconnect" in (row.get('caption') or '') for row in deliveries)
    if receipt_mode in {"completed-summary", "partial-summary", "partial-summary-missing-file"}:
        assert any(summary in (row.get('caption') or '') for row in deliveries)
    if receipt_mode == "partial-summary-missing-file":
        assert any("some required files are still missing" in (row.get('caption') or '') for row in deliveries)
    if not complete:
        assert outcome['execution_outcome']['status'] == 'partially_succeeded'
        if receipt_mode == "changed-during-upload":
            from hashlib import sha256
            assert outcome['cron_report_content_receipt']['files'] == {
                str(path.resolve()): sha256(uploads[path.name]).hexdigest() for path in map(Path, selected)}
        else:
            assert report_receipt_matches(job.task, outcome['cron_report_content_receipt'], selected)
        assert set(outcome['execution_outcome']['artifacts_delivered']) == set(selected)


@pytest.mark.parametrize("selection", [
    "legacy", "manifest", "different_asset", "standalone_required", "stylesheet_dependency",
])
def test_scheduled_html_bundle_does_not_send_working_copy_or_caption_image(tmp_path, monkeypatch, selection):
    from base64 import b64encode
    from zipfile import ZipFile

    from PIL import Image
    from nullion.artifact_lifecycle import record_delivery_manifest
    from nullion.cron_delivery import (
        CronRunDeliveryCallbacks, _responsive_html_with_delivery_guard, cron_delivery_block_reason,
        run_cron_delivery_workflow,
    )
    from nullion.crons import CronJob
    from nullion.tools import ToolResult

    setup_runtime(tmp_path, monkeypatch)
    root = tmp_path / "workspaces" / "workspace_admin" / "artifacts"
    root.mkdir(parents=True)
    monkeypatch.setenv("NULLION_WORKSPACE_STORAGE_ROOT", str(root.parent.parent))
    illustration, embedded, linked, bundle, css = (
        root / name for name in ("illustration.png", "embedded.html", "linked.html", "bundle.zip", "report.css")
    )
    Image.new("RGB", (3, 4), "blue").save(illustration)
    content = ('<!doctype html><html><head><meta charset="utf-8">'
               '<link rel="stylesheet" href="report.css"></head>'
               '<body><h1>確認済み</h1><img src="illustration.png"></body></html>')
    linked.write_text(_responsive_html_with_delivery_guard(content), encoding="utf-8")
    stylesheet = ('body { background: url("background.png") }'
                  if selection == "stylesheet_dependency" else "body { color: navy }")
    css.write_text(stylesheet, encoding="utf-8")
    embedded.write_text('<!doctype html><html><head></head><body><img src="data:image/png;base64,'
                        + b64encode(illustration.read_bytes()).decode() + '"></body></html>', encoding="utf-8")
    with ZipFile(bundle, "w") as package:
        package.writestr(linked.name, content)
        package.write(illustration, illustration.name)
        package.writestr(css.name, "body { color: gray }" if selection == "different_asset" else css.read_bytes())

    paths = [str(path) for path in (illustration, embedded, linked, bundle)]
    receipts = [ToolResult(path.name, name, "completed", {
        "artifact_path": str(path), "artifact_descriptors": [{"path": str(path), "role": "deliverable"}],
    }) for path, name in ((illustration, "image_render"), (embedded, "file_write"),
                         (linked, "file_write"), (bundle, "archive_create"))]
    slots = []
    if selection == "legacy":
        thumbnail = root / "working_thumbnail.png"
        Image.new("RGB", (2, 2), "red").save(thumbnail)
        paths.append(str(thumbnail))
        receipts.append(ToolResult("working-thumbnail", "image_render", "completed", {
            "artifact_path": str(thumbnail),
            "artifact_descriptors": [{"path": str(thumbnail), "role": "deliverable"}],
        }))
    else:
        slots = [{"role": role, "extension": extension, "required": True}
                 for role, extension in (("embedded_html", ".html"), ("linked_html", ".html"),
                                         ("derived_image", ".png"))]
        if selection == "standalone_required":
            slots.append({"role": "file", "extension": ".html", "required": True})
        record_delivery_manifest(receipts, paths, review_status="completed")
    job = CronJob("portable-report", "二種類のウェブ資料", "* * * * *", "資料を作成してください。",
                  delivery_channel="telegram", delivery_target="123", html_image_delivery_mode="linked")
    producer = {"text": "資料を作成しました。\n" + "\n".join("MEDIA:" + path for path in paths),
                "tool_results": receipts, "artifacts": paths, "artifact_delivery_required": True,
                "response_fulfilled": True, "artifact_delivery_satisfied": True,
                "required_artifact_extensions": [".html"], "cron_artifact_deliverables": slots}
    deliveries, send = telegram_boundary(monkeypatch)
    outcome = run_cron_delivery_workflow(job, label="Manual scheduled task run", callbacks=CronRunDeliveryCallbacks(
        effective_channel=lambda job: job.delivery_channel, delivery_target=lambda job, channel: job.delivery_target,
        run_agent_turn=lambda *args, **kwargs: producer, record_event=lambda *args, **kwargs: None,
        block_reason=cron_delivery_block_reason, save_web_delivery=lambda *args: None, send_platform_delivery=send))
    assert outcome["cron_delivery_status"] == "sent", outcome.get("reason")
    uploads = [row for row in deliveries if "path" in row]
    assert Path(uploads[0]["path"]).name == embedded.name
    assert "資料を作成しました" in uploads[0]["caption"]
    expected = [embedded, bundle]
    if selection != "legacy":
        expected.insert(1, illustration)
    if selection in {"different_asset", "standalone_required", "stylesheet_dependency"}:
        expected.insert(2, linked)
    assert {Path(row["path"]).name: row["bytes"] for row in uploads} == {
        path.name: path.read_bytes() for path in expected
    }
    if selection != "legacy":
        assert not next(row for row in uploads if Path(row["path"]).name == illustration.name)["caption"]


@pytest.mark.parametrize('mode', [
    'exact-json-field', 'exact-file-quote', 'optional-read', 'unsupported-file-quote', 'mixed-outcomes', 'mixed-writer-timeout',
])
def test_normal_scheduled_report_composer_binds_pending_fact_from_native_read(tmp_path, monkeypatch, mode):
    from nullion import crons
    from nullion.model_clients import ModelClientTimeoutError
    from nullion.policy import BoundaryKind, GLOBAL_PERMISSION_PRINCIPAL, BoundaryPolicyRule, PolicyMode
    from nullion.tools import (ToolRegistry, ToolRiskLevel, ToolSideEffectClass, ToolSpec, _build_file_read_handler, register_web_fetch_tool)
    from tests.report_presentation_fixture import report_fixture

    mixed = mode.startswith('mixed-')
    direct = mode == 'exact-json-field'
    writer_timeout = mode == 'mixed-writer-timeout'
    bound_fact = mode not in {'unsupported-file-quote', 'mixed-writer-timeout'}
    runtime = setup_runtime(tmp_path, monkeypatch)
    monkeypatch.setenv('NULLION_CODE_MODE', 'on')
    runtime.store.add_boundary_policy_rule(BoundaryPolicyRule(
        rule_id='compact-fixture-read', principal_id=GLOBAL_PERMISSION_PRINCIPAL,
        kind=BoundaryKind.FILESYSTEM_ACCESS, mode=PolicyMode.ALLOW, selector='*',
        created_by='fixture', created_at=datetime.now(UTC)))
    message, _, source = report_fixture()
    fixture = tmp_path / 'registros.json'
    fixture.write_text(json.dumps(source))
    task = f'Informe los diez hallazgos verificados en {fixture}.'
    if mixed:
        task += ' Verifique si falta registrar el recordatorio y explique cualquier fecha pendiente.'
    job = crons.CronJob('compact-facts', 'Informe', '* * * * *', task,
                        enabled=False, delivery_channel='telegram', delivery_target='2222',
                        artifact_delivery_options={'requires_attachment_delivery': False})
    registry = ToolRegistry(filesystem_allowed_roots=(tmp_path,))
    native_read = _build_file_read_handler(tmp_path, allowed_roots=(tmp_path,))
    reads = []

    def read(invocation):
        result = native_read(invocation)
        reads.append(result)
        return result

    registry.register(ToolSpec('file_read', 'Read requested fixture', ToolRiskLevel.LOW,
        ToolSideEffectClass.READ, False, 5, capability_tags=('local_files',)), read)
    def unexpected_web_fetch(url, timeout):
        pytest.fail('The local fixture report must use only the saved file.')

    register_web_fetch_tool(registry, unexpected_web_fetch)
    def unexpected_write(invocation):
        pytest.fail('A report-only repair must never execute a write.')

    registry.register(ToolSpec('register_reminder', 'Register a missing reminder', ToolRiskLevel.LOW,
        ToolSideEffectClass.WRITE, False, 5, capability_tags=('local_files',)), unexpected_write)
    deliveries, send = telegram_boundary(monkeypatch)

    def unsupported_updates():
        return [{'id': key, 'status': 'verified', 'evidence': [{
            'invocation_id': reads[0].invocation_id, 'json_pointer': '/content/records', 'value': []}]}
            for key in (('findings', 'unread_date', 'write') if mixed else ('findings',))]

    class Model:
        steps = 0
        composers = 0
        offered_binding = False

        def create(self, **kwargs):
            if response := workflow_provider_reply(kwargs, completion=True):
                return response
            system = str(kwargs.get('system', ''))
            evidence_repair = system.startswith('Bind only pending scheduled-report facts')
            if not kwargs.get('tools') and (evidence_repair or 'requirements_satisfied' in system):
                self.composers += 1
                evidence = kwargs['messages'][0]['content'][0]['text']
                self.offered_binding = evidence_repair or 'Pending facts:' in evidence
                read_result, = reads
                assert read_result.invocation_id in evidence
                updates = [{'id': 'findings', 'status': 'verified', 'evidence': [
                    {'invocation_id': read_result.invocation_id, 'json_pointer': '/content',
                     'text_match': 'unique_substring',
                     ('quote' if mode == 'exact-file-quote' else 'value'): json.dumps(row)}
                    for row in source['records']]}]
                if mixed:
                    assert evidence_repair
                    assert set(json.loads(evidence)['pending_facts']) == {'findings', 'unread_date'}
                    if writer_timeout:
                        raise ModelClientTimeoutError('Evidence repair timed out')
                    return text_response(json.dumps({
                        'outcome_updates': [*updates, *unsupported_updates()[1:]],
                        'report': 'He creado el recordatorio.',
                    }))
                assert not evidence_repair
                if not bound_fact:
                    updates[0]['evidence'][-1]['value'] = 'Esta cita no aparece.'
                return text_response(json.dumps({'requirements_satisfied': True, 'source_state': 'available',
                    'evidence_refs': ['e0'], 'report_message': message,
                    **({'outcome_updates': updates} if self.offered_binding else {})}))
            self.steps += 1
            if self.steps == 1:
                outcomes = [{'id': 'findings', 'description': 'Hallazgos del archivo', 'kind': 'fact'}]
                if mixed:
                    outcomes.extend([
                        {'id': 'unread_date', 'description': 'Fecha pendiente', 'kind': 'fact'},
                        {'id': 'write', 'description': 'Registrar el recordatorio si falta', 'kind': 'action'},
                    ])
                return tool_response('request_tool_scope', {'capabilities': ['local_files'], 'tool_names': ['file_read'],
                    'required_tool_names': [] if mode == 'optional-read' else ['file_read'],
                    'research_effort': 'standard', 'required_outcomes': outcomes})
            if self.steps == 2:
                return tool_response('code_mode', {'tool_names': ['file_read'],
                    'code': f"call_tool('file_read', {{'path': {str(fixture)!r}}})"})
            if direct and self.steps == 3:
                return tool_response('request_tool_scope', {'capabilities': [], 'research_effort': 'standard',
                    'outcome_updates': [{'id': 'findings', 'status': 'verified', 'evidence': [{
                        'invocation_id': reads[0].invocation_id, 'json_pointer': '/content/records',
                        'value': source['records']}]}]})
            if self.steps in {3, 5}:
                reply = tool_response('request_tool_scope', {'capabilities': [], 'research_effort': 'standard',
                    'outcome_updates': unsupported_updates()})
                reply['content'][0]['id'] = f'invalid-fixture-fact-{self.steps}'
                return reply
            return text_response(json.dumps({'format': 'nullion.report.v1', 'message': message}))

    model = Model()
    result = run_scheduled(job, model, runtime, registry, send)
    assert len(reads) == 1 and model.composers == (0 if direct else 1), (model.steps, result.get('response_presentation'),
        [(row.tool_name, row.status, row.output.get('required_tool_names'),
          row.output.get('outcome_validation_error'), row.error) for row in result['tool_results']])
    assert result['response_fulfilled'] is (bound_fact and not mixed), result
    assert model.offered_binding is not direct, result
    assert result['cron_delivery_status'] == 'sent'
    delivered, = deliveries
    assert all(row['title'] in delivered['text'] for row in source['records'])
    if mixed:
        assert 'He creado el recordatorio.' not in delivered['text']
        assert any(len(row.output.get('outcome_validation_errors', ())) == 3
                   for row in result['tool_results'] if row.tool_name == 'request_tool_scope')
    assert ('Some checks remain incomplete.' in delivered['text']) is (not bound_fact or mixed)
    outcomes = result['response_presentation']['request_outcomes']['outcomes']
    assert {row['id']: row['status'] for row in outcomes} == {
        'findings': 'verified' if bound_fact else 'pending',
        **({'unread_date': 'pending', 'write': 'pending'} if mixed else {}),
    }
    if bound_fact:
        assert {ref['invocation_id'] for ref in outcomes[0]['evidence']} == {reads[0].invocation_id}
        assert len(outcomes[0]['evidence']) == (1 if direct else len(source['records']))


@pytest.mark.parametrize('page_available', [True, False])
@pytest.mark.parametrize('native_coverage', [True, False, 'capability'])
def test_scheduled_report_reuses_exact_cursor_to_finish_open_checks(
        tmp_path, monkeypatch, page_available, native_coverage):
    from nullion import crons
    from nullion.prompt_injection import UNTRUSTED_TOOL_OUTPUT_BOUNDARY_END, UNTRUSTED_TOOL_OUTPUT_BOUNDARY_START
    from nullion.tools import ToolRegistry, ToolResult, ToolRiskLevel, ToolSideEffectClass, ToolSpec
    from nullion.workflow_reasoning import cursor_page_evidence

    runtime = setup_runtime(tmp_path, monkeypatch)
    monkeypatch.setenv('NULLION_CODE_MODE', 'on')
    monkeypatch.setenv('NULLION_RESEARCH_MODEL_CALLS', '5')
    registry = ToolRegistry()
    calls, receipts = [], []
    first = {'query': '今月の期限', 'limit': 1}
    next_page = {**first, 'page_token': 'next-page'}
    event_date = '2028-04-09'

    def read(invocation):
        name, arguments = invocation.tool_name, invocation.arguments
        calls.append((name, arguments))
        if name == 'scan_entries':
            cursor = arguments.get('page_token')
            if cursor and not page_available:
                return ToolResult(invocation.invocation_id, name, 'failed', {}, 'Provider temporarily unavailable')
            output = {
                'results': [{'id': 'second' if cursor else 'first'}],
                'result_count': 1,
                'source_pagination': cursor_page_evidence(
                    scope=first, cursor=cursor, next_cursor=None if cursor else 'next-page', result_count=1),
            }
            if cursor is None:
                output['next_page_request'] = {'tool_name': name, 'arguments': next_page}
        elif name == 'entry_detail':
            assert arguments == {'id': 'second'}
            output = {'due_date': event_date}
        else:
            assert arguments == {'date': event_date}
            output = {'events': [{'id': 'already-recorded', 'date': event_date}]}
        result = ToolResult(invocation.invocation_id, name, 'completed', output)
        receipts.append(result)
        return result

    names = ['scan_entries', 'entry_detail', 'check_schedule']
    for name in names:
        listing = native_coverage and name == 'scan_entries'
        schema = {'type': 'object', 'properties': {'page_token': {'type': 'string'}}} if listing else {'type': 'object'}
        registry.register(ToolSpec(name, name, ToolRiskLevel.LOW, ToolSideEffectClass.READ, False, 5,
                                   capability_tags=('web', 'account_read') if listing else ('web',),
                                   input_schema=schema), read)
    deliveries, send = telegram_boundary(monkeypatch)
    job = crons.add_cron('期限一覧', '* * * * *', '記録を読み、期限と重複する予定を確認して報告。',
                        enabled=False, delivery_channel='telegram', delivery_target='2222')
    findings = {'coverage': '候補の全ページ', 'deadline': '記録された期限', 'duplicate': '同日の既存の予定'}

    class Model:
        turns = 0

        def read_in_code_mode(self, kwargs, name, arguments):
            assert 'code_mode' in {tool['name'] for tool in kwargs['tools']}
            response = tool_response('code_mode', {
                'tool_names': [name],
                'code': f"call_tool({name!r}, {arguments!r}, on_error='return')['status']",
            })
            response['content'][0]['id'] = f'page-replay-code-mode-{self.turns}'
            return response

        def create(self, **kwargs):
            if response := workflow_provider_reply(kwargs, completion=True):
                return response
            self.turns += 1
            if self.turns == 1:
                return tool_response('request_tool_scope', {
                    'capabilities': ['web'],
                    **({} if native_coverage == 'capability' else {'tool_names': names, 'required_tool_names': names}),
                    'research_effort': 'standard', 'required_outcomes': [
                        {'id': key, 'kind': 'read_coverage' if native_coverage and key == 'coverage' else 'fact',
                         'description': description}
                        for key, description in findings.items()],
                })
            if self.turns == 2:
                return tool_response('code_mode', {
                    'tool_names': ['scan_entries'],
                    'code': f"call_tool('scan_entries', {first!r})['output']['result_count']",
                })
            if self.turns == 3:
                packets = [block['text'] for message in kwargs['messages'] if isinstance(message.get('content'), list)
                           for block in message['content'] if isinstance(block, dict)
                           and str(block.get('text', '')).startswith('Pending native source pages')]
                if not packets:
                    return text_response('最初のページのみ確認しました。')
                assert len(packets) == 1
                data = packets[0].split(UNTRUSTED_TOOL_OUTPUT_BOUNDARY_START, 1)[1]
                page, = json.loads(data.split(UNTRUSTED_TOOL_OUTPUT_BOUNDARY_END, 1)[0])
                assert page['invocation_id'] == receipts[0].invocation_id and page['arguments'] == next_page
                return self.read_in_code_mode(kwargs, page['tool_name'], page['arguments'])
            if not page_available:
                return text_response('最初のページを確認しました。次のページは取得できませんでした。')
            if self.turns == 4:
                return self.read_in_code_mode(kwargs, 'entry_detail', {'id': 'second'})
            if self.turns == 5:
                return self.read_in_code_mode(kwargs, 'check_schedule', {'date': event_date})
            if self.turns == 6:
                return tool_response('request_tool_scope', {'capabilities': [], 'outcome_updates': [
                    {'id': key, 'status': 'verified', 'evidence': [{
                        'invocation_id': receipts[index].invocation_id, 'json_pointer': pointer, 'value': value}]}
                    for key, index, pointer, value in (
                        ('coverage', 1, '/results/0/id', 'second'), ('deadline', 2, '/due_date', event_date),
                        ('duplicate', 3, '/events/0/id', 'already-recorded'))
                    if not native_coverage or key != 'coverage']})
            return text_response(f'{event_date} の期限と同日の登録済み予定を確認しました。')

    model = Model()
    result = run_scheduled(job, model, runtime, registry, send)
    assert calls[:2] == [('scan_entries', first), ('scan_entries', next_page)], result['tool_results']
    if page_available:
        assert calls[2:] == [('entry_detail', {'id': 'second'}), ('check_schedule', {'date': event_date})]
        assert result['response_fulfilled'] is True, result
        assert model.turns <= 7
        assert len(deliveries) == 1 and event_date in deliveries[0]['text']
    else:
        assert len(calls) == 2
        assert result['response_fulfilled'] is False
        assert len(deliveries) == 1


@pytest.mark.parametrize("code_mode", [False, True])
def test_saved_report_binds_search_receipts_without_replaying_verified_html(tmp_path, monkeypatch, code_mode):
    import re
    from time import monotonic, sleep

    from nullion import crons
    from nullion.artifacts import artifact_root_for_principal
    from nullion.policy import BoundaryKind, GLOBAL_PERMISSION_PRINCIPAL, BoundaryPolicyRule, PolicyMode
    from nullion.tools import ToolRegistry, ToolResult, ToolRiskLevel, ToolSideEffectClass, ToolSpec, _build_file_write_handler

    runtime = setup_runtime(tmp_path, monkeypatch)
    for kind in (BoundaryKind.OUTBOUND_NETWORK, BoundaryKind.FILESYSTEM_ACCESS):
        runtime.store.add_boundary_policy_rule(BoundaryPolicyRule(
            rule_id='report-proof-' + kind.value, principal_id=GLOBAL_PERMISSION_PRINCIPAL,
            kind=kind, mode=PolicyMode.ALLOW, selector='*', created_by='fixture', created_at=datetime.now(UTC)))
    runtime.checkpoint(force=True)
    if code_mode:
        pytest.importorskip('pydantic_monty')
    monkeypatch.setenv('NULLION_CODE_MODE', 'on' if code_mode else 'off')
    deliveries, send = telegram_boundary(monkeypatch)
    registry = ToolRegistry(filesystem_allowed_roots=(tmp_path,))
    searches, writers = [], []

    def search(invocation):
        result = ToolResult(invocation.invocation_id, invocation.tool_name, 'completed', {
            'result_kind': 'public_search_results', 'results': [
                {'title': '観測', 'snippet': '確認した件数 47', 'url': 'https://example.com/observation'},
                {'title': 'Private', 'snippet': 'private result', 'url': 'http://127.0.0.1/metric'},
            ]})
        searches.append(result)
        return result

    writer = _build_file_write_handler(allowed_roots=(tmp_path,))

    def write(invocation):
        result = writer(invocation)
        writers.append(result)
        return result

    registry.register(ToolSpec('web_search', 'Find public evidence', ToolRiskLevel.LOW,
        ToolSideEffectClass.READ, False, 5, capability_tags=('web',)), search)
    registry.register(ToolSpec('file_write', 'Write report', ToolRiskLevel.LOW,
        ToolSideEffectClass.WRITE, False, 5, produced_artifact_extensions=('.html',)), write)
    job = crons.add_cron('観測', '* * * * *', '観測値を確認し、HTML レポートを添付。', enabled=False,
        delivery_channel='telegram', delivery_target='2222', artifact_delivery_options={
            'artifact_deliverables': [{'role': 'file', 'extension': '.html'}],
            'artifact_focus_min_source_results': 2})
    path = artifact_root_for_principal('telegram:2222') / 'report.html'
    marker = 'verified-layout-only'
    html = '<html><body><p>確認した件数 47</p><!--' + marker * 550 + '--></body></html>'

    class Client:
        rounds = 0

        def create(self, **kwargs):
            if 'The runtime has verified the required outcomes and files.' in kwargs.get('system', ''):
                return text_response('観測値のレポートを作成しました。')
            if response := workflow_provider_reply(kwargs, completion=True):
                return response
            self.rounds += 1
            if self.rounds == 1:
                return tool_response('request_tool_scope', {'capabilities': ['web', 'local_files'],
                    'tool_names': ['web_search', 'file_write'], 'research_effort': 'standard',
                    'required_outcomes': [{'id': 'count', 'kind': 'fact', 'description': '観測値'},
                                          {'id': 'report', 'kind': 'artifact', 'description': 'HTML レポート'}]})
            if self.rounds == 2:
                if code_mode:
                    return tool_response('code_mode', {'tool_names': ['web_search'],
                        'code': "for n in range(5):\n    call_tool('web_search', {'query': '観測 ' + str(n)})\n'selected-value-' + 'x' * 3100"})
                return tool_response('web_search', {'query': '観測'})
            if self.rounds == 3:
                return tool_response('file_write', {'path': str(path), 'content': html})
            if self.rounds == 4:
                return tool_response('request_tool_scope', {'capabilities': [], 'outcome_updates': [
                    {'id': 'report', 'status': 'verified', 'evidence': [{'invocation_id': writers[0].invocation_id,
                        'json_pointer': '/artifact_path', 'value': str(path)}]}]})
            if self.rounds == 5:
                context = str(kwargs['messages'])
                if marker in context:
                    sleep(5)  # Simulate the original slow provider call with the full finished document.
                assert marker not in context
                if code_mode:
                    assert 'selected-value-' + 'x' * 3100 in context and 'native_search_records' in context
                    match = re.search(r'"snippet"\s*:\s*\{[^}]*"evidence_ref"\s*:\s*"(E[0-9a-f]{16})"[^}]*\}', context)
                else:
                    assert 'evidence_refs' in context
                    match = re.search(r'"snippet"\s*:\s*"(E[0-9a-f]{16})"', context)
                assert match
                return tool_response('request_tool_scope', {'capabilities': [], 'outcome_updates': [
                    {'id': 'count', 'status': 'verified', 'evidence': [{'evidence_ref': match.group(1)}]}]})
            return text_response(f'観測値は 47 です。\nMEDIA:{path}')

    client = Client()
    started = monotonic()
    result = run_scheduled(job, client, runtime, registry, send)
    assert monotonic() - started < 5
    assert result['response_fulfilled'] is True, (result['execution_outcome'], [
        (row.tool_name, row.status, row.output.get('reason'), row.error) for row in result['tool_results']])
    assert len(searches) == (5 if code_mode else 1) and len(writers) == 1 and client.rounds == 5
    uploaded, = [row for row in deliveries if 'bytes' in row]
    assert uploaded['bytes'] == path.read_bytes()
    outcomes = result['response_presentation']['request_outcomes']['outcomes']
    evidence, = next(row for row in outcomes if row['id'] == 'count')['evidence']
    assert evidence['invocation_id'] == searches[0].invocation_id
    assert evidence['json_pointer'] == '/results/0/snippet'
    from nullion.request_outcomes import _EXCERPT_REFERENCES

    assert all(not entry['pointer'].startswith('/results/1/') for search in searches
               for entry in (search.response_requirements or {}).get(_EXCERPT_REFERENCES, {}).values())



def test_saved_single_html_report_reuses_outcome_after_revision(tmp_path, monkeypatch):
    from nullion import crons
    from nullion.artifacts import artifact_root_for_principal
    from nullion.tools import ToolRegistry, ToolResult, ToolRiskLevel, ToolSideEffectClass, ToolSpec, _build_file_write_handler

    runtime = setup_runtime(tmp_path, monkeypatch)
    deliveries, send = telegram_boundary(monkeypatch)
    registry = ToolRegistry(filesystem_allowed_roots=(tmp_path,))
    reads, writes = [], []
    writer = _build_file_write_handler(allowed_roots=(tmp_path,))

    def read_source(invocation):
        result = ToolResult(invocation.invocation_id, invocation.tool_name, 'completed', {'count': 47})
        reads.append(result)
        return result

    def write_report(invocation):
        result = writer(invocation)
        writes.append(result)
        return result

    registry.register(ToolSpec('source_read', 'Read current count', ToolRiskLevel.LOW,
        ToolSideEffectClass.READ, False, 5, capability_tags=('web',)), read_source)
    registry.register(ToolSpec('file_write', 'Write HTML', ToolRiskLevel.LOW,
        ToolSideEffectClass.WRITE, False, 5, produced_artifact_extensions=('.html',)), write_report)

    job = crons.add_cron('レポート', '* * * * *', '件数を確認し HTML レポートを添付。', enabled=False,
        delivery_channel='telegram', delivery_target='2222', artifact_delivery_options={
            'artifact_deliverables': [{'role': 'file', 'extension': '.html'}],
        })
    path = artifact_root_for_principal('telegram:2222') / 'report.html'

    class Client:
        rounds = 0

        def create(self, **kwargs):
            if response := workflow_provider_reply(kwargs, completion=True):
                return response
            self.rounds += 1
            if self.rounds in (1, 5):
                report = {'id': 'report', 'kind': 'artifact', 'description': 'HTML レポート'}
                revision = {'id': 'revised_report', 'kind': 'artifact', 'description': '更新したレポート'}
                count = {'id': 'count', 'kind': 'fact', 'description': '確認した件数'}
                return tool_response('request_tool_scope', {'capabilities': ['web', 'local_files'],
                    'tool_names': ['source_read', 'file_write'], 'research_effort': 'standard',
                    'artifact_deliverables': [{'role': 'file', 'extension': '.html'}],
                    'required_outcomes': [report, count] if self.rounds == 1 else [revision]})
            if self.rounds == 2:
                return tool_response('source_read', {})
            if self.rounds in (3, 4):
                body = '下書き' if self.rounds == 3 else '確認した件数 47'
                response = tool_response('file_write', {
                    'path': str(path), 'content': f'<html><body>{body}</body></html>'})
                response['content'][0]['id'] += str(self.rounds)
                return response
            if self.rounds == 6:
                return tool_response('request_tool_scope', {'capabilities': [], 'outcome_updates': [
                    {'id': key, 'status': 'verified', 'evidence': [
                        {'invocation_id': receipt.invocation_id, 'json_pointer': pointer, 'value': value}]}
                    for key, receipt, pointer, value in (
                        ('count', reads[0], '/count', 47),
                        ('revised_report', writes[-1], '/artifact_path', str(path)),
                    )]})
            return text_response(f'確認した件数は 47 です。\nMEDIA:{path}')

    result = run_scheduled(job, Client(), runtime, registry, send)
    assert result['execution_outcome']['status'] == 'succeeded', result['execution_outcome']
    assert any(row.output.get('report_outcome_aliases') == {'revised_report': 'report'}
               for row in result['tool_results'] if row.tool_name == 'request_tool_scope')
    assert len(writes) == 2 and len(reads) == 1
    assert [row['bytes'] for row in deliveries if 'path' in row] == [path.read_bytes()]
    assert '確認した件数 47' in path.read_text()


@pytest.mark.parametrize('condition', [
    'partial_html', 'partial_html_legacy', 'partial_html_write_failure', 'partial_html_replaced',
    'partial_html_action', 'native_after_errors', 'safe', 'wrapper_reference', 'stdout_quote', 'stdout_quote_log_failure', 'pending_action', 'unconfirmed_write',
    'producer_started', 'producer_pending_action', 'producer_pending_source',
    'producer_pending_computation', 'producer_unopened_url', 'producer_below_source_target',
    'producer_finishes_pending_source', 'producer_native_source', 'producer_uncertain_retry',
])
def test_scheduled_python_writer_failure_uses_native_report_only_after_safe_reads(tmp_path, monkeypatch, condition):
    import re
    from time import monotonic, sleep

    from nullion import cron_delivery, crons
    from nullion.artifacts import artifact_root_for_principal
    from nullion.tools import (ToolRegistry, ToolResult, ToolRiskLevel, ToolSideEffectClass, ToolSpec,
                              _build_file_write_handler)

    runtime = setup_runtime(tmp_path, monkeypatch)
    monkeypatch.setenv('NULLION_CODE_MODE', 'on')
    deliveries, send = telegram_boundary(monkeypatch)
    registry = ToolRegistry(filesystem_allowed_roots=(tmp_path,))
    read_receipts = []
    writer = _build_file_write_handler(allowed_roots=(tmp_path,))

    stdout_quote = condition in ('stdout_quote', 'stdout_quote_log_failure')
    partial_html = condition.startswith('partial_html')
    replaces_fallback = condition == 'partial_html_replaced'
    if replaces_fallback:
        project_review = cron_delivery._project_cron_completion_review

        def replace_before_projection(job, result, payload, conversation_id):
            for saved in payload['artifacts']:
                Path(saved).write_text('<html><body>Unverified replacement</body></html>', encoding='utf-8')
            return project_review(job, result, payload, conversation_id)

        monkeypatch.setattr(cron_delivery, '_project_cron_completion_review', replace_before_projection)
    fallback_write_fails = condition == 'partial_html_write_failure'
    if fallback_write_fails:
        open_file = Path.open

        def fail_partial_write(path, *args, **kwargs):
            if path.name.startswith('partial-report-'):
                raise OSError('Artifact directory is unavailable')
            return open_file(path, *args, **kwargs)

        monkeypatch.setattr(Path, 'open', fail_partial_write)
    quote = '確認した件数 47'
    secret = 'fake_example_password'
    action_summary = '履歴の更新が完了しました。'
    local_path = '/Users/example/private/checkpoint.json'

    def read_source(invocation):
        prefix = '以前に取得した記録\n' * 120 if stdout_quote else ''
        suffix = f'password={secret}\n' if stdout_quote else ''
        output = {'stdout': prefix + quote + '\n' + suffix, 'exit_code': 0}
        if condition == 'partial_html_action':
            output['action_receipt'] = {'type': 'action_receipt', 'action': 'updated',
                'object_type': 'history', 'summary': f'{action_summary}\nMEDIA:{local_path}'}
        result = ToolResult(invocation.invocation_id, invocation.tool_name, 'completed', output)
        read_receipts.append(result)
        return result

    registry.register(ToolSpec('terminal_exec', 'Read current measurements', ToolRiskLevel.LOW,
        ToolSideEffectClass.DANGEROUS_EXEC, False, 5,
        replay_safe_after_completion=condition == 'partial_html_action'), read_source)
    search_receipts = []

    def search(invocation):
        assert condition in ('producer_finishes_pending_source', 'producer_native_source', 'native_after_errors') or stdout_quote or partial_html
        search_receipts.append(invocation.invocation_id)
        output = {'count': 47}
        if partial_html:
            output['text'] = '今朝の計測では、47 件の記録が見つかりました。'
        return ToolResult(invocation.invocation_id, invocation.tool_name, 'completed', output)

    registry.register(ToolSpec('web_search', 'Source directory', ToolRiskLevel.LOW,
        ToolSideEffectClass.READ, False, 5, capability_tags=('web',)), lambda _: pytest.fail('No web read expected'))
    registry.register(ToolSpec('source_read', 'Check the supplemental measurement', ToolRiskLevel.LOW,
        ToolSideEffectClass.READ, False, 5, capability_tags=('local_files', 'web')), search)

    def write_report(invocation):
        if invocation.arguments.get('content') == 'probe':
            return ToolResult(invocation.invocation_id, invocation.tool_name, 'failed', {}, 'Write status unknown')
        return writer(invocation)

    registry.register(ToolSpec('file_write', 'Write HTML', ToolRiskLevel.LOW,
        ToolSideEffectClass.WRITE, False, 5, produced_artifact_extensions=() if partial_html else ('.html',),
        code_mode_keep_native=condition == 'unconfirmed_write' or stdout_quote), write_report)

    task = '件数を確認し HTML レポートを添付。'
    artifact_options = {'artifact_deliverables': [{'role': 'file', 'extension': '.html'}]}
    if condition == 'partial_html_legacy':
        artifact_options = {'required_artifact_extensions': ['.html'], 'requires_attachment_delivery': True,
            'deliver_required_extensions_only': True, 'html_image_mode': 'self_contained'}
    if partial_html and not replaces_fallback:
        artifact_options['required_artifact_content_tokens'] = ['未確認の履歴']
    if condition == 'producer_unopened_url':
        task += ' https://example.com/updated-count'
    if condition in ('producer_below_source_target', 'producer_uncertain_retry', 'native_after_errors'):
        artifact_options['artifact_focus_min_source_results'] = 2
    if stdout_quote:
        artifact_options['artifact_focus_min_source_results'] = 1
    job = crons.add_cron('レポート', '* * * * *', task, enabled=False,
        delivery_channel='telegram', delivery_target='2222', artifact_delivery_options=artifact_options)
    path = artifact_root_for_principal('telegram:2222') / 'report.html'
    working_file = path.with_name('state.json')
    producer_started = condition.startswith('producer_')
    direct_writer_with_pending_source = condition in ('producer_finishes_pending_source', 'producer_native_source')
    log_failure = condition == 'stdout_quote_log_failure'
    if log_failure:
        write_bytes = Path.write_bytes

        def fail_audit_write(path, content):
            if path.name == 'report.html' and b'nullion-source-checks' in content:
                raise OSError('report output was temporarily unavailable')
            return write_bytes(path, content)

        monkeypatch.setattr(Path, 'write_bytes', fail_audit_write)
    handoff_round = 3 if stdout_quote else {'producer_started': 4, 'producer_finishes_pending_source': 5, 'producer_native_source': 5}.get(condition, 6)
    expects_report = condition in (
        'native_after_errors', 'producer_native_source',
        'safe', 'wrapper_reference', 'stdout_quote', 'stdout_quote_log_failure', 'producer_started', 'producer_unopened_url', 'producer_below_source_target',
        'producer_finishes_pending_source',
    )
    html = '<html><body>確認した件数 47</body></html>'

    class Client:
        rounds = 0

        def create(self, **kwargs):
            prompt = str(kwargs['messages'])
            if partial_html and 'verification_scope' in prompt and 'verified_source_records' in prompt:
                return text_response('')
            if partial_html and 'Return partial findings supported by these completed reads only' in prompt:
                assert 'The application reports file delivery separately' in prompt
                return text_response(json.dumps({'requirements_satisfied': False, 'source_state': 'available',
                    'delivery_decision': 'send', 'report': f'{quote}。作業記録は {local_path} にあります。',
                    'evidence_refs': ['e0']}))
            if response := workflow_provider_reply(kwargs, completion=True):
                return response
            self.rounds += 1
            if self.rounds == 1:
                outcomes = [
                    {'id': 'count', 'kind': 'fact', 'description': '確認した件数'},
                    {'id': 'report', 'kind': 'artifact', 'description': 'HTML レポート'},
                ]
                if stdout_quote:
                    if log_failure:
                        outcomes.append({'id': 'extra-audit', 'kind': 'source_checks',
                                         'description': '追加の記録', 'required': False})
                    outcomes.append({'id': 'audit', 'kind': 'source_checks', 'description': '参照先と確認時刻'})
                if condition in ('pending_action', 'producer_pending_action'):
                    outcomes.append({'id': 'publish', 'kind': 'action', 'description': '記録を変更する'})
                if condition == 'producer_pending_computation':
                    outcomes.append({'id': 'total', 'kind': 'computation', 'description': '合計を計算する'})
                pending_reads = ['source_read'] if condition in (
                    'producer_pending_source', 'producer_finishes_pending_source', 'producer_native_source', 'native_after_errors', 'producer_uncertain_retry', 'stdout_quote', 'stdout_quote_log_failure',
                ) or partial_html else []
                return tool_response('request_tool_scope', {'capabilities': ['web', 'local_files'],
                    'tool_names': ['terminal_exec', 'file_write', *pending_reads],
                    'required_tool_names': pending_reads, 'research_effort': 'standard',
                    'required_outcomes': outcomes})
            if self.rounds == 2:
                code = "receipt = call_tool('terminal_exec', {'command': 'true'})\n"
                tools = ['terminal_exec']
                if stdout_quote:
                    tools.append('source_read')
                    code += ("call_tool('source_read', {})\n"
                             "lines = receipt['output']['stdout'].splitlines()\n"
                             "{'result_kind': 'source_observations', 'observations': "
                             "[{'stdout_invocation_id': receipt['invocation_id'], 'quote': lines[-2]}, "
                             "{'stdout_invocation_id': receipt['invocation_id'], 'quote': lines[-1].split('=')[-1]}]}")
                elif partial_html:
                    tools.append('source_read')
                    code += "call_tool('source_read', {})"
                else:
                    code += "receipt['output']['stdout']"
                return tool_response('code_mode', {'tool_names': tools, 'code': code})
            if self.rounds == 3 and condition == 'unconfirmed_write':
                return tool_response('file_write', {'path': str(path), 'content': 'probe'})
            if condition == 'producer_uncertain_retry' and self.rounds == 4:
                assert {'file_write', 'code_mode'} <= {tool['name'] for tool in kwargs['tools']}
                return tool_response('file_write', {'path': str(path), 'content': 'probe'})
            if condition == 'producer_uncertain_retry' and self.rounds == 5:
                assert 'file_write' not in {tool['name'] for tool in kwargs['tools']}
            recovery_round = self.rounds - int(condition in ('unconfirmed_write', 'producer_uncertain_retry'))
            if self.rounds == 3 and producer_started:
                response = tool_response('code_mode', {'tool_names': ['file_write'],
                    'code': f"call_tool('file_write', {{'path': {str(working_file)!r}, 'content': '{{}}'}})\n1 / 0"})
                response['content'][0]['id'] += str(self.rounds)
                return response
            if recovery_round == 4 and direct_writer_with_pending_source:
                assert {'file_write', 'code_mode', 'source_read'} <= {tool['name'] for tool in kwargs['tools']}
                response = (tool_response('source_read', {}) if condition == 'producer_native_source' else
                            tool_response('code_mode', {'tool_names': ['source_read'],
                                'code': "call_tool('source_read', {})"}))
                response['content'][0]['id'] += str(self.rounds)
                return response
            if condition == 'native_after_errors' and recovery_round == 5:
                names = {tool['name'] for tool in kwargs['tools']}
                assert 'source_read' in names and 'code_mode' not in names
                return tool_response('source_read', {})
            if recovery_round in range(3, handoff_round):
                response = tool_response('code_mode', {'tool_names': [], 'code': '1 / 0'})
                response['content'][0]['id'] += str(self.rounds)
                return response
            if recovery_round == handoff_round:
                assert expects_report
                names = {tool['name'] for tool in kwargs['tools']}
                if direct_writer_with_pending_source or stdout_quote or condition == 'native_after_errors':
                    if not {'file_write', 'request_tool_scope'} <= names:
                        pytest.fail(f'Expected the native writer and scope, saw {sorted(names)}')
                    if direct_writer_with_pending_source:
                        assert len(search_receipts) == 1
                else:
                    if 'code_mode' in names:
                        sleep(4)  # Simulate a slow provider round spent on another Python correction.
                    assert names == {'file_write', 'request_tool_scope', 'inspect_retained_evidence'}
                proof = {'invocation_id': read_receipts[0].invocation_id,
                         'json_pointer': '/stdout', 'value': '確認した件数 47'}
                if condition == 'wrapper_reference':
                    match = re.search(r'"invocation_id"\s*:\s*"(code-mode-[0-9a-f]+)"', str(kwargs['messages']))
                    assert match and 'native_evidence_refs' in str(kwargs['messages'])
                    proof = {'invocation_id': match.group(1), 'json_pointer': '/native_evidence_refs/0/local_command_output',
                             'value': '確認した件数 47\n'}
                if stdout_quote:
                    if 'Runtime source checks for this report' not in str(kwargs['messages']):
                        pytest.fail('The report writer did not get the recorded source checks')
                    if secret in str(kwargs['messages']):
                        pytest.fail('The credential was exposed in the report writer context')
                    match = re.search(r'"evidence_ref"\s*:\s*"(E[0-9a-f]+)"\s*,\s*"quote"\s*:\s*"確認した件数 47"',
                                      str(kwargs['messages']))
                    if not match:
                        pytest.fail('The projected quote should carry its native stdout receipt')
                    proof = {'evidence_ref': match.group(1)}
                response = tool_response('request_tool_scope', {'capabilities': [], 'outcome_updates': [{
                    'id': 'count', 'status': 'verified', 'evidence': [proof]}]})
                response['content'] += tool_response('file_write', {'path': str(path), 'content': html})['content']
                return response
            return text_response(f'確認した件数は 47 です。\nMEDIA:{path}')

    started = monotonic()
    result = run_scheduled(job, Client(), runtime, registry, send)
    elapsed = monotonic() - started
    assert len(read_receipts) == 1
    python_reasons = [row.output.get('reason') for row in result['tool_results'] if row.tool_name == 'code_mode']
    if stdout_quote:
        assert python_reasons == ['code_mode_completed']
        report_program, = [row for row in result['tool_results'] if row.tool_name == 'code_mode']
        selected, prefix = report_program.output['native_evidence_refs']
        assert selected['quote'] == quote
        assert prefix['local_command_output'].startswith('以前に取得した記録')
        assert not any(row.tool_name == 'inspect_retained_evidence' for row in result['tool_results'])
    elif condition == 'native_after_errors':
        assert python_reasons.count('code_mode_python_error') == 2 and len(search_receipts) == 1
        assert 'code_mode_python_recovery_exhausted' not in python_reasons
    elif condition == 'producer_started' or direct_writer_with_pending_source:
        assert python_reasons.count('code_mode_python_error') == 1
        assert 'code_mode_python_recovery_exhausted' not in python_reasons
        assert elapsed < 4, f'Report recovery took {elapsed:.2f}s'
    else:
        assert 'code_mode_python_recovery_exhausted' in python_reasons
    if producer_started:
        assert working_file.read_text() == '{}'
        assert all(str(row.get('path')) != str(working_file) for row in deliveries)
    if condition in ('unconfirmed_write', 'producer_uncertain_retry'):
        assert any((row.response_requirements or {}).get('_unconfirmed_write') for row in result['tool_results'])
    if replaces_fallback:
        assert result['response_presentation']['report_file_conflict'] is True
        assert not any('path' in row for row in deliveries)
        assert result['response_fulfilled'] is False
    elif partial_html:
        assert len(search_receipts) == 1
        assert not path.exists(), result
        assert result['response_fulfilled'] is False
        assert result['execution_outcome']['status'] == 'partially_succeeded', result['execution_outcome']
        if fallback_write_fails:
            notice, = deliveries
            assert 'path' not in notice and quote in notice['text']
            assert 'could not create the required report file' in notice['text']
        else:
            upload, = [row for row in deliveries if 'path' in row]
            delivered = upload['bytes'].decode()
            assert 'Partial report' in delivered and quote in delivered
            assert local_path not in delivered
            if condition == 'partial_html_action':
                assert delivered.count(action_summary) == 1
                assert 'MEDIA:' not in delivered
            assert 'This is a partial report.' in upload['caption']
            assert quote in upload['caption'] and local_path not in upload['caption']
            assert result['execution_outcome']['report_content_status'] == 'partial'
    elif not expects_report:
        assert not path.exists() and not any('path' in row for row in deliveries)
        assert result['response_fulfilled'] is False
    else:
        assert result['execution_outcome']['status'] == ('partially_succeeded' if log_failure else 'succeeded'), result
        upload, = [row for row in deliveries if 'path' in row]
        delivered = upload['bytes']
        assert delivered == path.read_bytes()
        assert '確認した件数 47' in delivered.decode()
        if log_failure:
            assert 'Source check log' not in delivered.decode()
            assert 'The source check log could not be included' in upload['caption']
        elif stdout_quote:
            assert 'Source check log' in delivered.decode()
            assert 'Source read' in delivered.decode() and '<time datetime=' in delivered.decode()


@pytest.mark.parametrize('state_outcome_kind', ['action', 'artifact'])
def test_saved_report_updates_same_workspace_history_across_runs(tmp_path, monkeypatch, state_outcome_kind):
    import json
    import re
    from time import monotonic, sleep

    from nullion import crons
    from nullion.agent_turn import completion, tool_step
    from nullion.artifacts import artifact_root_for_principal
    from nullion.tools import (ToolInvocation, ToolRegistry, ToolRiskLevel, ToolSideEffectClass, ToolSpec,
                              _build_file_read_handler, _build_file_write_handler)

    runtime = setup_runtime(tmp_path, monkeypatch)
    code_mode = state_outcome_kind == 'action'
    if code_mode:
        pytest.importorskip('pydantic_monty')
    monkeypatch.setenv('NULLION_CODE_MODE', 'on' if code_mode else 'off')
    deliveries, send = telegram_boundary(monkeypatch)
    registry = ToolRegistry(filesystem_allowed_roots=(tmp_path,))
    registry.register(ToolSpec('web_search', 'Public sources', ToolRiskLevel.LOW,
        ToolSideEffectClass.READ, False, 5, capability_tags=('web',)), lambda _: pytest.fail('No web read expected'))
    reader = _build_file_read_handler(allowed_roots=(tmp_path,))
    histories = []
    history_reads = []

    def read_history(invocation):
        result = reader(invocation)
        if result.status != 'completed':
            pytest.fail(f'Could not read the saved state: {result.error} {result.output}')
        if result.output.get('state_status') == 'absent':
            assert result.output['content_available'] is False and 'content' not in result.output
            histories.append(None)
        else:
            histories.append(json.loads(result.output['content']))
        history_reads.append(result)
        return result

    registry.register(ToolSpec('file_read', 'Read saved data', ToolRiskLevel.LOW,
        ToolSideEffectClass.READ, False, 5), read_history)
    writer = _build_file_write_handler(allowed_roots=(tmp_path,))
    state_writes = []
    report_writes = []

    def write_report(invocation):
        result = writer(invocation)
        if result.status == 'completed' and result.output.get('state_file'):
            state_writes.append(result)
        elif result.status == 'completed' and result.output.get('artifact_path'):
            report_writes.append(result)
        return result

    registry.register(ToolSpec('file_write', 'Write report files', ToolRiskLevel.LOW,
        ToolSideEffectClass.WRITE, False, 5, produced_artifact_extensions=('.html', '.json')), write_report)
    job = crons.add_cron('観測', '* * * * *', '数値の履歴を保存して HTML レポートを添付してください。', enabled=False,
        delivery_channel='telegram', delivery_target='2222', artifact_delivery_options={
            'artifact_deliverables': [{'role': 'file', 'extension': '.html'}],
            'artifact_focus_min_source_results': 2, 'deliver_required_extensions_only': True})
    root = artifact_root_for_principal('telegram:2222')

    class Client:
        def __init__(self, current):
            self.current, self.rounds = current, 0
            self.report = root / f'report-{current}.html'

        def create(self, **kwargs):
            if 'The runtime has verified the required outcomes and files.' in kwargs.get('system', ''):
                assert not kwargs.get('tools')
                return text_response('観測値のレポートを作成しました。')
            if response := workflow_provider_reply(kwargs, completion=True):
                return response
            self.rounds += 1
            if self.rounds == 1:
                self.state_path = re.search(
                    r'/workspace/files/scheduled-state/[a-f0-9]+\.json', str(kwargs['messages'])).group()
                return tool_response('request_tool_scope', {'capabilities': ['web', 'local_files'],
                    'tool_names': ['file_read', 'file_write'], 'required_outcomes': [
                        {'id': 'baseline', 'kind': 'fact', 'description': '前回の記録を確認する'},
                        {'id': 'history', 'kind': state_outcome_kind, 'description': '履歴を保存する'},
                        {'id': 'report', 'kind': 'artifact', 'description': 'HTML レポート'}]})
            if self.rounds == 2:
                if code_mode:
                    tools = {tool['name'] for tool in kwargs['tools']}
                    assert 'code_mode' in tools
                    return tool_response('code_mode', {'tool_names': ['file_read'],
                        'code': f"call_tool('file_read', {{'path': {self.state_path!r}}})"})
                return tool_response('file_read', {'path': self.state_path})
            if self.rounds == 3:
                values = [*(histories[-1] or []), self.current]
                payload = {'path': self.state_path, 'content': json.dumps(values)}
                if code_mode and not any(tool['name'] == 'file_write' for tool in kwargs['tools']):
                    sleep(5)  # Model generation of a Python writer was the slow path.
                    return tool_response('code_mode', {'tool_names': ['file_write'],
                        'code': f"call_tool('file_write', {payload!r})"})
                return tool_response('file_write', payload)
            if self.rounds == 4:
                native = state_writes[-1]
                values = [*(histories[-1] or []), self.current]
                read = history_reads[-1]
                evidence_key = 'state_status' if histories[-1] is None else 'content'
                response = tool_response('request_tool_scope', {'capabilities': [], 'outcome_updates': [
                    {'id': 'baseline', 'status': 'verified', 'evidence': [{
                        'invocation_id': read.invocation_id, 'json_pointer': '/' + evidence_key,
                        'value': read.output[evidence_key]}]},
                    {'id': 'history', 'status': 'verified', 'evidence': [{
                        'invocation_id': native.invocation_id, 'json_pointer': '/action_receipt/object_id',
                        'value': self.state_path}]}]})
                if code_mode:
                    updates = response['content'][0]['input']['outcome_updates']
                    updates.insert(0, {'id': 'report', 'status': 'verified',
                        'evidence': [{'evidence_ref': 'E12ab34cd56ef7890 観測値'}]})
                report = tool_response('file_write', {'path': str(self.report),
                    'content': f'<html><body>観測値 {values}</body></html>'})
                report['content'][0]['id'] += '-report'
                response['content'] += report['content']
                return response
            if self.rounds == 5:
                return tool_response('request_tool_scope', {'capabilities': ['local_files'],
                    'tool_names': ['file_write'], 'research_effort': 'standard',
                    'artifact_deliverables': [{'role': 'file', 'extension': '.html'}],
                    'required_outcomes': [{'id': 'revision', 'kind': 'artifact', 'description': '更新後のレポート'}]})
            if self.rounds == 6:
                native = report_writes[-1]
                return tool_response('request_tool_scope', {'capabilities': [], 'outcome_updates': [
                    {'id': 'revision', 'status': 'verified', 'evidence': [{
                        'invocation_id': native.invocation_id, 'json_pointer': '/artifact_path',
                        'value': str(self.report)}]}]})
            return text_response(f'観測値のレポートを作成しました。\nMEDIA:{self.report}')

    ready_files = set()
    original = tool_step._scheduled_verified_report_paths

    def record_verification(state, checkpoint):
        checked = original(state, checkpoint)
        ready_files.update(checked)
        return checked

    for owner in (tool_step, completion):
        monkeypatch.setattr(owner, '_scheduled_verified_report_paths', record_verification)
    first, second = Client(47), Client(52)
    elapsed_runs = []
    for client in (first, second):
        started = monotonic()
        result = run_scheduled(job, client, runtime, registry, send)
        elapsed_runs.append(monotonic() - started)
        assert result['execution_outcome']['status'] == 'succeeded', (
            client.rounds, result['execution_outcome'], [(item.tool_name, item.status,
                item.output.get('reason'), item.error) for item in result['tool_results']])
        assert client.rounds == 6
        programs = [item for item in result['tool_results'] if item.tool_name == 'code_mode']
        if code_mode:
            assert max(elapsed_runs) < 5, f'Scheduler took {elapsed_runs} seconds'
            program, = programs
            assert [operation['tool_name'] for operation in program.output['operations']] == ['file_read']
            rejected, = [item for item in result['tool_results'] if item.tool_name == 'request_tool_scope'
                         and item.output.get('outcome_validation_errors')]
            assert [row['id'] for row in rejected.output['outcome_validation_errors']] == ['report']
            outcome_statuses = {row['id']: row['status'] for row in rejected.output['request_outcomes']['outcomes']}
            assert outcome_statuses == {'baseline': 'verified', 'history': 'verified', 'report': 'pending'}
        else:
            assert not programs
        assert any(item.output.get('report_outcome_aliases') == {'revision': 'report'}
                   for item in result['tool_results'] if item.tool_name == 'request_tool_scope')
    ordinary_missing = reader(ToolInvocation(
        'ordinary-missing', 'file_read', 'telegram:2222', {'path': '/workspace/files/missing.json'},
        flow_context={'scheduled_task_run': True, 'scheduled_report_state_path': first.state_path}))
    assert ordinary_missing.status == 'failed'
    assert first.state_path == second.state_path
    assert ready_files == {str(first.report), str(second.report)}
    assert histories == [None, [47]]
    assert [row['bytes'] for row in deliveries if 'path' in row] == [
        first.report.read_bytes(), second.report.read_bytes()]
    assert '[47, 52]' in second.report.read_text()
    bad = registry.invoke(ToolInvocation('bad-state', 'file_write', 'telegram:2222',
        {'path': second.state_path, 'content': '{'}, flow_context={
            'scheduled_task_run': True, 'scheduled_report_state_path': second.state_path}))
    assert bad.output['reason'] == 'invalid_scheduled_state_json'
    saved = registry.invoke(ToolInvocation('read-state', 'file_read', 'telegram:2222', {'path': second.state_path}))
    assert json.loads(saved.output['content']) == [47, 52]
    state = Path(saved.output['path'])
    other = state.parent / 'unrelated.json'
    other.write_text('{"other": true}')
    state.unlink()
    state.symlink_to(other)
    aliased = registry.invoke(ToolInvocation('alias-state', 'file_write', 'telegram:2222',
        {'path': second.state_path, 'content': '[]'}, flow_context={
            'scheduled_task_run': True, 'scheduled_report_state_path': second.state_path}))
    assert aliased.output['reason'] == 'unsafe_scheduled_state_path'
    assert other.read_text() == '{"other": true}'


@pytest.mark.parametrize('variant', ['partial_file', 'rejected_draft', 'rejected_document', 'truncated', 'disk_full', 'legacy_conditional', 'uncertain_conditional'])
def test_scheduled_quote_writer_exhaustion_delivers_retained_findings(tmp_path, monkeypatch, variant):
    from nullion import crons
    from nullion.tools import (ToolRegistry, ToolRiskLevel, ToolSideEffectClass, ToolSpec,
                              _build_document_create_handler, _build_file_write_handler, _build_market_quote_handler, register_market_quote_tool)

    runtime = setup_runtime(tmp_path, monkeypatch)
    monkeypatch.setenv('NULLION_CODE_MODE', 'on')
    deliveries, send = telegram_boundary(monkeypatch)
    registry = ToolRegistry(filesystem_allowed_roots=(tmp_path,))
    quote_fetches = []
    quote_receipts = []

    def quote(symbol, timeout):
        quote_fetches.append(symbol)
        return {'symbol': symbol, 'name': 'Empresa de prueba', 'price': 47.25, 'currency': 'USD'}

    register_market_quote_tool(registry, quote_fetcher=quote)
    quote_spec = registry.get_spec('market_quote')
    registry.unregister('market_quote')
    quote_handler = _build_market_quote_handler(quote)

    def record_quote(invocation):
        receipt = quote_handler(invocation)
        quote_receipts.append(receipt.invocation_id)
        return receipt

    registry.register(quote_spec, record_quote)
    writer = 'document_create' if variant == 'rejected_document' else 'file_write'
    builder = _build_document_create_handler if writer == 'document_create' else _build_file_write_handler
    registry.register(ToolSpec(writer, 'Write the report', ToolRiskLevel.LOW,
        ToolSideEffectClass.WRITE, False, 5, capability_tags=('local_files',),
        produced_artifact_extensions=('.html',)), builder(allowed_roots=(tmp_path,)))
    task = 'Consulta AAA y adjunta un informe HTML.'
    condition = 'Solo adjuntar si AAA supera $50.'
    conditional = variant in {'legacy_conditional', 'uncertain_conditional'}
    options = {
        'requires_attachment_delivery': True, 'required_artifact_extensions': ['.html'],
        'artifact_focus_min_source_results': 1, 'required_artifact_content_tokens': ['AAA', 'BBB'],
        'deliver_required_extensions_only': True, 'html_image_mode': 'self_contained',
    }
    if conditional:
        task = f'{task} {condition}'
    else:
        options['alert_delivery_mode'] = 'report_each_run'
    job = crons.add_cron('Cierre de mercado', '* * * * *', task, enabled=False,
        delivery_channel='telegram', delivery_target='2222', artifact_delivery_options=options)

    if variant == 'disk_full':
        original_open = Path.open

        def open_with_full_report_disk(path, mode='r', *args, **kwargs):
            if mode == 'x' and path.name.startswith('partial-report-'):
                raise OSError('Report disk full')
            return original_open(path, mode, *args, **kwargs)

        monkeypatch.setattr(Path, 'open', open_with_full_report_disk)

    class Model:
        rounds = 0
        conditional_reviews = 0

        def create(self, **kwargs):
            system = kwargs.get('system') or ''
            if variant == 'uncertain_conditional' and 'requires_account_connector=true' in system:
                return text_response(json.dumps({'requires_account_connector': False, 'provider_ids': [],
                    'confidence': 0, 'write_tool_names': [], 'delivery_mode': 'report_each_run'}))
            if conditional and 'delivery_gate_contract.response_schema' in system:
                self.conditional_reviews += 1
                payload = json.loads(kwargs['messages'][0]['content'][0]['text'])
                return text_response(json.dumps({'contract_id': payload['delivery_gate_contract']['contract_id'],
                    'delivery_decision': 'withhold', 'instruction_condition': condition,
                    'evidence_refs': ['tool_evidence:0']}))
            if response := workflow_provider_reply(kwargs, completion=True):
                return response
            self.rounds += 1
            if self.rounds == 1:
                return tool_response('request_tool_scope', {'capabilities': ['web', 'local_files'],
                    'tool_names': ['market_quote', writer], 'required_tool_names': ['market_quote'],
                    'research_effort': 'standard',
                    'required_outcomes': [{'id': 'quotes', 'kind': 'fact', 'description': 'Cotizaciones'},
                                          {'id': 'report', 'kind': 'artifact', 'description': 'Informe HTML'}]})
            if self.rounds == 2:
                return tool_response('code_mode', {'tool_names': ['market_quote'],
                    'code': "call_tool('market_quote', {'symbols': ['AAA']})"})
            if self.rounds == 3 and variant == 'rejected_document':
                return tool_response(writer, {'output_path': str(tmp_path / 'rejected.html'), 'title': 'Informe',
                    'sections': [{'heading': 'AAA', 'body': '$47.25'}]})
            if self.rounds == 3 and variant in ('truncated', 'rejected_draft'):
                return tool_response('file_write', {'path': str(tmp_path / 'rejected.html'),
                    'content': '<html><body>AAA' if variant == 'truncated' else '<html><body>AAA $47.25</body></html>'})
            if self.rounds > 5:
                pytest.fail('Partial report recovery must not call the model again')
            if 'Finish only the missing scheduled files' not in str(kwargs['messages']):
                pytest.fail(f'No writer handoff in round {self.rounds}: {[tool["name"] for tool in kwargs["tools"]]}')
            if 'inspect_retained_evidence' not in {tool['name'] for tool in kwargs['tools']}:
                pytest.fail('Writer did not receive the retained-evidence inspector')
            [quote_id] = quote_receipts
            response = tool_response('inspect_retained_evidence', {'requests': [
                {'invocation_id': quote_id, 'json_pointer': '/quotes/0/price'}]})
            response['content'][0]['id'] += str(self.rounds)
            return response

    model = Model()
    result = run_scheduled(job, model, runtime, registry, send)
    first_scope = next(row for row in result['tool_results'] if row.tool_name == 'request_tool_scope')
    assert first_scope.status == 'completed', (first_scope.error, first_scope.output)
    assert model.rounds == 5 and quote_fetches == ['AAA']
    rejected = variant in {'rejected_draft', 'rejected_document', 'truncated'}
    if rejected:
        reason = 'incomplete_html_document' if variant == 'truncated' else 'artifact_required_content_missing'
        draft, = [row for row in result['tool_results'] if row.output.get('reason') == reason]
        assert draft.output['executed'] is False and not (tmp_path / 'rejected.html').exists()
    assert sum(row.tool_name == 'inspect_retained_evidence' for row in result['tool_results']) == model.rounds - 2 - rejected, (
        [(row.tool_name, row.status, row.output.get('reason')) for row in result['tool_results']], deliveries)
    from nullion.runtime_persistence import load_runtime_store

    persisted = load_runtime_store(runtime.checkpoint_path)
    [run] = [row for row in persisted.list_recent_conversation_events("telegram:2222", limit=200)
             if row.get("event_type") == "conversation.cron_run" and row.get("cron_id") == job.id]
    views = [row for row in run["tool_results"] if row["tool_name"] == "inspect_retained_evidence"]
    assert len(views) == 3 - rejected
    size = views[0]["inspection_window_chars"]
    assert size > 0 and [v["inspection_new_chars"] for v in views] == [size] + [0] * (len(views) - 1)
    if conditional:
        assert model.conditional_reviews == 1
        assert result['cron_delivery_status'] == 'silent' and not result.get('artifacts') and not deliveries
        return
    assert model.conditional_reviews == 0 and result['response_fulfilled'] is False
    [delivered] = deliveries
    if variant == 'disk_full':
        assert 'bytes' not in delivered and '$47.25' in delivered['text']
        assert 'could not create the required report file' in delivered['text']
    else:
        report = delivered['bytes'].decode()
        assert Path(delivered['path']).suffix == '.html'
        assert all(value in report for value in ('Partial report', 'AAA', '$47.25'))
        assert 'BBB' not in report
        assert 'Partial report attached.' in delivered['caption'] and '$47.25' not in delivered['caption']
        assert result['execution_outcome']['report_content_status'] == 'partial'
        [producer] = [row for row in result['tool_results'] if row.tool_name == 'file_write' and row.status == 'completed']
        assert producer.output['structured_artifact_verified'] is True


@pytest.mark.parametrize('writer_failed', [False, True])
@pytest.mark.parametrize(('extensions', 'renderer_available', 'keep_html'), [
    (('.html',), True, False), (('.md',), True, False), (('.txt',), True, False),
    (('.pdf',), True, False), (('.pdf',), False, False),
    (('.html', '.md'), True, False), (('.html', '.md'), True, True), (('.pdf', '.md'), False, False),
], ids=['html', 'markdown', 'text', 'pdf', 'pdf-unavailable',
        'multi-recover', 'multi-keep-existing', 'multi-pdf-unavailable'])
def test_scheduled_missing_file_delivers_partial_report_without_exporting_state(
        tmp_path, monkeypatch, writer_failed, extensions, renderer_available, keep_html):
    from nullion import crons
    from nullion.artifacts import artifact_root_for_principal
    from nullion.read_delivery import ReadPresentation
    from nullion.tools import (ToolRegistry, ToolResult, ToolRiskLevel, ToolSideEffectClass, ToolSpec,
                              _build_file_write_handler)

    runtime = setup_runtime(tmp_path, monkeypatch)
    if not renderer_available:
        def renderer_unavailable(*args, **kwargs):
            raise RuntimeError('Fixture print renderer unavailable')

        monkeypatch.setattr('nullion.tools._save_html_pdf_with_chromium', renderer_unavailable)
    monkeypatch.setenv('NULLION_CODE_MODE', 'on')
    deliveries, send = telegram_boundary(monkeypatch)
    registry = ToolRegistry(filesystem_allowed_roots=(tmp_path,))
    home = artifact_root_for_principal('telegram:2222')
    state_file = home / 'metrics-history.json'
    original_report = home / 'observed-summary.html'
    original_html = '<!doctype html><html><body>確認した件数は 47。確認済みの資料。</body></html>'
    reads = []

    def read(invocation):
        reads.append(invocation.invocation_id)
        return ToolResult(invocation.invocation_id, invocation.tool_name, 'completed', {'count': 47})

    registry.register(ToolSpec('source_read', 'Read the observed count', ToolRiskLevel.LOW,
        ToolSideEffectClass.READ, False, 5,
        read_presentation=lambda row: ReadPresentation(f"確認した件数は {row.output['count']}。")), read)
    registry.register(ToolSpec('file_write', 'Write supported files', ToolRiskLevel.LOW,
        ToolSideEffectClass.WRITE, False, 5, produced_artifact_extensions=(('.json', '.html') if keep_html else ('.json',))
        if writer_failed else ('.json', *extensions),
        code_mode_keep_native=True), _build_file_write_handler(allowed_roots=(tmp_path,)))
    formats = ' と '.join(extensions)
    job = crons.add_cron('レポート', '* * * * *', f'件数を確認し {formats} レポートを添付。', enabled=False,
        delivery_channel='telegram', delivery_target='2222', artifact_delivery_options={
            'artifact_deliverables': [{'role': 'file', 'extension': extension} for extension in extensions],
        })

    class Client:
        rounds = 0

        def create(self, **kwargs):
            if response := workflow_provider_reply(kwargs, completion=True):
                return response
            self.rounds += 1
            if self.rounds == 1:
                return tool_response('request_tool_scope', {'capabilities': ['local_files'],
                    'tool_names': ['source_read', 'file_write'], 'required_outcomes': [
                        {'id': 'count', 'kind': 'fact', 'description': '確認した件数'},
                        *({'id': f'report_{extension[1:]}', 'kind': 'artifact', 'description': f'{extension} レポート'}
                          for extension in extensions),
                    ]})
            if self.rounds == 2:
                return tool_response('code_mode', {'tool_names': ['source_read'],
                    'code': "result = call_tool('source_read', {})\nresult['output']['count']"})
            if self.rounds == 3:
                return tool_response('file_write', {'path': str(state_file), 'content': '{"count": 47}'})
            if self.rounds == 4 and keep_html:
                return tool_response('file_write', {'path': str(original_report), 'content': original_html})
            if not writer_failed and 4 <= self.rounds <= 8:
                return text_response('確認した件数は 47。')
            if writer_failed and (4 + keep_html <= self.rounds <= 6 + keep_html):
                response = tool_response('code_mode', {'tool_names': [], 'code': '1 / 0'})
                response['content'][0]['id'] += str(self.rounds)
                return response
            pytest.fail('Partial source projection should not spend another model call')

    result = run_scheduled(job, Client(), runtime, registry, send)
    assert len(reads) == 1
    assert state_file.read_text() == '{"count": 47}'
    assert any(row.output.get('reason') == 'code_mode_python_recovery_exhausted'
               for row in result['tool_results'] if row.tool_name == 'code_mode') is writer_failed
    stages = [event.payload for event in runtime.store.list_events()
              if event.event_type == 'cron.delivery.agent_preflight']
    expected = set(extensions) - ({'.pdf'} if not renderer_available else set())
    if not expected:
        assert not result['artifacts'] and result['response_fulfilled'] is False
        [delivery] = deliveries
        assert '確認した件数は 47。' in delivery['text']
        assert 'metrics-history.json' not in delivery['text']
        assert not any(stage.get('stage') == 'partial_pdf_prepared' for stage in stages)
        return
    generated = expected - ({'.html'} if keep_html else set())
    prepared = {stage['stage']: stage for stage in stages if stage.get('stage') in {
        f'partial_{extension[1:]}_prepared' for extension in generated}}
    done = next(stage for stage in stages if stage.get('stage') == 'single_agent_done')
    for extension in generated:
        stage = prepared[f'partial_{extension[1:]}_prepared']
        assert stage['reason'] == ('code_mode_python_recovery_exhausted' if writer_failed else f'required_{extension[1:]}')
        assert stage['elapsed_ms'] <= done['elapsed_ms']
    assert done['artifacts'] == len(expected), {
        'files': [Path(path).name for path in result.get('artifacts', ())],
        'receipts': [(row.tool_name, Path(row.output['artifact_path']).name if row.output.get('artifact_path') else None,
                      row.output.get('artifact_delivery_manifest', {}).get('review_status'),
                      row.output.get('artifact_delivery_manifest', {}).get('failure_message'),
                      [Path(path).name for path in row.output.get('artifact_delivery_manifest', {}).get('selected_paths', ())])
                     for row in result['tool_results']
                     if row.output.get('artifact_path') or row.output.get('artifact_delivery_manifest')],
    }
    assert result['response_fulfilled'] is False
    assert result['artifact_delivery_satisfied'] is (expected == set(extensions))
    assert result['execution_outcome']['status'] == 'partially_succeeded', result['execution_outcome']
    uploads = {Path(upload['path']).suffix: upload for upload in deliveries if 'path' in upload}
    artifacts = {Path(path).suffix: path for path in result['artifacts']}
    assert uploads.keys() == artifacts.keys() == expected
    from nullion.report_completion import partial_report_receipt

    assert partial_report_receipt(job.task, result['cron_report_content_receipt'], result['artifacts'])
    if keep_html:
        from nullion.artifact_lifecycle import artifact_candidate_versions

        [producer] = [row for row in result['tool_results'] if row.output.get('artifact_path') == str(original_report)]
        original_version = producer.output.get('artifact_producer_receipt_id', producer.invocation_id)
        assert artifact_candidate_versions(result['tool_results'])[str(original_report)] == original_version
    for extension, upload in uploads.items():
        assert upload['bytes'] == Path(artifacts[extension]).read_bytes()
        if extension == '.pdf':
            from nullion.tools import _extract_pdf_text

            report, page_count, _ = _extract_pdf_text(upload['bytes'])
            assert page_count >= 1
        else:
            report = upload['bytes'].decode()
        compact_report = ''.join(report.split())
        assert '確認した件数は47。' in compact_report
        if keep_html and extension == '.html':
            assert Path(artifacts[extension]) == original_report
            assert original_report.read_text() == report
            assert '確認済みの資料。' in report and 'Partial report' not in report
        else:
            assert 'Partialreport' in compact_report
        assert 'metrics-history.json' not in report
    captions = ' '.join(str(upload.get('caption') or '') for upload in uploads.values())
    assert 'metrics-history.json' not in captions
    if expected != set(extensions):
        assert 'some required files are still missing' in captions.lower()
    elif writer_failed:
        assert 'This is a partial report.' in captions and '確認した件数は 47。' in captions
    else:
        assert 'Partial report attached.' in captions


@pytest.mark.parametrize('task', ['観測値を確認して HTML レポートを添付。', 'Confirma los valores y adjunta un informe HTML.'])
def test_scheduled_report_reuses_unchanged_file_receipts_on_next_model_round(tmp_path, monkeypatch, task):
    from time import monotonic
    from nullion import crons
    from nullion.artifacts import artifact_root_for_principal
    from nullion.tools import (ToolRegistry, ToolRiskLevel, ToolSideEffectClass, ToolSpec,
                              _build_file_read_handler, _build_file_write_handler)

    runtime = setup_runtime(tmp_path, monkeypatch)
    deliveries, send = telegram_boundary(monkeypatch)
    registry = ToolRegistry(filesystem_allowed_roots=(tmp_path,))
    registry.register(ToolSpec('file_read', 'Read report inputs', ToolRiskLevel.LOW,
        ToolSideEffectClass.READ, False, 5, capability_tags=('local_files',)),
        _build_file_read_handler(allowed_roots=(tmp_path,)))
    registry.register(ToolSpec('file_write', 'Write HTML report', ToolRiskLevel.LOW,
        ToolSideEffectClass.WRITE, False, 5, capability_tags=('local_files',),
        produced_artifact_extensions=('.html',)), _build_file_write_handler(allowed_roots=(tmp_path,)))
    inputs = [tmp_path / 'a.txt', tmp_path / 'b.txt']
    for path, text in zip(inputs, ['47', '83']):
        path.write_text(text)
    path = artifact_root_for_principal('telegram:2222') / 'report.html'
    body = '<html><body><h1>観測値</h1><p>47 / 83</p></body></html>'
    job = crons.add_cron('レポート', '* * * * *', task, enabled=False,
        delivery_channel='telegram', delivery_target='2222', artifact_delivery_options={
            'artifact_deliverables': [{'role': 'file', 'extension': '.html'}],
        })

    class Client:
        rounds = 0
        before_reuse = None
        reuse_latency = None

        def create(self, **kwargs):
            if response := workflow_provider_reply(kwargs, completion=True):
                return response
            self.rounds += 1
            if self.rounds == 1:
                return tool_response('request_tool_scope', {'capabilities': ['local_files'],
                    'tool_names': ['file_read', 'file_write'], 'artifact_deliverables': [
                        {'role': 'file', 'extension': '.html'}]})
            if self.rounds in (2, 3):
                if self.rounds == 3:
                    self.before_reuse = monotonic()
                response = {'content': [], 'stop_reason': 'tool_use'}
                for index, source in enumerate(inputs):
                    block = tool_response('file_read', {'path': str(source)})['content'][0]
                    response['content'].append({**block, 'id': f'read-{self.rounds}-{index}'})
                return response
            if self.rounds == 4:
                self.reuse_latency = monotonic() - self.before_reuse
                assert 'whose complete text was already observed in this run' in str(kwargs['messages'])
                return tool_response('file_write', {'path': str(path), 'content': body})
            return text_response(f'観測値 47 / 83。\nMEDIA:{path}')

    model = Client()
    result = run_scheduled(job, model, runtime, registry, send)
    assert result['execution_outcome']['status'] == 'succeeded', result['execution_outcome']
    assert model.reuse_latency is not None and model.reuse_latency < 5
    assert sum(r.tool_name == 'file_read' for r in result['tool_results']) == 4
    assert sum(r.tool_name == 'file_write' for r in result['tool_results']) == 1
    delivered, = [row['bytes'] for row in deliveries if 'path' in row]
    assert delivered == path.read_bytes() and b'47 / 83' in delivered


@pytest.mark.parametrize("halt", [False, True])
def test_scheduled_recovered_mail_read_preserves_deadline_report(tmp_path, monkeypatch, halt):
    """A prior rejected batch and a later search must not become a fabricated thread."""
    from nullion import crons, tools
    from nullion.policy import BoundaryKind, GLOBAL_PERMISSION_PRINCIPAL, BoundaryPolicyRule, PolicyMode

    runtime = setup_runtime(tmp_path, monkeypatch)
    monkeypatch.setenv('NULLION_CODE_MODE', 'on')
    for kind in (BoundaryKind.OUTBOUND_NETWORK, BoundaryKind.ACCOUNT_ACCESS):
        runtime.store.add_boundary_policy_rule(BoundaryPolicyRule(
            rule_id='mail-fixture-' + kind.value, principal_id=GLOBAL_PERMISSION_PRINCIPAL,
            kind=kind, mode=PolicyMode.ALLOW, selector='*', created_by='fixture', created_at=datetime.now(UTC)))
    runtime.checkpoint(force=True)
    registry = tools.ToolRegistry()
    tools.register_calendar_plugin(registry, calendar_lister=lambda start, end, limit: [])
    tools.register_connector_plugin(registry)
    key = '9bf5c72109a44e92'
    endpoint = 'https://fixture.invalid/messages'
    reads = []

    def fetch(invocation, *, url, **kwargs):
        if url == endpoint:
            return {'messages': [{'id': key}]}
        reads.append(invocation.arguments['id'])
        return {'id': key, 'payload': {'mimeType': 'text/plain', 'body': {'data': 'RHVlIEFwcmlsIDku'},
            'headers': [{'name': 'Subject', 'value': 'Invoice'}]}}

    monkeypatch.setenv('NULLION_EMAIL_SEARCH_DETAIL_FETCH_LIMIT', '0')
    monkeypatch.setattr(tools, '_default_email_connector_provider_id', lambda *a: 'fixture')
    monkeypatch.setattr(tools, '_connector_connection_for_invocation', lambda *a: SimpleNamespace())
    monkeypatch.setattr(tools, '_connector_request_headers', lambda *a: {})
    monkeypatch.setattr(tools, '_connector_allowed_base_urls', lambda *a: ())
    monkeypatch.setattr(tools, '_email_messages_endpoint_for_provider', lambda *a: endpoint)
    monkeypatch.setattr(tools, '_connector_json_request', fetch)
    deliveries, send = telegram_boundary(monkeypatch)
    job = crons.add_cron('Échéances', '* * * * *', 'Vérifie les échéances et le calendrier.',
                         enabled=False, delivery_channel='telegram', delivery_target='2222')
    finding = 'La facture est due le 9 avril.'
    names = ['email_search', 'calendar_list', 'email_read']

    class Client:
        steps = 0

        def create(self, **kwargs):
            if protocol := workflow_provider_reply(kwargs, completion=True):
                return protocol
            self.steps += 1
            if self.steps == 1:
                return tool_response('request_tool_scope', {
                    'capabilities': ['connector'], 'tool_names': names, 'required_tool_names': names,
                    'source_user_requested': True, 'connector_app_ids': ['google-mail', 'google-calendar'],
                    'source_evidence': job.task, 'research_effort': 'standard',
                    'research_questions': [job.task]})
            if self.steps == 2 or (halt and self.steps == 3):
                prefix = (
                    "rows = call_tool('email_search', {'query':'fixture'})['output']['results']\n"
                    "call_tool('calendar_list', {'start':'2028-04-09T00:00:00Z','end':'2028-04-10T00:00:00Z'})\n"
                    "mid = rows[0]['id']\n")
                invalid = "call_tool('email_read', {'ids':[mid,mid],'independent_messages':True}"
                corrected = (
                    "read = call_tool('email_read', {'ids':[mid],'independent_messages':True})\n"
                    "call_tool('email_search', {'query':'other'})\n"
                    "read['output']['messages'][0]['output']['message']['body']")
                code = prefix + invalid + ", on_error='return')\n" + corrected
                if halt:
                    code = prefix + invalid + ")" if self.steps == 2 else corrected
                response = tool_response('code_mode', {'tool_names': names, 'code': code})
                response['content'][0]['id'] += str(self.steps)
                return response
            return text_response(finding)

    result = run_scheduled(job, Client(), runtime, registry, send)
    attempts = [r for r in result['tool_results'] if r.tool_name == 'email_read']
    assert [r.status for r in attempts] == ['failed', 'completed']
    assert reads == [key] and result['cron_delivery_status'] == 'sent'
    assert len(deliveries) == 1 and finding in deliveries[0]['text']
    assert 'matching email thread' not in deliveries[0]['text']
    _assert_scheduled_read_recovered(result, attempts, stopped=int(halt))


def test_scheduled_mail_group_larger_than_the_reads_left_is_partly_read(tmp_path, monkeypatch):
    """Three searches leave nine reads. Ten selected messages must not all be refused."""
    # Focused research allows twelve lookups at most when the setting is explicit.
    monkeypatch.setenv('NULLION_RESEARCH_TOOL_CALLS', '48')
    from nullion import crons, tools
    from nullion.policy import BoundaryKind, GLOBAL_PERMISSION_PRINCIPAL, BoundaryPolicyRule, PolicyMode

    runtime = setup_runtime(tmp_path, monkeypatch)
    for kind in (BoundaryKind.OUTBOUND_NETWORK, BoundaryKind.ACCOUNT_ACCESS):
        runtime.store.add_boundary_policy_rule(BoundaryPolicyRule(
            rule_id='mail-fixture-' + kind.value, principal_id=GLOBAL_PERMISSION_PRINCIPAL,
            kind=kind, mode=PolicyMode.ALLOW, selector='*', created_by='fixture', created_at=datetime.now(UTC)))
    runtime.checkpoint(force=True)
    registry = tools.ToolRegistry()
    tools.register_connector_plugin(registry)
    ids = [f'9bf5c72109a44e{i:02d}' for i in range(10)]
    endpoint = 'https://fixture.invalid/messages'
    reads = []

    def fetch(invocation, *, url, **kwargs):
        if url == endpoint:
            return {'messages': [{'id': key} for key in ids]}
        reads.append(invocation.arguments['id'])
        return {'id': reads[-1], 'payload': {'mimeType': 'text/plain', 'body': {'data': 'RHVlIEFwcmlsIDku'},
            'headers': [{'name': 'Subject', 'value': 'Invoice'}]}}

    monkeypatch.setenv('NULLION_EMAIL_SEARCH_DETAIL_FETCH_LIMIT', '0')
    monkeypatch.setattr(tools, '_default_email_connector_provider_id', lambda *a: 'fixture')
    monkeypatch.setattr(tools, '_connector_connection_for_invocation', lambda *a: SimpleNamespace())
    monkeypatch.setattr(tools, '_connector_request_headers', lambda *a: {})
    monkeypatch.setattr(tools, '_connector_allowed_base_urls', lambda *a: ())
    monkeypatch.setattr(tools, '_email_messages_endpoint_for_provider', lambda *a: endpoint)
    monkeypatch.setattr(tools, '_connector_json_request', fetch)
    deliveries, send = telegram_boundary(monkeypatch)
    job = crons.add_cron('Échéances', '* * * * *', 'Vérifie les échéances.',
                         enabled=False, delivery_channel='telegram', delivery_target='2222')
    finding = 'Une facture est due le 9 avril. Un message n’a pas été ouvert.'
    names = ['email_search', 'email_read']
    seen = []

    class Client:
        steps = 0

        def create(self, **kwargs):
            if protocol := workflow_provider_reply(kwargs, completion=True):
                return protocol
            self.steps += 1
            if self.steps == 1:
                return tool_response('request_tool_scope', {
                    'capabilities': ['connector'], 'tool_names': names, 'required_tool_names': names,
                    'source_user_requested': True, 'connector_app_ids': ['google-mail'],
                    'source_evidence': job.task, 'research_effort': 'focused', 'research_questions': [job.task]})
            if self.steps == 2:
                response = {'stop_reason': 'tool_use', 'content': [
                    {'type': 'tool_use', 'id': f'search-{i}', 'name': 'email_search', 'input': {'query': f'q{i}'}}
                    for i in range(3)]}
                response['content'].append({'type': 'tool_use', 'id': 'group', 'name': 'email_read',
                                            'input': {'ids': ids, 'independent_messages': True}})
                return response
            seen.append(json.dumps(kwargs.get('messages'), ensure_ascii=False, default=str))
            return text_response(finding)

    result = run_scheduled(job, Client(), runtime, registry, send)
    group, = [row for row in result['tool_results'] if row.tool_name == 'email_read']
    print('E2E', group.status, group.output.get('completed_messages'), group.error, [d.get('text') for d in deliveries])
    assert sorted(reads) == ids[:9]
    assert group.output['completed_messages'] == 9 and group.output['not_opened'] == 1
    assert any('not_opened' in text for text in seen)
    assert len(deliveries) == 1 and finding in deliveries[0]['text']


def _assert_scheduled_read_recovered(result, attempts, *, stopped):
    from nullion.cron_scheduler_state import execution_result_label

    failed, corrected = attempts[:-1], attempts[-1]
    programs = [row for row in result['tool_results'] if row.output.get('reason') == 'code_mode_operation_stopped']
    assert len(programs) == stopped
    assert {row.output['stopped_native_operation_id'] for row in programs} == (
        {row.invocation_id for row in failed} if stopped else set())
    for row in [*failed, *programs]:
        assert row.recovered_by == (corrected.invocation_id,), (row.tool_name, row.recovered_by)
    assert result['execution_outcome']['status'] == 'succeeded', result['execution_outcome']
    assert execution_result_label(result) == 'ok'


def test_scheduled_report_recovers_distinct_argument_errors_and_delivers_once(tmp_path, monkeypatch):
    """A batch limit and a malformed row are different, unexecuted repairs."""
    from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
    from threading import Thread
    from nullion import crons
    from nullion.artifacts import artifact_root_for_principal
    from nullion.plugins.browser_plugin import register_browser_tools
    from nullion.plugins.browser_plugin.browser_reads import MAX_PAGE_READ_BATCH
    from nullion.policy import BoundaryKind, GLOBAL_PERMISSION_PRINCIPAL, BoundaryPolicyRule, PolicyMode

    runtime, registry, deliveries, send = _html_report_boundary(tmp_path, monkeypatch)
    monkeypatch.setenv('NULLION_CODE_MODE', 'on')
    monkeypatch.setenv('NULLION_BROWSER_BACKEND', 'playwright')
    monkeypatch.setenv('NULLION_BROWSER_HEADLESS', 'true')
    monkeypatch.setenv('NULLION_BROWSER_BLOCK_PRIVATE', 'false')
    register_browser_tools(registry)
    runtime.store.add_boundary_policy_rule(BoundaryPolicyRule(
        rule_id='fixture-public', principal_id=GLOBAL_PERMISSION_PRINCIPAL,
        kind=BoundaryKind.OUTBOUND_NETWORK, mode=PolicyMode.ALLOW, selector='*',
        created_by='fixture', created_at=datetime.now(UTC)))
    runtime.checkpoint(force=True)
    visits = []

    class Site(BaseHTTPRequestHandler):
        def do_GET(self):
            visits.append(self.path)
            self.send_response(200)
            self.send_header('Content-Type', 'text/html; charset=utf-8')
            self.end_headers()
            self.wfile.write('<main><p>料金 42 円</p></main>'.encode())

    server = ThreadingHTTPServer(('127.0.0.1', 0), Site)
    thread = Thread(target=server.serve_forever, daemon=True)
    thread.start()
    url = f'http://localhost:{server.server_port}/tarifs'
    job = crons.add_cron('料金の要約', '* * * * *', f'{url} の料金を確認し、自己完結型の HTML ファイルで送ってください。',
        enabled=False, delivery_channel='telegram', delivery_target='2222', artifact_delivery_options={
            'requires_attachment_delivery': True, 'required_artifact_extensions': ['.html'],
            'deliver_required_extensions_only': True, 'required_artifact_content_tokens': ['料金'],
            'html_image_mode': 'self_contained'})
    page = {'url': url, 'read_kind': 'text'}
    attempts = [[page] * (MAX_PAGE_READ_BATCH + 1),
                [dict(page, read_kind='invalid', unsupported=True)] * MAX_PAGE_READ_BATCH, [page]]
    dest = artifact_root_for_principal('telegram:2222') / 'tarifs.html'
    report = '<!doctype html><html lang="ja"><head><meta charset="utf-8"><title>料金</title></head><body><h1>料金</h1><p>料金 42 円</p></body></html>'

    class Client:
        phase = 0

        def create(self, **kwargs):
            if protocol := workflow_provider_reply(kwargs, completion=True):
                return protocol
            names = {tool['name'] for tool in kwargs.get('tools', [])}
            if not names:
                return text_response(json.dumps({'requirements_satisfied': True, 'html': ''}))
            self.phase += 1
            if self.phase == 1:
                return tool_response('request_tool_scope', {
                    'capabilities': ['web', 'local_files'], 'tool_names': ['file_write', 'browser_read_pages'],
                    'required_tool_names': ['browser_read_pages', 'file_write'], 'artifact_extensions': ['.html'],
                    'artifact_deliverables': [{'role': 'file', 'extension': '.html'}], 'research_effort': 'standard'})
            if 2 <= self.phase <= 4:
                args = {'pages': attempts[self.phase - 2], 'independent_pages': True}
                reply = tool_response('code_mode', {'tool_names': ['browser_read_pages'],
                    'code': f"call_tool('browser_read_pages', {args!r})"})
                reply['content'][0]['id'] += str(self.phase)
                return reply
            if self.phase == 5:
                assert '料金 42 円' in json.dumps(kwargs['messages'], ensure_ascii=False)
                return tool_response('file_write', {'path': str(dest), 'content': report})
            return text_response('料金は42円です。レポートを添付しました。')

    try:
        result = run_scheduled(job, Client(), runtime, registry, send)
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=3)
    reads = [r for r in result['tool_results'] if r.tool_name == 'browser_read_pages']
    assert [r.status for r in reads] == ['failed', 'failed', 'completed']
    assert [len(r.output['validation']) for r in reads[:2]] == [1, 2 * MAX_PAGE_READ_BATCH]
    assert all(r.output['executed'] is False for r in reads[:2])
    assert visits.count('/tarifs') == 1
    assert any('料金 42 円' in doc['text'] for doc in reads[-1].output['documents'])
    assert sum(r.tool_name == 'file_write' for r in result['tool_results']) == 1
    assert result['response_fulfilled'] is True and result['cron_delivery_status'] == 'sent'
    upload, = [row for row in deliveries if 'bytes' in row]
    assert upload['bytes'] == dest.read_bytes() and '料金 42 円'.encode() in upload['bytes']
    _assert_scheduled_read_recovered(result, reads, stopped=2)


@pytest.mark.parametrize('fulfilled', [True, False])
def test_a_job_that_corrected_its_own_program_is_not_partly_done(tmp_path, monkeypatch, fulfilled):
    from types import SimpleNamespace

    from nullion.cron_delivery import CronRunDeliveryCallbacks, run_cron_delivery_workflow
    from nullion.cron_scheduler_state import execution_result_label
    from nullion.tools import ToolResult

    monkeypatch.setenv('NULLION_HOME', str(tmp_path))
    read = {'invocation_id': 'w', 'tool_name': 'weather_forecast', 'operation_kind': 'read', 'status': 'completed'}
    steps = [ToolResult('w', 'weather_forecast', 'completed', {'provider': 'made-up'}),
             ToolResult('p1', 'code_mode', 'failed', {'reason': 'code_mode_python_error', 'operations': [read]}, 'KeyError'),
             ToolResult('p2', 'code_mode', 'completed', {'reason': 'code_mode_completed', 'operations': [], 'value': 12})]
    sent = []
    job = SimpleNamespace(id='wetter', name='天気', task='毎朝の天気', artifact_delivery_options={})
    result = run_cron_delivery_workflow(job, label='Scheduled task', callbacks=CronRunDeliveryCallbacks(
        effective_channel=lambda job: 'telegram', delivery_target=lambda job, channel: '22',
        run_agent_turn=lambda *args: {'text': '晴れ、12度。', 'response_fulfilled': fulfilled, 'tool_results': steps},
        record_event=lambda *args, **kw: None, block_reason=lambda *args: None,
        save_web_delivery=lambda *args: False, send_platform_delivery=lambda *args: sent.append(args[-1]) or True))
    assert len(sent) == 1
    assert (execution_result_label(result) == 'ok') is fulfilled
