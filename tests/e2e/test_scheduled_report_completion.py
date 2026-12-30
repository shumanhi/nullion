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
    assert query not in reply
    # The person reads which detail is open, never the private search. A report without its file names the file instead.
    assert reply.count('Endereço original da fonte') == (0 if missing_file else 1)
    assert (finding in reply and '✉️' in reply) is (writer == 'ready')
    assert ('report file' if missing_file else 'couldn’t confirm') in reply.lower()
    assert missing_file or 'checks remain incomplete' not in reply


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
        open_part = message['text'].split('Couldn’t confirm', 1)[1]
        assert prompt in open_part and '確認日を予定に追加。' in open_part and completed_action not in message['text']
        assert 'checks remain incomplete' not in message['text']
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
            assert prompt in message['text'].split('Couldn’t confirm', 1)[1]
            assert 'checks remain incomplete' not in message['text']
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






@pytest.mark.parametrize('person', ['admin', 'member'])
@pytest.mark.parametrize('prompt', ['値を調べて HTML で送って。', 'Busca los valores y envía el HTML.'])
def test_the_only_finished_report_is_sent_while_a_detail_stays_open(tmp_path, monkeypatch, prompt, person):
    import json as json_module

    from nullion import crons, users
    from nullion.artifacts import artifact_root_for_principal
    from nullion.cron_delivery import _responsive_html_with_delivery_guard
    from nullion.policy import BoundaryKind, GLOBAL_PERMISSION_PRINCIPAL, BoundaryPolicyRule, PolicyMode
    from nullion.tools import ToolRegistry, ToolSpec, ToolRiskLevel, ToolSideEffectClass, ToolResult, _build_file_write_handler

    runtime = setup_runtime(tmp_path, monkeypatch)
    monkeypatch.setenv('NULLION_WORKSPACE_STORAGE_ROOT', str(tmp_path / 'workspaces'))
    monkeypatch.setenv('NULLION_CODE_MODE', 'off')
    workspace = 'workspace_admin'
    if person == 'member':
        workspace = 'workspace_ana'
        people = tmp_path / 'people.json'
        people.write_text(json_module.dumps({'multi_user_enabled': True, 'users': [
            {'user_id': 'member_ana', 'display_name': 'Ana', 'role': 'member', 'workspace_id': workspace,
             'telegram_chat_id': '2222'}]}))
        monkeypatch.setattr(users, '_USERS_PATH', people)
    runtime.store.add_boundary_policy_rule(BoundaryPolicyRule(
        rule_id='report-file', principal_id=GLOBAL_PERMISSION_PRINCIPAL,
        kind=BoundaryKind.FILESYSTEM_ACCESS, mode=PolicyMode.ALLOW, selector='*',
        created_by='fixture', created_at=datetime.now(UTC)))
    root = artifact_root_for_principal('telegram:2222')
    root.mkdir(parents=True, exist_ok=True)
    assert workspace in str(root) or person == 'admin'
    path = root / 'report.html'
    html = _responsive_html_with_delivery_guard('<!doctype html><html><body><h1>Value</h1><p>37</p></body></html>')
    reads, writes, asked = [], [], []
    registry = ToolRegistry(filesystem_allowed_roots=(tmp_path,))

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
    deliveries, send = telegram_boundary(monkeypatch)
    job = crons.add_cron('Report', '* * * * *', prompt, enabled=False, workspace_id=workspace,
        delivery_channel='telegram', delivery_target='2222', artifact_delivery_options={
            'requires_attachment_delivery': True, 'required_artifact_extensions': ['.html'],
            'artifact_focus_min_source_results': 1})

    class Client:
        calls = 0
        value_proven = False

        def create(self, **kwargs):
            names = {tool['name'] for tool in kwargs.get('tools') or ()}
            if 'select_artifact_delivery' in names:
                asked.append(kwargs)
                return tool_response('select_artifact_delivery', {
                    'status': 'none_ready', 'selected_ids': [], 'required_html_variants': [], 'reason': 'One detail is open.'})
            if protocol := workflow_provider_reply(kwargs, completion=True):
                return protocol
            self.calls += 1
            assert self.calls < 12, 'The run never ended'
            if self.calls == 1:
                return tool_response('request_tool_scope', {
                    'research_effort': 'standard', 'capabilities': ['web', 'local_files'], 'tool_names': ['report_value', 'file_write'],
                    'required_tool_names': ['report_value', 'file_write'], 'artifact_extensions': ['.html'],
                    'required_outcomes': [{'id': 'open', 'description': 'Another value'}, {'id': 'value', 'description': 'Value'},
                                          {'id': 'file', 'kind': 'artifact', 'description': 'HTML report'}]})
            if not reads:
                return tool_response('report_value', {})
            if not self.value_proven:
                self.value_proven = True
                reply = tool_response('request_tool_scope', {'capabilities': [], 'outcome_updates': [
                    {'id': 'value', 'status': 'verified', 'evidence': [
                        {'invocation_id': reads[0], 'json_pointer': '/value', 'value': 37}]}]})
                reply['content'][0]['id'] += '-value'
                return reply
            if not writes:
                return tool_response('file_write', {'path': str(path), 'content': html})
            if 'request_tool_scope' in names:
                reply = tool_response('request_tool_scope', {'capabilities': [], 'outcome_updates': [
                    {'id': 'file', 'status': 'verified', 'evidence': [
                        {'invocation_id': writes[0], 'json_pointer': '/artifact_path', 'value': str(path)}]}]})
                reply['content'][0]['id'] += f'-{self.calls}'
                return reply
            return text_response('Value 37.')

    result = run_scheduled(job, Client(), runtime, registry, send)
    assert [item['bytes'] for item in deliveries if 'bytes' in item] == [html.encode()], (result.get('text'), len(asked))
    assert not asked, 'The only finished file was put up for discussion'
    assert any('Partial report attached' in (item.get('caption') or '') for item in deliveries), deliveries
    assert result['response_fulfilled'] is False and len(writes) == 1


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
    from nullion.saved_history import saved_events

    store = load_runtime_store(runtime.checkpoint_path)
    recorded = [event.event_type for kind in ("cron.delivery.silent", "cron.delivery.sent")
                for event in saved_events(store, kind) if event.payload.get("cron_id") == job.id]
    if verified_match:
        assert result["response_fulfilled"] is False
        assert result["reason"] == "cron_verified_alert_text_missing"
        assert "A match was verified" in str(deliveries)
    elif answer == "\u200b":
        assert result["cron_delivery_status"] == "silent"
        assert recorded == ["cron.delivery.silent"]
        assert deliveries == []
    else:
        assert result["cron_delivery_status"] == "sent"
        assert recorded == ["cron.delivery.sent"]
        assert answer in str(deliveries)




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
        if result.output.get('absent_files'):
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
                evidence_key = 'absent_files' if histories[-1] is None else 'content'
                pointer, value = '/' + evidence_key, read.output[evidence_key]
                if histories[-1] is None:
                    pointer, value = pointer + '/0', value[0]
                response = tool_response('request_tool_scope', {'capabilities': [], 'outcome_updates': [
                    {'id': 'baseline', 'status': 'verified', 'evidence': [{
                        'invocation_id': read.invocation_id, 'json_pointer': pointer, 'value': value}]},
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
