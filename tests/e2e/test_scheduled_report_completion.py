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


def telegram_boundary(monkeypatch):
    from nullion import telegram_app
    deliveries = []
    class Bot:
        def __init__(self, token): pass
        async def __aenter__(self): return self
        async def __aexit__(self, *args): pass
        async def send_message(self, chat_id, text, **kwargs):
            deliveries.append({'text': text, 'chat_id': chat_id})
            return SimpleNamespace(message_id=len(deliveries))
        async def send_document(self, chat_id, document, caption=None, **kwargs):
            deliveries.append({'bytes': document.read(), 'path': document.name, 'caption': caption, 'chat_id': chat_id})
            return SimpleNamespace(message_id=len(deliveries))
    import telegram as telegram_sdk
    monkeypatch.setattr(telegram_sdk, 'Bot', Bot)
    def send(job, channel, target, text, *, exact_artifact_paths=None):
        assert channel == 'telegram'
        if exact_artifact_paths is not None:
            from nullion.telegram_entrypoint import _send_operator_telegram_delivery
            return asyncio.run(_send_operator_telegram_delivery('synthetic-token', target, text,
                principal_id='telegram:'+target, exact_artifact_paths=exact_artifact_paths))
        return asyncio.run(telegram_app._send_operator_telegram_message('synthetic-token', target, text,
                           principal_id='telegram:'+target))
    return deliveries, send


def test_scheduled_doctor_notice_reaches_telegram_with_task_name(tmp_path, monkeypatch):
    from nullion.agent_orchestrator import _notify_long_running_tool_loop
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
    'changed_at_send', 'changed_alert_at_send'])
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
    path = root / 'deadlines.csv'
    verified_bytes = b'deadline\n2028-04-09\n'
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
    if mode in {'matches_only', 'changed_alert_at_send'}:
        job.artifact_delivery_options['alert_delivery_mode'] = 'verified_matches_only'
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
    if mode == 'changed_alert_at_send':
        producer.update(text='Verified deadline on April 9.', response_fulfilled=True,
            cron_alert_delivery_decision='send', response_presentation={'scheduled_report_files_verified': True})

    result = run_cron_delivery_workflow(job, label='Scheduled task', callbacks=CronRunDeliveryCallbacks(
        effective_channel=lambda job: job.delivery_channel, delivery_target=lambda job, channel: job.delivery_target,
        run_agent_turn=lambda *args, **kwargs: producer, record_event=lambda *args, **kwargs: None,
        block_reason=cron_delivery_block_reason, save_web_delivery=lambda *args: None, send_platform_delivery=send))

    if mode in {'matches_only', 'changed_alert_at_send'}:
        assert not deliveries and result['cron_delivery_status'] == 'silent'
        assert result['execution_outcome']['status'] == 'failed'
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


def run_scheduled(job, client, runtime, registry, send, *, agent_conversation_id=None, record_chat_turn=None):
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
    ), agent_conversation_id=agent_conversation_id)


@pytest.mark.parametrize(("different", "caption_names_both", "saved_role"), [
    (False, False, True), (False, True, False), (True, True, False),
])
def test_scheduled_html_copies_yield_one_verified_telegram_attachment(tmp_path, monkeypatch,
                                                                    different, caption_names_both, saved_role):
    from nullion import crons
    from nullion.artifacts import artifact_root_for_principal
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
    assert uploads[0]["bytes"] == Path(uploads[0]["path"]).read_bytes()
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


@pytest.mark.parametrize("terminal_timeout", [False, True])
def test_failed_web_cron_notice_withholds_completed_artifact(tmp_path, monkeypatch, terminal_timeout):
    from fastapi.testclient import TestClient
    from cron_scheduler_helpers import finish_scheduler
    from nullion import config, cron_delivery, crons, web_app
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.artifacts import artifact_root_for_principal
    from nullion.config import NullionSettings
    from nullion.tools import ToolRegistry, ToolResult

    runtime = setup_runtime(tmp_path, monkeypatch)
    conversation_id = "web:operator"
    root = artifact_root_for_principal(conversation_id)
    root.mkdir(parents=True, exist_ok=True)
    artifact = root / "withheld-report.html"
    artifact.write_text("<!doctype html><html><body>Unreviewed draft data</body></html>", encoding="utf-8")

    def incomplete_producer(*args, **kwargs):
        return {
            "text": "生成中のレポート",
            "response_fulfilled": False,
            "artifacts": [str(artifact)],
            "tool_results": [ToolResult("draft-write", "file_write", "completed",
                                        {"artifact_path": str(artifact)})],
            **({"cron_run_failed": True, "reason": "cron_run_model_timeout"} if terminal_timeout else {}),
        }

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
            "task": "確認済みのレポートを表示してください。", "enabled": True,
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
        assert ("timed out" if terminal_timeout else "report") in notices[0]["text"].lower(), notices
        assert not notices[0].get("artifacts")
        assert str(artifact) not in json.dumps(notices[0])
        assert "Unreviewed draft data" not in notices[0]["text"]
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
def test_scheduled_file_report_keeps_research_tools_until_sources_are_complete(tmp_path, monkeypatch, instructions, sourced_report_model_reply):
    from nullion import crons
    from nullion.artifacts import artifact_root_for_principal
    from nullion.policy import BoundaryKind, GLOBAL_PERMISSION_PRINCIPAL, BoundaryPolicyRule, PolicyMode
    from nullion.tools import (ToolRegistry, ToolSpec, ToolRiskLevel, ToolSideEffectClass,
                              register_market_quote_tool, register_web_fetch_tool, _build_file_write_handler)
    runtime = setup_runtime(tmp_path, monkeypatch)
    for kind in (BoundaryKind.OUTBOUND_NETWORK, BoundaryKind.FILESYSTEM_ACCESS):
        runtime.store.add_boundary_policy_rule(BoundaryPolicyRule(
            rule_id='source-fixture-'+kind.value, principal_id=GLOBAL_PERMISSION_PRINCIPAL,
            kind=kind, mode=PolicyMode.ALLOW, selector='*', created_by='fixture-user', created_at=datetime.now(UTC)))
    runtime.checkpoint(force=True)
    deliveries, send = telegram_boundary(monkeypatch)
    registry = ToolRegistry(filesystem_allowed_roots=(tmp_path,))
    register_market_quote_tool(registry, quote_fetcher=lambda symbol, timeout: {'symbol': symbol, 'price': 20})
    reads = []
    def fetch(url, timeout):
        reads.append(url)
        return {'url': url, 'title': '新製品', 'text': 'AAA announced a new product on 2028-04-02.', 'status_code': 200}
    register_web_fetch_tool(registry, fetch)
    registry.register(ToolSpec(name='file_write', description='Write report bytes', risk_level=ToolRiskLevel.MEDIUM,
        side_effect_class=ToolSideEffectClass.WRITE, requires_approval=False, timeout_seconds=20),
        _build_file_write_handler(allowed_roots=(tmp_path,)))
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
                producer_tool='file_write', expected_tokens=['AAA 20', 'new product announced 2028-04-02'])
            if review is not None:
                return review
            names = {tool['name'] for tool in kwargs.get('tools', [])}
            if not names:
                payload = json.loads(kwargs['messages'][0]['content'][0]['text'])
                assert payload['existing_html'] == html
                return text_response(json.dumps({'requirements_satisfied': True, 'html': ''}))
            self.calls += 1
            if self.calls == 1:
                return tool_response('market_quote', {'symbols': ['AAA']})
            if self.calls == 2:
                if 'web_fetch' not in names:
                    time.sleep(0.25)
                    raise TimeoutError('Forced file production before the news source could be read')
                return tool_response('web_fetch', {'url': 'https://example.org/news/aaa'})
            if self.calls == 3:
                if kwargs.get('timeout', 0) < 120:
                    raise TimeoutError('The report needs its file-generation budget while research tools remain visible')
                assert reads == ['https://example.org/news/aaa']
                assert 'new product' in json.dumps(kwargs['messages'])
                return tool_response('file_write', {'path': str(path), 'content': html})
            return text_response('Report attached.\nMEDIA:'+str(path))
    elapsed = []
    for _ in range(3):
        reads.clear()
        client = Client()
        delivery_start = len(deliveries)
        started = time.monotonic()
        result = run_scheduled(job, client, runtime, registry, send)
        elapsed.append(time.monotonic()-started)
        assert reads == ['https://example.org/news/aaa']
        assert result['artifact_delivery_satisfied'] is True, result
        assert result['execution_outcome']['execution_succeeded'] is True, result
        assert client.calls <= 4
        sent = deliveries[delivery_start:]
        assert len(sent) == 1, [{key: value for key, value in item.items() if key != 'bytes'} for item in sent]
    assert len(deliveries) == 3 and all(item['bytes'] == path.read_bytes() for item in deliveries)
    assert all(b'AAA 20: new product announced 2028-04-02.' in item['bytes'] for item in deliveries)
    assert sum(elapsed)/len(elapsed) < 2.5 and max(elapsed) < 3.5, elapsed
    assert 'AAA 20: new product announced 2028-04-02.' in path.read_text()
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
    assert all(item['bytes'] == Path(item['path']).read_bytes() for item in deliveries)
    assert all(b'<body>AAA 20</body>' in item['bytes'] for item in deliveries)
    if review_failure == 'model-response':
        assert 'report attached' in deliveries[0]['caption'].lower()
        assert 'model request failed' not in deliveries[0]['caption']
    assert sum(elapsed)/len(elapsed) < 2.5 and max(elapsed) < 3.5, elapsed
    assert any(event.event_type == 'tool.invocation.completed' and event.payload.get('tool_name') == 'file_write'
               for event in runtime.store.list_events())


def test_written_cron_report_survives_a_failed_model_response(tmp_path, monkeypatch):
    test_completed_report_delivers_without_extra_model_review(tmp_path, monkeypatch, '価格と時刻を表示', 'model-response')


@pytest.mark.parametrize('recover', [True, False, None, 'inspection-timeout'])
def test_scheduled_email_report_empty_repair_delivers_correct_result_and_persists_status(tmp_path, monkeypatch, recover):
    from nullion import cron_delivery, crons
    from nullion.tools import ToolRegistry, register_email_plugin
    runtime = setup_runtime(tmp_path, monkeypatch)
    clock = [time.monotonic()]
    if recover == 'inspection-timeout':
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
        reasoning_effort = 'high' if recover == 'inspection-timeout' else None
        def create(self, **kwargs):
            protocol_reply = workflow_provider_reply(kwargs, completion=True)
            if protocol_reply is not None: return protocol_reply
            if not kwargs.get('tools'):
                # Only report synthesis may run here; no writes or source rereads.
                self.repair_calls += 1
                if recover == 'inspection-timeout':
                    assert kwargs['timeout'] == 60
                    if self.repair_calls == 1:
                        clock[0] += 6
                        return text_response(json.dumps({'disposition': 'inspect_evidence',
                            'evidence_requests': [{'invocation_id': 'e0', 'json_pointer': '', 'offset': 0, 'length': 500}]}))
                    assert 'Additional retained evidence' in kwargs['messages'][0]['content'][0]['text']
                    if self.repair_calls == 2:
                        clock[0] += kwargs['timeout']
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
    if recover == 'inspection-timeout':
        trace = [e.payload for e in runtime.store.list_events() if e.event_type == 'cron.delivery.agent_preflight']
        assert sum(row.get('stage') == 'final_repair_evidence_inspected' for row in trace) == 1
        errors = [row for row in trace if row.get('stage') == 'final_repair_error']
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
    registry = ToolRegistry()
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
                return tool_response('request_tool_scope', {
                    'capabilities': ['email', 'calendar'], 'tool_names': ['email_search', 'calendar_list'],
                    'required_tool_names': [name]})
            if self.steps == 2:
                body = (f"first = call_tool({name!r}, {inputs!r})\n"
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


@pytest.mark.parametrize('mode,prompt', [
    ('partial', '確認できた予定と日付を報告。'),
    ('structured', 'Informe o preço confirmado.'),
    ('failed', 'Informa de los plazos verificados.'),
])
def test_scheduled_execution_loss_reports_only_retained_findings(tmp_path, monkeypatch, mode, prompt):
    from nullion import crons
    from nullion.policy import BoundaryKind, GLOBAL_PERMISSION_PRINCIPAL, BoundaryPolicyRule, PolicyMode
    from nullion.tools import ToolRegistry, register_market_quote_tool, register_web_fetch_tool
    from cron_scheduler_helpers import finish_scheduler

    runtime = setup_runtime(tmp_path, monkeypatch)
    monkeypatch.setenv('NULLION_CODE_MODE', 'on')
    runtime.store.add_boundary_policy_rule(BoundaryPolicyRule(
        rule_id='crash-source', principal_id=GLOBAL_PERMISSION_PRINCIPAL,
        kind=BoundaryKind.OUTBOUND_NETWORK, mode=PolicyMode.ALLOW, selector='*',
        created_by='fixture', created_at=datetime.now(UTC)))
    runtime.checkpoint(force=True)
    reads = []
    registry = ToolRegistry()
    captured = 'AAA was quoted at 37.' if mode == 'structured' else 'The renewal deadline is 2028-04-09.'
    source, capability, inputs, read_key = (
        ('market_quote', 'market_data', {'symbols': ['AAA']}, 'AAA') if mode == 'structured'
        else ('web_fetch', 'web', {'url': 'https://example.test/renewal'}, 'https://example.test/renewal')
    )

    def fetch(url, timeout):
        reads.append(url)
        return {'url': url, 'text': captured, 'status_code': 200}

    def quote(symbol, timeout):
        reads.append(symbol)
        return {'symbol': symbol, 'price': 37, 'change_percent': 2}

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
                assert mode != 'failed'
                evidence = kwargs['messages'][0]['content'][0]['text']
                assert ('37' if mode == 'structured' else captured) in evidence
                return text_response(json.dumps({'requirements_satisfied': False, 'source_state': 'available',
                    'evidence_refs': ['e0'], 'report': captured}))
            self.execution_calls += 1
            if self.execution_calls == 1:
                return tool_response('request_tool_scope', {'capabilities': [capability],
                    'tool_names': [source], 'required_tool_names': [source],
                    'required_outcomes': [{'id': 'coverage', 'description': prompt}]})
            assert self.execution_calls == 2
            prefix = f"call_tool({source!r}, {inputs!r})\n" if mode != 'failed' else ''
            return tool_response('code_mode', {'tool_names': [source], 'code': prefix + "huge='x'*100_000_000"})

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
    assert client.execution_calls == 2 and result['response_fulfilled'] is False
    assert any(row.tool_name == 'code_mode' and row.output.get('reason') == 'code_mode_resource_limit'
               for row in result['tool_results'])
    message, = deliveries
    assert result['cron_delivery_status'] == 'sent'
    if mode != 'failed':
        assert reads == [read_key] and client.writer_calls == 1
        assert captured in message['text'] and 'unconfirmed' in message['text']
        assert result['execution_outcome']['status'] == 'partially_succeeded'
        assert crons.get_cron(job.id).last_result == 'partial_success'
    else:
        assert not reads and client.writer_calls == 0
        assert captured not in message['text'] and result['cron_failure_notice_sent'] is True
        assert result['execution_outcome']['status'] == 'failed'
        assert crons.get_cron(job.id).last_result.startswith('error:')


@pytest.mark.parametrize('mode,prompt', [
    ('verified', '検証した値の要約と HTML を添付。'),
    ('artifact-only', 'HTML を添付。'),
    ('summary-timeout', 'Özet ve HTML dosyası gönder.'),
    ('summary-incomplete', 'Rapporteer de bevestigde waarde samen met het HTML-bestand.'),
    ('pending', 'Incluye el informe HTML y resume el valor.'),
    ('changed', 'Fournis un résumé et joins le rapport HTML.'),
    ('changed-timeout', 'Voeg het rapport en een samenvatting toe.'),
])
def test_verified_scheduled_file_ends_execution_before_final_summary(tmp_path, monkeypatch, record_property, mode, prompt):
    from nullion import crons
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
    reads, writes = [], []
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
                    'capabilities': ['web', 'local_files'], 'tool_names': ['report_value', 'file_write'],
                    'required_tool_names': ['report_value', 'file_write'], 'artifact_extensions': ['.html'],
                    'required_outcomes': required})
            if self.calls == 2:
                return tool_response('code_mode', {'tool_names': ['report_value', 'file_write'],
                    'code': "call_tool('report_value', {})\n" +
                        f"call_tool('file_write', {{'path':{str(path)!r},'content':{html!r}}})"})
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
        due.next_run = (datetime.now(UTC)-timedelta(minutes=1)).isoformat()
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
        assert stored.last_result == 'error: cron_required_artifact_missing'
        assert 'bytes' not in deliveries[0]
        assert 'could not verify all required files for delivery' in deliveries[0]['text']
        assert result['execution_outcome']['execution_succeeded'] is False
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


@pytest.mark.parametrize('prompt', ['Run this saved report.', '保存済みのレポートを実行して。', 'Ejecuta este informe guardado.'])
@pytest.mark.parametrize('declared_outcomes', [False, True])
def test_manual_report_start_receipt_survives_extra_foreground_source_requirements(tmp_path, monkeypatch, prompt, declared_outcomes):
    from fastapi.testclient import TestClient
    from nullion import crons, config, web_app
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.config import NullionSettings
    from nullion.policy import BoundaryKind, GLOBAL_PERMISSION_PRINCIPAL, BoundaryPolicyRule, PolicyMode
    from nullion.tools import ToolRegistry, ToolSpec, ToolRiskLevel, ToolSideEffectClass, register_market_quote_tool
    runtime = setup_runtime(tmp_path, monkeypatch)
    monkeypatch.setenv('NULLION_MEMORY_ENABLED', '0')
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
    register_market_quote_tool(registry, quote_fetcher=lambda symbol, timeout: {'symbol': symbol, 'price': 20})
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
        closed = False
        dispatch_message = ''
        calls = []
        def create(self, **kwargs):
            protocol_reply = workflow_provider_reply(kwargs, completion=True)
            if protocol_reply is not None: return protocol_reply
            names = {row['name'] for row in kwargs.get('tools', [])}
            system = str(kwargs.get('system') or '')
            messages = json.dumps(kwargs.get('messages', []), ensure_ascii=False)
            self.calls.append({'names': sorted(names), 'dispatched': self.dispatched,
                'closed': self.closed, 'task_in_messages': task in messages})
            if 'select_attachment_format' in names:
                return tool_response('select_attachment_format', {'extension': None, 'confidence': 1})
            if not names and 'web_action' in system and 'scheduler_action' in system:
                return text_response(json.dumps({'web_action': 'none', 'scheduler_action': 'run',
                    'scheduler_selection_policy': 'user_selected', 'skill_pack_action': 'connector',
                    'connector_app_ids': ['google-mail'], 'connector_source_user_requested': True,
                    'connector_source_evidence': f'{prompt} id={self.ident}',
                    'requested_tool_names': ['email_read', 'email_search', 'run_cron'],
                    'required_tool_names': ['run_cron'], 'confidence': 1}))
            if not names:
                return text_response('{}')
            if self.dispatched and 'market_quote' in names and 'run_cron' not in names:
                if '"tool_result"' not in messages:
                    return tool_response('market_quote', {'symbols': ['AAA']})
                return text_response('AAA السعر 20 USD.')
            if 'request_tool_scope' in names and not self.scoped:
                self.scoped = True
                return tool_response('request_tool_scope', {'capabilities': ['scheduler_run'],
                    'tool_names': ['email_read', 'email_search', 'run_cron'], 'required_tool_names': ['run_cron'],
                    'scheduler_action': 'run', 'scheduler_selection_policy': 'user_selected',
                    **({'required_outcomes': [{'id': 'dispatch', 'description': '保存済みレポートの実行開始',
                        'kind': 'action'}]} if declared_outcomes else {})})
            if 'run_cron' in names and not self.dispatched:
                self.dispatched = True
                return tool_response('run_cron', {'id': self.ident})
            if declared_outcomes and self.dispatched and not self.closed:
                receipts = []
                for message in kwargs['messages']:
                    for block in message.get('content', []) if isinstance(message.get('content'), list) else []:
                        if isinstance(block, dict) and block.get('type') == 'tool_result':
                            for row in block.get('content') or []:
                                if isinstance(row, dict) and row.get('type') == 'text':
                                    receipts.append(json.JSONDecoder().raw_decode(row['text'])[0])
                receipt = next(r for r in receipts if r.get('output', {}).get('id') == self.ident
                    and r['output'].get('action_receipt'))
                self.closed = True
                self.dispatch_message = receipt['output']['message']
                update = tool_response('request_tool_scope', {'capabilities': [], 'outcome_updates': [
                    {'id': 'dispatch', 'status': 'verified', 'evidence': [{'invocation_id': receipt['invocation_id'],
                        'json_pointer': '/action_receipt/type', 'value': 'action_receipt'}]}]})
                update['content'][0]['id'] += '-closed'
                return update
            return text_response(self.dispatch_message or 'Started the saved report. The result will arrive here.')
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
        assert receipt['message'] in json.dumps(body, ensure_ascii=False)
        assert foreground['assistant_reply'] == receipt['message']
        scope = next(row['output'] for row in foreground['tool_results'] if row['tool_name'] == 'request_tool_scope')
        assert set(scope['requested_required_tool_names']) == {'run_cron'}
        dispatched = next(result for result in orchestrator.results
                          if any(tool.tool_name == 'run_cron' for tool in result.tool_results))
        if dispatched.response_fulfilled is not True:
            from pathlib import Path
            from dataclasses import asdict
            Path('/outputs/request-outcome-contract/scheduler-outcome-failure.json').write_text(json.dumps({
                'closed': model.closed, 'calls': model.calls,
                'results': [asdict(row) for row in dispatched.tool_results],
                'metadata': dispatched.invocation_metadata}, ensure_ascii=False, indent=2, default=str))
        assert dispatched.response_fulfilled is True
        assert model.closed is declared_outcomes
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
        if not any(row['role'] == 'bot' and row['text'] == receipt['message'] for row in history['messages']):
            import sqlite3
            from pathlib import Path
            from nullion.chat_store import get_chat_store
            with sqlite3.connect(runtime.checkpoint_path) as db:
                durable = [json.loads(row[0]) for row in db.execute('SELECT payload FROM conversation_events')]
            Path('/outputs/request-outcome-contract/manual-history-failure.json').write_text(json.dumps({
                'receipt': receipt, 'memory_turns': turns, 'durable': durable, 'history': history,
                'history_path': str(get_chat_store()._path), 'runtime_path': str(runtime.checkpoint_path)},
                ensure_ascii=False, indent=2))
        assert any(row['role'] == 'bot' and row['text'] == receipt['message'] for row in history['messages']), history
        assert crons.get_cron(model.ident).enabled is False


@pytest.mark.parametrize('instructions', ['Report the complete quote list and source timestamps.', 'すべての銘柄価格と取得時刻を報告。', 'Informa todos los precios y sus horas de origen.'])
def test_model_timeout_report_retains_all_completed_quote_rows(tmp_path, monkeypatch, instructions):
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
        assert result['execution_outcome']['execution_succeeded'] is True, result
        assert all(symbol+': 20 USD' in deliveries[-1]['text'] for symbol in symbols)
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
    assert uploaded == Path(deliveries[0]['path']).read_bytes()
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
def test_verified_no_match_has_a_real_web_receipt_only_for_manual_run(tmp_path, monkeypatch, manual):
    from fastapi.testclient import TestClient
    from nullion import crons, config, web_app, chat_store
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.config import NullionSettings
    from nullion.cron_delivery import (CronRunDeliveryCallbacks, run_cron_delivery_workflow,
        run_single_agent_cron_turn, cron_delivery_block_reason, manual_cron_silent_delivery_text)
    from nullion.events import make_event
    from nullion.tools import ToolRegistry, register_calendar_plugin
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
    register_calendar_plugin(registry,calendar_lister=lookup)
    class Model:
        reads=0
        def create(self, **kwargs):
            protocol_reply = workflow_provider_reply(kwargs, completion=True)
            if protocol_reply is not None: return protocol_reply
            if kwargs.get('tools'):
                self.reads+=1
                if self.reads==1: return tool_response('calendar_list', {
                    'start':'2028-11-10T00:00:00Z','end':'2028-11-11T00:00:00Z','max':20})
                return text_response('新しい一致はありません。')
            if 'requirements_satisfied' in str(kwargs.get('system', '')):
                return text_response(json.dumps({'requirements_satisfied':True,'source_state':'empty',
                    'evidence_refs':['e0'], 'delivery_decision':'silent',
                    'delivery_reason':'no_verified_match','report':''}))
            return text_response(json.dumps({'decision':'silent','reason':'no_verified_match'}))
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
        assert result['response_fulfilled'] is True and not result.get('cron_report_failed'), result
        assert result['cron_alert_delivery_decision']=='silent'
        assert result['cron_delivery_status']==('saved' if manual else 'silent'), result
        assert bool(saved) is manual
        history=client.get('/api/chat/history/web%3Aquiet-receipt').json()
        assert any('There was nothing new to report.' in row['text'] for row in history['messages']) is manual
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


@pytest.mark.parametrize('recovery_succeeds', [True, False, 'delayed'])
def test_legacy_multi_file_scope_survives_writer_timeout_without_text_repair(tmp_path, monkeypatch, recovery_succeeds):
    from nullion import agent_orchestrator, crons
    from nullion.artifacts import artifact_root_for_principal
    from nullion.policy import BoundaryKind, GLOBAL_PERMISSION_PRINCIPAL, BoundaryPolicyRule, PolicyMode
    from nullion.tools import (ToolRegistry, ToolSpec, ToolRiskLevel, ToolSideEffectClass,
                               register_market_quote_tool, _build_file_write_handler)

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
        calls.append('source_read')
        return {'symbol': symbol, 'price': 20}
    register_market_quote_tool(registry, quote_fetcher=fetch_quote)
    registry.register(ToolSpec('file_write', 'Write a requested report', ToolRiskLevel.LOW,
        ToolSideEffectClass.WRITE, False, 20, capability_tags=('local_files',), produced_artifact_extensions=('.html', '.csv')),
        _build_file_write_handler(allowed_roots=(tmp_path,)))
    job = crons.add_cron('多形式レポート', '* * * * *', '価格を確認し、HTML と CSV の両方を添付してください。',
                        delivery_channel='telegram', delivery_target='2222')
    assert not job.artifact_delivery_options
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
                assert 'file_write' in offered
                assert 'market_quote' not in offered
                assert 'request_tool_scope' not in offered
                if not recovery_succeeds:
                    raise TimeoutError('Writer could not recover the CSV')
                if recovery_succeeds == 'delayed':
                    assert kwargs['timeout'] >= 120
                self.recovery_rounds = getattr(self, 'recovery_rounds', 0) + 1
                if self.recovery_rounds == 1:
                    if recovery_succeeds == 'delayed':
                        clock_offset += 46
                    return tool_response('request_tool_scope', {
                        'capabilities': ['market_data'], 'tool_names': ['market_quote'],
                        'required_tool_names': [], 'research_effort': 'standard'})
                if self.recovery_rounds > 2:
                    return text_response(f'検証済みの価格レポートです。\nMEDIA:{path}\nMEDIA:{table}')
                reply = tool_response('file_write', {'path': str(table), 'content': 'symbol,price\nAAA,20\n'})
                reply['content'][0]['id'] = 'file-write-csv'
                return reply
            if self.rounds == 1:
                return tool_response('request_tool_scope', {
                    'capabilities': ['market_data', 'local_files'], 'tool_names': ['market_quote', 'file_write'],
                    'required_tool_names': ['market_quote', 'file_write'], 'artifact_extensions': ['.html', '.csv'],
                    'artifact_deliverables': [{'role': 'file', 'extension': ext} for ext in ('.html', '.csv')],
                    'research_effort': 'standard', 'research_questions': ['確認済みの価格']})
            if self.rounds == 2:
                return tool_response('market_quote', {'symbols': ['AAA']})
            if self.rounds == 3:
                return tool_response('file_write', {'path': str(path), 'content': '<html><body>AAA: 20</body></html>'})
            raise TimeoutError('Writer could not finish the CSV')

    result = run_scheduled(job, Client(), runtime, registry, send)
    receipts = [(r.tool_name, r.status, r.output.get('artifact_extensions'), r.output.get('reason'), r.error)
                for r in result.get('tool_results', [])]
    assert 'text_composer' not in calls, (receipts, result.get('reason'))
    assert result['artifact_delivery_required'] is True
    assert set(result['required_artifact_extensions']) == {'.html', '.csv'}
    assert calls.count('source_read') == 1, (calls, receipts)
    assert 'recovery' in calls, (calls, receipts, result.get('response_presentation'))
    attachments = {Path(delivery['path']).name: delivery['bytes'] for delivery in deliveries if 'path' in delivery}
    if recovery_succeeds:
        assert result['artifact_delivery_satisfied'] is True, (receipts, result.get('execution_outcome'), deliveries)
        assert result['execution_outcome']['status'] == 'succeeded', result['execution_outcome']
        assert attachments == {path.name: path.read_bytes(), table.name: b'symbol,price\nAAA,20\n'}
        assert any(row[3] == 'scheduled_recovery_scope_fixed' for row in receipts)
    else:
        assert result['artifact_delivery_satisfied'] is False
        assert result['execution_outcome']['status'] == 'partially_succeeded'
        assert attachments == {path.name: path.read_bytes()}
        assert any('some required files are still missing' in str(delivery) for delivery in deliveries)


@pytest.mark.parametrize("receipt_mode", ["complete", "narrowed", "changed"])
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
    if receipt_mode != "complete":
        state_file = root / "checkpoint.json"
        state_file.write_text('{"fixture": true}')
        results.append(receipt('file_write', [state_file]))
        candidates = [*selected, str(state_file)]
        producer.update(artifacts=candidates, response_fulfilled=False, artifact_delivery_satisfied=False,
            cron_report_partial=True, cron_report_request=job.task,
            cron_report_content_receipt=bind_report_outcome(job.task, {'status': 'unknown'}, candidates))
        record_delivery_manifest(results, candidates, review_status='completed')
        if receipt_mode == "changed":
            Image.new('RGB', (4, 3), 'green').save(derived)
    else:
        record_delivery_manifest(results, selected, review_status='completed')

    deliveries, send = telegram_boundary(monkeypatch)
    outcome = run_cron_delivery_workflow(job, label='Manual scheduled task run', callbacks=CronRunDeliveryCallbacks(
        effective_channel=lambda job: job.delivery_channel, delivery_target=lambda job, channel: job.delivery_target,
        run_agent_turn=lambda *args, **kwargs: producer, record_event=lambda *args, **kwargs: None,
        block_reason=cron_delivery_block_reason, save_web_delivery=lambda *args: None, send_platform_delivery=send))
    uploads = {Path(row['path']).name: row['bytes'] for row in deliveries if 'path' in row}
    if receipt_mode == "changed":
        assert not uploads
        assert outcome['response_fulfilled'] is False
        return
    assert outcome['cron_delivery_status'] == 'sent', (outcome.get('reason'), deliveries)
    assert uploads == {path.name: path.read_bytes() for path in (embedded, bundle, source, derived)}
    if receipt_mode == "narrowed":
        assert outcome['execution_outcome']['status'] == 'partially_succeeded'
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
