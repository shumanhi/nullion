"""Real SDK multipart uploads, scheduled graph, receipts and SQLite outbox.

Only the external HTTP transport is simulated. Accepted bytes and lost replies
are separate events, so a second upload cannot hide behind a true/false probe.
"""
import asyncio
from datetime import UTC, datetime
import json
import os
from pathlib import Path
from types import SimpleNamespace
import zipfile

import httpx
import pytest

from nullion.delivery_acknowledgement import UnconfirmedDelivery

pytestmark = pytest.mark.skipif(os.environ.get('NULLION_RUN_E2E') != '1', reason='Container E2E')
TOKEN = '12345:synthetic-test-token'


def make_artifact(path):
    path.parent.mkdir(parents=True, exist_ok=True)
    if path.suffix == '.pdf':
        from pypdf import PdfWriter
        writer = PdfWriter(); writer.add_blank_page(width=400, height=400)
        writer.add_metadata({'/Title':'Verified fixture value: 7'})
        with path.open('wb') as output: writer.write(output)
    elif path.suffix == '.docx':
        from docx import Document
        d = Document(); d.add_paragraph('Verified fixture value: 7'); d.save(path)
    elif path.suffix == '.xlsx':
        from openpyxl import Workbook
        w = Workbook(); w.active.append(['value', 7]); w.save(path)
    elif path.suffix == '.pptx':
        from pptx import Presentation
        p = Presentation(); slide = p.slides.add_slide(p.slide_layouts[0]); slide.shapes.title.text = 'Value: 7'; p.save(path)
    elif path.suffix == '.png':
        from PIL import Image
        Image.new('RGB', (20,20), 'blue').save(path)
    elif path.suffix == '.zip':
        with zipfile.ZipFile(path, 'w') as z: z.writestr('selected.txt', 'value: 7')
    elif path.suffix == '.html': path.write_text('<!doctype html><html><body><h1>Verified report</h1><p>Selected fixture value: 7. Evidence was collected for this run and retained with this generated report.</p></body></html>')
    else: path.write_text('value,amount\nselected,7\n')
    return path


def status_line_words(fields):
    """The words of a status line, which has to be small and, as a new message, silent."""
    import json
    from tests.telegram_status_line import small_words
    assert 'text' not in fields and ('message_id' in fields or fields['disable_notification'] == ['true']), fields
    return small_words(json.loads(fields['rich_message'][0]))


class TelegramWire:
    def __init__(self, mode='ok'):
        self.errors = []
        self.mode = mode; self.attempts = []; self.accepted = []; self.texts = []
    async def handle(self, request):
        method = request.url.path.rsplit('/', 1)[-1]
        if method == 'getMe':
            return httpx.Response(200, json={'ok':True, 'result':{'id':12345,'is_bot':True,'first_name':'Fixture'}})
        body = await request.aread()
        if method == 'sendDocument':
            self.attempts.append(body)
            index = len(self.attempts)
            if self.mode == 'connect' and index == 1:
                raise httpx.ConnectTimeout('No connection established', request=request)
            if self.mode == 'rate' and index == 1:
                return httpx.Response(429, json={'ok':False,'error_code':429,'description':'Rejected before execution',
                    'parameters':{'retry_after':1}})
            if self.mode == 'rejected':
                return httpx.Response(400, json={'ok':False,'error_code':400,'description':'Explicit upload rejection'})
            if self.mode == 'multi_rejected' and index == 2:
                return httpx.Response(400, json={'ok':False,'error_code':400,'description':'Explicit second-file rejection'})
            self.accepted.append(body)
            if self.mode in {'ok','delayed','connect','rate'}:
                assert request.extensions['timeout']['read'] == 120
                assert request.extensions['timeout']['write'] == 120
            if self.mode == 'cancel':raise asyncio.CancelledError()
            if self.mode in {'unknown','unknown_notice'} or self.mode == 'multi_unknown' and index == 2:
                raise httpx.ReadTimeout('Server accepted bytes, acknowledgement lost', request=request)
            if self.mode == 'delayed': await asyncio.sleep(.015)
            return httpx.Response(200, json={'ok':True,'result':{'message_id':100+index,'date':1,
                'chat':{'id':77,'type':'private'},'document':{'file_id':'f','file_unique_id':'u'}}})
        if method == 'sendRichMessage':
            from urllib.parse import parse_qs
            self.texts.append(status_line_words(parse_qs(body.decode())))
            return httpx.Response(200, json={'ok':True,'result':{'message_id':200+len(self.texts),
                'date':1,'chat':{'id':77,'type':'private'}}})
        if method == 'sendMessage':
            # PTB currently uses form encoding for a text-only send.
            from urllib.parse import parse_qs
            fields = parse_qs(body.decode())
            self.texts.append(fields.get('text',[''])[0])
            if self.mode == 'unknown_notice':raise httpx.ReadTimeout('Notice accepted before response loss',request=request)
            return httpx.Response(200, json={'ok':True,'result':{'message_id':200+len(self.texts),
                'date':1,'chat':{'id':77,'type':'private'},'text':self.texts[-1]}})
        raise AssertionError('Unexpected external endpoint '+method)


def install_wire(monkeypatch, wire):
    import traceback
    from nullion import telegram_entrypoint
    monkeypatch.setattr(telegram_entrypoint.logger, 'warning', lambda *a, **kw: wire.errors.append(traceback.format_exc()))
    from telegram.request import HTTPXRequest
    from nullion import telegram_transport
    monkeypatch.setattr(telegram_transport, 'build_telegram_httpx_request',
        lambda: HTTPXRequest(httpx_kwargs={'transport':httpx.MockTransport(wire.handle)}))
    for key in ('NULLION_TELEGRAM_BOT_API_BASE_URL','NULLION_TELEGRAM_LOCAL_BOT_API_URL',
        'NULLION_TELEGRAM_BOT_API_URL','NULLION_TELEGRAM_MEDIA_READ_TIMEOUT_SECONDS',
        'NULLION_TELEGRAM_MEDIA_WRITE_TIMEOUT_SECONDS'):
        monkeypatch.delenv(key, raising=False)


def prepared(tmp_path, monkeypatch, suffix='.html', count=1):
    from tests.e2e.test_scheduled_report_completion import setup_runtime
    runtime = setup_runtime(tmp_path, monkeypatch)
    from nullion.artifacts import artifact_root_for_principal
    root = Path(artifact_root_for_principal('telegram:77')); assert tmp_path in root.parents
    return runtime, [make_artifact(root/f'selected-{i}{suffix}') for i in range(count)]


@pytest.mark.parametrize('suffix', ['.html','.pdf','.docx','.xlsx','.pptx','.png','.zip','.csv','.txt'])
def test_all_artifact_formats_survive_delayed_ack_without_reupload(tmp_path, monkeypatch, suffix):
    from nullion.telegram_entrypoint import _send_operator_telegram_delivery
    from nullion.messaging_adapters import list_platform_delivery_receipts
    runtime, paths = prepared(tmp_path, monkeypatch, suffix)
    wire = TelegramWire('delayed'); install_wire(monkeypatch, wire)
    from nullion.messaging_adapters import prepare_reply_for_platform_delivery
    candidate = prepare_reply_for_platform_delivery('確認結果\nMEDIA:'+str(paths[0]), principal_id='telegram:77')
    assert candidate.attachments == tuple(paths), candidate
    assert asyncio.run(_send_operator_telegram_delivery(TOKEN,'77', '確認結果\nMEDIA:'+str(paths[0]), principal_id='telegram:77')) is True, wire.errors
    assert len(wire.attempts) == len(wire.accepted) == 1
    assert paths[0].read_bytes() in wire.accepted[0]
    receipt = list_platform_delivery_receipts()[0]
    assert receipt['status'] == 'succeeded' and receipt['attachment_count'] == 1 and receipt['message_id'] == '101'


def test_long_scheduled_preview_uses_one_text_message_without_link_preview(tmp_path, monkeypatch):
    from urllib.parse import parse_qs

    from nullion.telegram_entrypoint import _send_operator_telegram_delivery

    _, paths = prepared(tmp_path, monkeypatch)
    wire = TelegramWire()
    send_text = []
    handle = wire.handle

    async def capture(request):
        if request.url.path.endswith('/sendMessage'):
            send_text.append(parse_qs((await request.aread()).decode()))
        return await handle(request)

    wire.handle = capture
    install_wire(monkeypatch, wire)
    draft = "承認する下書き " * 150 + "\nhttps://www.google.com/travel/flights"
    assert asyncio.run(_send_operator_telegram_delivery(TOKEN, '77',
        draft + '\nMEDIA:' + str(paths[0]), principal_id='telegram:77', suppress_link_preview=True))
    fields, = send_text
    assert json.loads(fields['link_preview_options'][0])['is_disabled'] is True
    assert len(wire.accepted) == 1 and b'name="caption"' not in wire.accepted[0]
    assert wire.texts[0].count('承認する下書き') == 150


def test_telegram_keeps_caption_receipt_if_route_is_revoked_before_file(tmp_path, monkeypatch):
    from nullion.delivery_acknowledgement import DeliveryRevoked, delivery_boundary_check
    from nullion.telegram_entrypoint import _send_operator_telegram_delivery

    _, paths = prepared(tmp_path, monkeypatch)
    wire = TelegramWire()
    install_wire(monkeypatch, wire)
    preview = '承認する下書き ' * 150
    token = delivery_boundary_check.set(lambda: 'stopped_by_user' if wire.texts else None)
    try:
        with pytest.raises(DeliveryRevoked) as rejected:
            asyncio.run(_send_operator_telegram_delivery(TOKEN, '77',
                f'{preview}\nMEDIA:{paths[0]}', principal_id='telegram:77'))
    finally:
        delivery_boundary_check.reset(token)
    assert len(wire.texts) == 1 and not wire.attempts
    assert rejected.value.confirmed_text and rejected.value.message_ids == ('201',)
    assert rejected.value.unsent == (str(paths[0]),) and not rejected.value.uncertain


@pytest.mark.parametrize("owned", [True, False])
def test_missing_required_report_file_delivers_only_owned_partial_findings(tmp_path, monkeypatch, owned):
    from nullion.cron_delivery import CronRunDeliveryCallbacks, cron_delivery_block_reason, run_cron_delivery_workflow
    from nullion.crons import CronJob
    from nullion.execution_outcome import prepare_answer
    from nullion.telegram_entrypoint import _send_operator_telegram_delivery
    from nullion.tools import ToolResult

    prepared(tmp_path, monkeypatch)
    wire = TelegramWire()
    install_wire(monkeypatch, wire)
    job = CronJob(id="partial-findings", name="Market report", task="市場の調査結果とレポートファイルを送信",
        schedule="* * * * *", delivery_channel="telegram", delivery_target="77",
        artifact_delivery_options={"requires_attachment_delivery": True, "required_artifact_extensions": [".html"]})
    summary = "Independent verified fact: Option A was 71 USD."
    results = [ToolResult("read", "market_quote", "completed", {
        "quotes": [{"symbol": "AAA", "price": 71, "currency": "USD"}],
        "source_record_collections": [{"path": ["quotes"], "identity_fields": ["symbol"]}],
    })]
    data = {"text": summary, "final_text": summary, "tool_results": results, "artifacts": [],
            "response_fulfilled": False, "artifact_delivery_satisfied": False}
    if owned:
        data["prepared_answer"] = prepare_answer(
            job.task, summary, results, remaining_work=["The report file was not created."],
        )

    result = run_cron_delivery_workflow(job, label="Scheduled task", callbacks=CronRunDeliveryCallbacks(
        effective_channel=lambda j: j.delivery_channel, delivery_target=lambda j, c: j.delivery_target,
        run_agent_turn=lambda *_: data, record_event=lambda *a, **k: None,
        block_reason=cron_delivery_block_reason, save_web_delivery=lambda *_: None,
        send_platform_delivery=lambda j, c, t, text: asyncio.run(
            _send_operator_telegram_delivery(TOKEN, t, text, principal_id="telegram:" + t),
        )))
    assert len(wire.texts) == 1 and not wire.attempts
    assert (summary in wire.texts[0]) is owned
    assert "could not create the required report file" in wire.texts[0]
    assert result["reason"] == "cron_required_artifact_missing"
    assert result["response_fulfilled"] is False


@pytest.mark.parametrize('mode', ['unknown','unknown_notice','multi_unknown','multi_rejected','connect','rate','rejected','delayed',
                                  'multi_revoked', 'multi_stopped'])
def test_real_cron_graph_keeps_transport_outcome_separate_from_execution(tmp_path, monkeypatch, mode):
    from nullion.cron_delivery import run_cron_delivery_workflow, CronRunDeliveryCallbacks
    from nullion.crons import CronJob
    from nullion.telegram_entrypoint import _send_operator_telegram_delivery
    from nullion.messaging_adapters import list_platform_delivery_receipts
    from nullion.events import make_event
    from nullion.tracker_status import tracker_statuses
    runtime, paths = prepared(tmp_path, monkeypatch, count=3 if mode.startswith('multi') else 1)
    wire = TelegramWire(mode); install_wire(monkeypatch, wire)
    job = CronJob(id='transport-fixture', name='確認', task='確認結果を添付。',schedule='* * * * *',
        delivery_channel='telegram',delivery_target='77')
    def record(kind, job, channel, target, conversation, **extra):
        runtime.store.add_event(make_event(kind,'fixture',{'cron_id':job.id,**extra}))
    # The fixture starts at the delivery graph's documented completed-execution
    # boundary. Actual report generation/recovery is exercised in the companion
    # real-orchestrator test, rather than replaced inside that workflow.
    result = run_cron_delivery_workflow(job, label='Scheduled task',callbacks=CronRunDeliveryCallbacks(
        effective_channel=lambda j:j.delivery_channel,delivery_target=lambda j,c:j.delivery_target,
        run_agent_turn=lambda j,c:{'text':'検証した値は7です。\n'+'\n'.join('MEDIA:'+str(p) for p in paths),'artifacts':[str(p) for p in paths],
            'response_fulfilled':True,'artifact_delivery_required':True,'artifact_delivery_satisfied':True},
        health_store_path=runtime.checkpoint_path,
        record_event=record,block_reason=lambda result,text,artifacts:None,save_web_delivery=lambda *a:None,
        load_current_job=lambda _: None if mode == 'multi_revoked' and wire.accepted else job,
        send_platform_delivery=lambda j,c,t,text:asyncio.run(_send_operator_telegram_delivery(
            TOKEN,t,text,principal_id='telegram:'+t))),
        cancellation_checker=lambda: mode == 'multi_stopped' and bool(wire.accepted))
    receipts = list_platform_delivery_receipts()
    events = [e.event_type for e in runtime.store.list_events()]
    facts = tracker_statuses(runtime.checkpoint_path, [job])[job.id]
    if mode in {'unknown','unknown_notice','multi_unknown','multi_rejected'}:
        status = 'partial' if mode=='multi_rejected' else 'unknown'
        assert result['cron_delivery_status'] == status and result['response_fulfilled'] is False, (result,len(wire.attempts),wire.texts,wire.errors)
        assert 'cron.delivery.'+status in events and 'cron.delivery.failed' not in events
        assert 'cron.delivery.sent' not in events and 'cron.delivery.retry' not in events
        assert len(wire.attempts) == (2 if mode.startswith('multi') else 1)
        assert len(wire.texts) == 1 and 'not been delivered' not in wire.texts[0]
        receipt = next(r for r in receipts if r['status'] == status)
        assert receipt['attachment_count'] == int(mode.startswith('multi'))
        assert bool(receipt['delivery_progress']['unsent_artifacts']) is mode.startswith('multi')
        assert result['execution_outcome']['delivery_succeeded'] is False
        assert facts['consecutive_failures'] == 0
        assert facts['last_delivery_succeeded'] is (mode != 'unknown_notice')
    elif mode == 'rejected':
        assert result['cron_delivery_status'] == 'failed' and not wire.accepted and len(wire.attempts)==1
        assert result['cron_delivery_failed'] and not result.get('cron_delivery_unconfirmed')
        assert 'cron.delivery.failed' in events
    elif mode in {'multi_revoked', 'multi_stopped'}:
        assert len(wire.attempts) == len(wire.accepted) == 1 and not wire.texts
        assert paths[0].read_bytes() in wire.accepted[0]
        assert result['cron_delivery_status'] == 'partial' and result['cron_user_output_delivered']
        assert result['reason'] == ('stopped_by_user' if mode == 'multi_stopped' else 'cron_delivery_binding_changed')
        progress = result['cron_delivery_progress']
        assert progress['confirmed_artifacts'] == [str(paths[0])]
        assert progress['message_ids'] == ['101'] and not progress['uncertain_artifacts']
        assert progress['unsent_artifacts'] == [str(path) for path in paths[1:]]
        assert 'cron.delivery.sent' not in events and 'cron.delivery.retry' not in events
    else:
        assert result['cron_delivery_status'] == 'sent' and len(wire.accepted)==1 and not wire.texts
        assert len(wire.attempts)==(2 if mode in {'connect','rate'} else 1)


@pytest.mark.parametrize('surface',['reply','callback'])
@pytest.mark.parametrize('mode',['unknown','multi_unknown','multi_rejected'])
def test_interactive_and_callback_do_not_replay_uncertain_uploads(tmp_path, monkeypatch, surface, mode):
    from telegram import Bot, Chat, Message
    from nullion.telegram_transport import build_telegram_bot
    from nullion.telegram_app import _deliver_approval_resume_reply, _deliver_reply
    from nullion.messaging_adapters import list_platform_delivery_receipts
    runtime, paths = prepared(tmp_path, monkeypatch, count=3)
    wire=TelegramWire(mode);install_wire(monkeypatch,wire)
    async def run():
        async with build_telegram_bot(Bot,TOKEN) as bot:
            message=Message(message_id=1,date=datetime.now(UTC),chat=Chat(id=77,type='private'),text='確認')
            message.set_bot(bot)
            reply='結果\n'+'\n'.join('MEDIA:'+str(p) for p in paths)
            if surface=='reply':await _deliver_reply(message,reply,principal_id='telegram:77',quote_reply=False)
            else:
                await _deliver_approval_resume_reply(runtime, message, reply, principal_id='telegram:77',
                    request_id='approval-resume', chat_id='77', actor_id='77', table_source=None)
    asyncio.run(run())
    assert len(wire.attempts)==(1 if mode=='unknown' else 2) and len(wire.texts)==1
    receipt=list_platform_delivery_receipts()[0]
    assert receipt['status']==('partial' if mode=='multi_rejected' else 'unknown')
    assert receipt['attachment_count']==int(mode!='unknown')


@pytest.mark.parametrize('interrupted',[False,True])
def test_sqlite_outbox_restart_never_resends_unknown_or_inflight_file(tmp_path,monkeypatch,interrupted):
    from nullion.result_aggregator import ResultAggregator
    from nullion.task_queue import TaskRegistry
    from nullion.telegram_entrypoint import _send_operator_telegram_delivery
    runtime,paths=prepared(tmp_path,monkeypatch,count=2)
    wire=TelegramWire('unknown');install_wire(monkeypatch,wire)
    async def deliver(conversation,text,**kw):
        return await _send_operator_telegram_delivery(TOKEN,'77',('MEDIA:'+text) if kw.get('is_artifact') else text,
            principal_id='telegram:77')
    def owner():return ResultAggregator(deliver_fn=deliver,task_registry=TaskRegistry(),outbox_path=tmp_path/'runtime.db')
    first=owner();record={'conversation_id':'telegram:77','summary':'確認結果','artifacts':list(map(str,paths)),
        'delivered_artifacts':[],'text_delivered':False,'work_complete':True,'status':'pending','attempts':0,'retry_at':0}
    if interrupted:record.update(status='delivering',in_flight={'kind':'artifact','path':str(paths[0])})
    first._outbox.enqueue('fixture',record)
    asyncio.run(first._deliver_outbox('fixture'))
    before=len(wire.attempts); assert before==int(not interrupted)
    second=owner();asyncio.run(second.retry_pending_deliveries());asyncio.run(second._deliver_outbox('fixture'))
    assert len(wire.attempts)==before and len(wire.texts)==1
    assert second._outbox.get('fixture')['status']=='unknown'
    assert not second._outbox.due()


@pytest.mark.parametrize('mode', ['unknown', 'rejected'])
def test_long_caption_is_not_repeated_when_file_acknowledgement_is_lost(tmp_path,monkeypatch,mode):
    from nullion.telegram_entrypoint import _send_operator_telegram_delivery
    from nullion.messaging_adapters import list_platform_delivery_receipts
    runtime,paths=prepared(tmp_path,monkeypatch)
    wire=TelegramWire(mode);install_wire(monkeypatch,wire)
    caption='確認済みの記録。'*160
    with pytest.raises(UnconfirmedDelivery) as failure:
        asyncio.run(_send_operator_telegram_delivery(TOKEN,'77',caption+'\nMEDIA:'+str(paths[0]),principal_id='telegram:77'))
    assert len(wire.attempts) == 1 and wire.texts[0] == caption
    # The full caption already arrived. Report upload failure separately and only once.
    assert len(wire.texts) == 2 and caption not in wire.texts[1]
    assert failure.value.notice_sent and wire.texts[1] == failure.value.notice()
    receipt=list_platform_delivery_receipts()[0]
    assert failure.value.confirmed_text is True
    assert receipt['status']==('partial' if mode == 'rejected' else 'unknown') and receipt['text_delivered'] is True and receipt['attachment_count']==0


@pytest.mark.parametrize('mode', ['rejected', 'unknown'])
def test_scheduled_telegram_preserves_prefix_acknowledgement_on_second_chunk_failure(tmp_path, monkeypatch, mode):
    from nullion.cron_delivery import CronRunDeliveryCallbacks, run_cron_delivery_workflow
    from nullion.crons import CronJob
    from nullion.messaging_adapters import list_platform_delivery_receipts
    from nullion.telegram_entrypoint import _send_operator_telegram_delivery

    prepared(tmp_path, monkeypatch)
    wire = TelegramWire()
    handle = wire.handle
    attempts = []

    async def fail_second_text(request):
        if request.url.path.endswith('/sendMessage'):
            attempts.append(await request.aread())
            if len(attempts) == 2:
                if mode == 'rejected':
                    return httpx.Response(400, json={'ok': False, 'error_code': 400, 'description': 'Rejected chunk'})
                await handle(request)
                raise httpx.ReadTimeout('Accepted chunk lost its acknowledgement', request=request)
        return await handle(request)

    wire.handle = fail_second_text
    install_wire(monkeypatch, wire)
    text = '\n'.join(f'確認済みの記録 {i} ' * 35 for i in range(30))
    job = CronJob(id='partial-message', name='確認', task='確認済みの記録を送信',
        schedule='* * * * *', delivery_channel='telegram', delivery_target='77')
    events, cleared, visible = [], [], []
    result = run_cron_delivery_workflow(job, label='Scheduled task', callbacks=CronRunDeliveryCallbacks(
        effective_channel=lambda j: j.delivery_channel, delivery_target=lambda j, channel: j.delivery_target,
        run_agent_turn=lambda *_: {'text': text, 'response_fulfilled': True},
        record_event=lambda event, *_, **kw: events.append(event), block_reason=lambda *_: None,
        save_web_delivery=lambda *_: None, clear_background_delivery=cleared.append,
        record_chat_turn=lambda _job, _conversation, _channel, _target, message: visible.append(message),
        send_platform_delivery=lambda _job, _channel, target, message: asyncio.run(
            _send_operator_telegram_delivery(TOKEN, target, message, principal_id='telegram:' + target))))
    status = 'partial' if mode == 'rejected' else 'unknown'
    receipt = next(row for row in list_platform_delivery_receipts() if row['status'] == status)
    assert len(attempts) == 3 and len(set(attempts)) == 3
    assert len(wire.texts) == (2 if mode == 'rejected' else 3)
    assert 'Only part of the message' in wire.texts[-1] and visible == [wire.texts[-1]]
    assert result['cron_delivery_status'] == status and result['response_fulfilled'] is False
    assert result['execution_outcome']['delivery_succeeded'] is False
    assert result['cron_delivery_progress']['confirmed_text'] is False
    assert receipt['delivery_progress']['partial_text'] is True
    assert receipt['delivery_progress']['any_output_confirmed'] is True
    assert receipt['delivery_progress']['message_ids'] == ['201']
    progress = receipt["delivery_progress"]
    assert receipt["request_id"] and progress["confirmed_text_chunks"] == 1
    assert progress["total_text_chunks"] > 1
    assert progress["uncertain_text_chunks"] == int(mode == "unknown")
    assert progress["unsent_text_chunks"] == progress["total_text_chunks"] - 1 - int(mode == "unknown")
    assert receipt["delivered_text"] == wire.texts[0] and cleared == ["telegram:77"]
    assert 'cron.delivery.' + status in events and 'cron.delivery.retry' not in events


def test_client_cleanup_error_after_acknowledgement_does_not_replay_or_claim_failure(tmp_path,monkeypatch):
    import telegram
    from nullion.telegram_entrypoint import _send_operator_telegram_delivery
    from nullion.messaging_adapters import list_platform_delivery_receipts
    runtime,paths=prepared(tmp_path,monkeypatch)
    wire=TelegramWire();install_wire(monkeypatch,wire)
    class CleanupFailureBot(telegram.Bot):
        async def __aexit__(self,*args):
            await super().__aexit__(*args)
            raise httpx.CloseError('Cleanup failed after the SDK returned a message id')
    monkeypatch.setattr(telegram,'Bot',CleanupFailureBot)
    assert asyncio.run(_send_operator_telegram_delivery(TOKEN,'77','確認結果\nMEDIA:'+str(paths[0]),principal_id='telegram:77')) is True
    assert len(wire.attempts)==1 and not wire.texts
    assert list_platform_delivery_receipts()[0]['status']=='succeeded'


def test_cancellation_after_acceptance_leaves_durable_inflight_proof(tmp_path,monkeypatch):
    from nullion.result_aggregator import ResultAggregator
    from nullion.task_queue import TaskRegistry
    from nullion.telegram_entrypoint import _send_operator_telegram_delivery
    runtime,paths=prepared(tmp_path,monkeypatch,count=2)
    wire=TelegramWire('cancel');install_wire(monkeypatch,wire)
    async def deliver(conversation,text,**kw):
        return await _send_operator_telegram_delivery(TOKEN,'77','MEDIA:'+text if kw.get('is_artifact') else text,
            principal_id='telegram:77')
    def owner():return ResultAggregator(deliver_fn=deliver,task_registry=TaskRegistry(),outbox_path=tmp_path/'runtime.db')
    first=owner();first._outbox.enqueue('cancelled-send',{'conversation_id':'telegram:77','summary':'確認結果',
        'artifacts':list(map(str,paths)),'delivered_artifacts':[],'text_delivered':False,
        'work_complete':True,'status':'pending','attempts':0,'retry_at':0})
    with pytest.raises(asyncio.CancelledError):asyncio.run(first._deliver_outbox('cancelled-send'))
    assert len(wire.accepted)==1 and first._outbox.get('cancelled-send')['in_flight']['path']==str(paths[0])
    wire.mode='ok';second=owner();asyncio.run(second.retry_pending_deliveries())
    assert len(wire.accepted)==1 and len(wire.texts)==1
    assert second._outbox.get('cancelled-send')['status']=='unknown'


@pytest.mark.parametrize("mode", ["ok", "multi_rejected", "multi_unknown"])
def test_telegram_verification_receipt_proves_only_confirmed_snapshots(tmp_path, monkeypatch, mode):
    from hashlib import sha256
    from nullion.delivery_acknowledgement import UnconfirmedDelivery
    from nullion.messaging_adapters import list_platform_delivery_receipts
    from nullion.telegram_entrypoint import _send_operator_telegram_delivery

    _, paths = prepared(tmp_path, monkeypatch, count=3)
    for index, path in enumerate(paths):
        path.write_bytes(path.read_bytes().replace(b"report", f"report {index}".encode()))
    digests = {str(path.resolve()): sha256(path.read_bytes()).hexdigest() for path in paths}
    wire = TelegramWire(mode)
    install_wire(monkeypatch, wire)
    call = _send_operator_telegram_delivery(TOKEN, "77", "資料\n" + "\n".join("MEDIA:" + str(p) for p in paths),
        request_id="saved-abc", principal_id="telegram:77", exact_artifact_paths=tuple(map(str, paths)),
        verified_artifact_digests=digests)
    if mode == "ok":
        assert asyncio.run(call) is True
    else:
        with pytest.raises(UnconfirmedDelivery):
            asyncio.run(call)
    confirmed = len(paths) if mode == "ok" else 1
    receipt = next(row for row in list_platform_delivery_receipts() if row["attachment_count"])
    assert receipt["target_id"] == "77" and receipt["request_id"] == "saved-abc"
    assert receipt["attachment_count"] == confirmed
    assert receipt["delivery_progress"]["message_ids"] == [str(101 + n) for n in range(confirmed)]
    assert receipt["delivery_progress"]["attachment_sha256"] == list(digests.values())[:confirmed]
    for n in range(confirmed):
        assert wire.accepted[n].count(paths[n].read_bytes()) == 1
    assert len(wire.attempts) == (3 if mode == "ok" else 2)



@pytest.mark.parametrize("text_error", ["timeout", "rejected"])
@pytest.mark.parametrize("document_status", ["ok", "multi_unknown", "multi_rejected"])
def test_separate_text_and_files_preserve_independent_confirmations(tmp_path, monkeypatch, text_error, document_status):
    from hashlib import sha256
    from nullion.messaging_adapters import list_platform_delivery_receipts
    from nullion.telegram_entrypoint import _send_operator_telegram_delivery

    _, paths = prepared(tmp_path, monkeypatch, count=2)
    for i, path in enumerate(paths):
        path.write_bytes(path.read_bytes().replace(b"report", f"report {i}".encode()))
    digests = {str(p.resolve()): sha256(p.read_bytes()).hexdigest() for p in paths}
    wire = TelegramWire(document_status)
    handle = wire.handle
    attempted = []

    async def interrupt_second_text(request):
        if request.url.path.endswith("/sendMessage"):
            attempted.append(await request.aread())
            if len(attempted) == 2:
                if text_error == "timeout":
                    await handle(request)
                    raise httpx.ReadTimeout("Accepted before disconnect", request=request)
                return httpx.Response(400, json={"ok": False, "error_code": 400, "description": "Rejected chunk"})
        return await handle(request)

    wire.handle = interrupt_second_text
    install_wire(monkeypatch, wire)
    caption = "\n".join(f"確認済みの記録 {i} " * 35 for i in range(30))
    acknowledgements = []
    with pytest.raises(UnconfirmedDelivery) as exc:
        asyncio.run(_send_operator_telegram_delivery(TOKEN, "77",
            caption + "\n" + "\n".join("MEDIA:" + str(p) for p in paths),
            principal_id="telegram:77", request_id="combined", exact_artifact_paths=tuple(map(str, paths)),
            verified_artifact_digests=digests, receipt_callback=acknowledgements.append))
    confirmed = 2 if document_status == "ok" else 1
    acknowledgement, = acknowledgements
    assert acknowledgement.status != "succeeded"
    assert tuple(acknowledgement.delivery_progress["attachment_sha256"]) == tuple(digests.values())[:confirmed]
    outcome = exc.value
    assert outcome.confirmed == tuple(map(str, paths[:confirmed]))
    assert outcome.partial_text and not outcome.confirmed_text and outcome.any_output_confirmed
    if document_status != "ok":
        assert outcome.notice() in wire.texts and "Files delivered — 1." in outcome.notice()
        assert ("Files still unconfirmed — 1." in outcome.notice()) == (document_status == "multi_unknown")
        assert ("Files not sent — 1." in outcome.notice()) == (document_status == "multi_rejected")
        assert ("The rest may still arrive" in outcome.notice()) == (text_error == "timeout")
    assert outcome.message_ids == ("201", *(str(i + 101) for i in range(confirmed)))
    assert outcome.status == ("unknown" if text_error == "timeout" or document_status == "multi_unknown" else "partial")
    assert len(wire.attempts) == 2
    receipts = list_platform_delivery_receipts()
    texts = [row for row in receipts if (row.get("delivery_progress") or {}).get("confirmed_text_chunks")]
    assert len(texts) == 1 and texts[0]["delivery_progress"]["confirmed_text_chunks"] == 1
    files = next(row for row in receipts if row["attachment_count"])
    assert files["delivery_progress"]["attachment_sha256"] == list(digests.values())[:confirmed]


def test_primary_telegram_gate_keeps_the_verified_report_without_a_media_directive(tmp_path, monkeypatch):
    from datetime import UTC, datetime
    from hashlib import sha256
    from telegram import Bot, Chat, Message
    from nullion.approval_resume import ScheduledReportPublication
    from nullion.messaging_adapters import DeliveryContract
    from nullion.telegram_app import _deliver_reply
    from nullion.telegram_transport import build_telegram_bot
    from nullion.turn_dispatch_graph import TurnPublicationGate

    _, paths = prepared(tmp_path, monkeypatch, suffix=".csv", count=2)
    reports = ScheduledReportPublication("telegram", "77")
    for index, path in enumerate(paths):
        path.write_bytes(f"番号,{index}\n".encode())
    reports.files = {str(path.resolve()): sha256(path.read_bytes()).hexdigest() for path in paths}
    wire = TelegramWire("ok")
    install_wire(monkeypatch, wire)
    receipts = []

    async def publish():
        async with build_telegram_bot(Bot, TOKEN) as bot:
            message = Message(message_id=1, date=datetime.now(UTC), chat=Chat(id=77, type="private"), text="確認")
            message.set_bot(bot)
            await _deliver_reply(message, "結果", principal_id="telegram:77", quote_reply=False,
                publication_gate=TurnPublicationGate(), receipt_callback=receipts.append,
                delivery_contract=reports.delivery_contract(DeliveryContract.message_only()), **reports.upload_options)

    asyncio.run(publish())
    receipt, = receipts
    assert len(wire.attempts) == len(paths), (receipt, wire.texts)
    assert receipt.status == "succeeded"
    assert tuple(receipt.delivery_progress["attachment_sha256"]) == tuple(reports.files.values())
    assert reports._acknowledged(receipt, None)
