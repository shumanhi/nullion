"""Adjacent platform senders retain real bytes and shared durable receipts."""
import asyncio
from hashlib import sha256
import json
import os
from pathlib import Path
import sys
from types import SimpleNamespace

import httpx
import pytest

from tests.e2e.test_delivery_acknowledgement_boundary import make_artifact, prepared
from nullion.delivery_acknowledgement import UnconfirmedDelivery

pytestmark=pytest.mark.skipif(os.environ.get('NULLION_RUN_E2E')!='1',reason='Container E2E')


def verified_delivery_options(paths, bound):
    if not bound:
        return {}
    return {
        "exact_artifact_paths": tuple(map(str, paths)),
        "verified_artifact_digests": {str(path.resolve()): sha256(path.read_bytes()).hexdigest() for path in paths},
    }


def test_slack_revocation_after_byte_upload_withholds_channel_share(tmp_path, monkeypatch):
    from slack_sdk.web.async_client import AsyncWebClient
    from nullion.delivery_acknowledgement import DeliveryRevoked, delivery_boundary_check
    from nullion.slack_app import send_slack_platform_delivery

    _, paths = prepared(tmp_path, monkeypatch)
    staged = []
    posts = []
    revoked = False

    async def request_url(self, **options):
        return {'ok': True, 'file_id': 'F-fixture', 'upload_url': 'https://example.invalid/upload'}

    async def upload_bytes(self, **options):
        nonlocal revoked
        staged.append(options['data'])
        revoked = True
        return SimpleNamespace(status=200)

    async def unexpected_publication(self, **options):
        posts.append(options)
        return {'ok': True, 'files': []}

    def check():
        nonlocal revoked
        if revoked:
            revoked = False  # A later check succeeding cannot reopen a revoked delivery.
            return 'cron_delivery_binding_changed'
        return None

    monkeypatch.setattr(AsyncWebClient, 'files_getUploadURLExternal', request_url)
    monkeypatch.setattr(AsyncWebClient, '_upload_file', upload_bytes)
    monkeypatch.setattr(AsyncWebClient, 'files_completeUploadExternal', unexpected_publication)
    monkeypatch.setattr(AsyncWebClient, 'chat_postMessage', unexpected_publication)
    token = delivery_boundary_check.set(check)
    try:
        with pytest.raises(DeliveryRevoked) as rejected:
            asyncio.run(send_slack_platform_delivery(bot_token='synthetic', channel='fixture',
                text=f'確認結果\nMEDIA:{paths[0]}', principal_id='telegram:77'))
    finally:
        delivery_boundary_check.reset(token)
    assert staged == [paths[0].read_bytes()] and not posts
    assert rejected.value.unsent == (str(paths[0]),) and not rejected.value.uncertain


@pytest.mark.parametrize('mode',['unknown','multi_unknown'])
@pytest.mark.parametrize('bound', [False, True], ids=['legacy-path', 'verified-report'])
def test_slack_upload_path_records_acknowledged_prefix_and_does_not_replay(tmp_path,monkeypatch,mode,bound):
    from nullion.slack_app import send_slack_platform_delivery
    from nullion.messaging_adapters import list_platform_delivery_receipts
    runtime,paths=prepared(tmp_path,monkeypatch,count=3)
    original = paths[0].read_bytes()
    options = verified_delivery_options(paths, bound)
    accepted=[];texts=[]
    async def upload(**kw):
        if bound and not accepted:
            paths[0].write_bytes(b'replaced after verification')
        assert kw['filename'] == paths[len(accepted)].name
        accepted.append(Path(kw['file']).read_bytes())
        if mode=='unknown' or len(accepted)==2:raise httpx.ReadTimeout('Accepted before response loss')
        return {'ok':True,'file':{'id':'fixture'}}
    async def post(**kw):texts.append(kw['text']);return {'ok':True,'ts':'fixture'}
    client=SimpleNamespace(files_upload_v2=upload,chat_postMessage=post)
    from slack_sdk.web import async_client
    monkeypatch.setattr(async_client,'AsyncWebClient',lambda **kw:client)
    reply='確認結果\n'+'\n'.join('MEDIA:'+str(p) for p in paths)
    with pytest.raises(UnconfirmedDelivery):
        asyncio.run(send_slack_platform_delivery(bot_token='synthetic',channel='fixture',text=reply,
            principal_id='telegram:77', **options))
    assert len(accepted)==(1 if mode=='unknown' else 2) and len(texts)==1
    assert accepted[0] == original
    receipt=list_platform_delivery_receipts()[0]
    assert receipt['status']=='unknown' and receipt['attachment_count']==int(mode=='multi_unknown')
    assert receipt['delivery_progress']['uncertain_artifacts'] == [str(paths[len(accepted)-1])]


@pytest.mark.parametrize('mode',['unknown','multi_unknown'])
@pytest.mark.parametrize('bound', [False, True], ids=['legacy-path', 'verified-report'])
def test_discord_rest_does_not_replay_accepted_multipart(tmp_path,monkeypatch,mode,bound):
    from nullion.discord_app import send_discord_platform_delivery
    from nullion.messaging_adapters import list_platform_delivery_receipts
    runtime,paths=prepared(tmp_path,monkeypatch,count=3)
    original = paths[0].read_bytes()
    options = verified_delivery_options(paths, bound)
    accepted=[];texts=[]
    async def handle(request):
        assert request.headers['user-agent'].startswith('DiscordBot (https://')
        if request.headers.get('content-type','').startswith('multipart/'):
            if bound and not accepted:
                paths[0].write_bytes(b'replaced after verification')
            body = await request.aread()
            assert paths[len(accepted)].name.encode() in body
            accepted.append(body)
            if mode=='unknown' or len(accepted)==2:raise httpx.ReadTimeout('Lost response',request=request)
        else:
            texts.append(json.loads(await request.aread())['content'])
        return httpx.Response(200,json={'id':'fixture'})
    native_client=httpx.AsyncClient
    monkeypatch.setattr(httpx,'AsyncClient',lambda **kw:native_client(**kw,transport=httpx.MockTransport(handle)))
    with pytest.raises(UnconfirmedDelivery):
        asyncio.run(send_discord_platform_delivery(bot_token='synthetic',channel_id='77',
            text='確認結果\n'+'\n'.join('MEDIA:'+str(p) for p in paths),principal_id='telegram:77', **options))
    assert len(accepted)==(1 if mode=='unknown' else 2) and len(texts)==1
    assert original in accepted[0]
    receipt=list_platform_delivery_receipts()[0]
    assert receipt['status']=='unknown' and receipt['attachment_count']==int(mode=='multi_unknown')
    assert receipt['delivery_progress']['uncertain_artifacts'] == [str(paths[len(accepted)-1])]


def test_discord_sdk_preserves_partial_batch_progress(tmp_path,monkeypatch):
    from nullion.discord_app import _send_discord_reply_files
    runtime,paths=prepared(tmp_path,monkeypatch,count=3)
    # A file object at the external SDK boundary; it exposes actual bytes.
    class File:
        def __init__(self,path,**kw):self.fp=open(path,'rb')
        def close(self):self.fp.close()
    monkeypatch.setitem(sys.modules,'discord',SimpleNamespace(File=File))
    accepted=[]
    async def send(**kw):
        accepted.append(kw['file'].fp.read())
        if len(accepted)==2:raise httpx.ReadTimeout('Lost acknowledgement')
        return SimpleNamespace(message_id=7)
    with pytest.raises(UnconfirmedDelivery) as caught:
        asyncio.run(_send_discord_reply_files(SimpleNamespace(send=send),text='確認結果',paths=tuple(paths)))
    assert len(accepted)==2 and caught.value.confirmed==(str(paths[0]),)
    assert caught.value.uncertain==(str(paths[1]),) and caught.value.unsent==(str(paths[2]),)


def run_adjacent_platform_cron(runtime, channel, paths, send, *, finding='検証した値は7です。'):
    from nullion.cron_delivery import CronRunDeliveryCallbacks, cron_delivery_block_reason, run_cron_delivery_workflow
    from nullion.crons import CronJob
    from nullion.events import make_event
    from nullion.tracker_status import tracker_statuses

    job = CronJob(id='adjacent-transport-fixture', name='確認', task='検証した値を報告。',
                  schedule='* * * * *', delivery_channel=channel, delivery_target='77')

    def execute(job, conversation_id):
        return {
            'text': '\n'.join((finding, *(f'MEDIA:{path}' for path in paths))),
            'artifacts': [str(path) for path in paths],
            'response_fulfilled': True,
            'artifact_delivery_required': bool(paths),
            'artifact_delivery_satisfied': True,
        }

    def record(kind, job, channel, target, conversation_id, **facts):
        runtime.store.add_event(make_event(kind, 'fixture', {'cron_id': job.id, **facts}))

    result = run_cron_delivery_workflow(job, label='Scheduled task', callbacks=CronRunDeliveryCallbacks(
        effective_channel=lambda job: job.delivery_channel,
        delivery_target=lambda job, channel: job.delivery_target,
        run_agent_turn=execute,
        record_event=record,
        block_reason=cron_delivery_block_reason,
        save_web_delivery=lambda *args: False,
        send_platform_delivery=send,
        health_store_path=runtime.checkpoint_path,
    ))
    events = [event.event_type for event in runtime.store.list_events()]
    facts = tracker_statuses(runtime.checkpoint_path, [job])[job.id]
    return result, events, facts


def adjacent_platform_fixture(tmp_path, monkeypatch, channel, *, attachment):
    from nullion.artifacts import artifact_root_for_principal
    from nullion.discord_app import send_discord_platform_delivery
    from nullion.slack_app import send_slack_platform_delivery
    from tests.e2e.test_scheduled_report_completion import setup_runtime

    runtime = setup_runtime(tmp_path, monkeypatch)
    principal = f'{channel}:77'
    paths = []
    if attachment:
        root = Path(artifact_root_for_principal(principal))
        paths.append(make_artifact(root / 'selected.html'))
    send_platform, target_parameter = (
        (send_slack_platform_delivery, 'channel') if channel == 'slack'
        else (send_discord_platform_delivery, 'channel_id')
    )

    def send(job, actual_channel, target, text, **upload_options):
        assert (actual_channel, target) == (channel, '77')
        return asyncio.run(send_platform(bot_token='synthetic', text=text, principal_id=principal,
                                         **{target_parameter: target}, **upload_options))

    return runtime, paths, send


@pytest.mark.parametrize('channel', ['slack', 'discord'])
def test_scheduled_attachment_failure_notice_with_lost_ack_is_not_replayed(tmp_path, monkeypatch, channel):
    from nullion.messaging_adapters import list_platform_delivery_receipts

    runtime, paths, send = adjacent_platform_fixture(tmp_path, monkeypatch, channel, attachment=True)
    uploads = []
    notices = []

    if channel == 'slack':
        from slack_sdk.web import async_client

        async def upload(**kwargs):
            uploads.append(Path(kwargs['file']).read_bytes())
            response = httpx.Response(400, request=httpx.Request('POST', 'https://slack.test/upload'))
            response.raise_for_status()

        async def post(**kwargs):
            notices.append(kwargs['text'])
            if len(notices) == 1:
                raise httpx.ReadTimeout('The failure notice was accepted before the response was lost')
            return {'ok': True, 'ts': 'duplicate'}

        client = SimpleNamespace(files_upload_v2=upload, chat_postMessage=post)
        monkeypatch.setattr(async_client, 'AsyncWebClient', lambda **kwargs: client)
    else:
        async def handle(request):
            body = await request.aread()
            if request.headers.get('content-type', '').startswith('multipart/'):
                uploads.append(body)
                return httpx.Response(400, json={'message': 'Rejected upload'})
            notices.append(json.loads(body)['content'])
            if len(notices) == 1:
                raise httpx.ReadTimeout('The failure notice was accepted before the response was lost', request=request)
            return httpx.Response(200, json={'id': 'duplicate'})

        native_client = httpx.AsyncClient
        monkeypatch.setattr(httpx, 'AsyncClient',
                            lambda **kwargs: native_client(**kwargs, transport=httpx.MockTransport(handle)))

    result, events, facts = run_adjacent_platform_cron(runtime, channel, paths, send)
    assert len(uploads) == 1 and paths[0].read_bytes() in uploads[0], (result, events, notices)
    assert len(notices) == 1 and 'attach' in notices[0].casefold(), notices
    assert result['cron_delivery_status'] == 'unknown' and result['cron_user_output_delivered'] is False
    assert result['cron_delivery_progress']['unsent_artifacts'] == [str(paths[0])]
    assert result['cron_delivery_progress']['uncertain_artifacts'] == []
    assert 'cron.delivery.unknown' in events and 'cron.delivery.retry' not in events
    assert facts['consecutive_failures'] == 0 and facts['last_delivery_succeeded'] is False
    receipt, = list_platform_delivery_receipts()
    assert receipt['status'] == 'unknown' and receipt['delivery_progress'] == result['cron_delivery_progress']


@pytest.mark.parametrize('mode', ['sent-text', 'sent-attachment', 'unknown-text'])
def test_scheduled_discord_preserves_transport_result_through_client_cleanup(tmp_path, monkeypatch, mode):
    from nullion.messaging_adapters import list_platform_delivery_receipts

    runtime, paths, send = adjacent_platform_fixture(tmp_path, monkeypatch, 'discord',
                                                     attachment=mode == 'sent-attachment')
    texts = []
    uploads = []

    async def handle(request):
        body = await request.aread()
        if request.headers.get('content-type', '').startswith('multipart/'):
            uploads.append(body)
        else:
            texts.append(json.loads(body)['content'])
            if mode == 'unknown-text' and len(texts) == 1:
                raise httpx.ReadTimeout('The report was accepted before the response was lost', request=request)
        return httpx.Response(200, json={'id': 'fixture'})

    class FailingCleanupClient(httpx.AsyncClient):
        async def __aexit__(self, *args):
            await super().__aexit__(*args)
            raise OSError('REST client failed to close')

    monkeypatch.setattr(httpx, 'AsyncClient',
                        lambda **kwargs: FailingCleanupClient(**kwargs, transport=httpx.MockTransport(handle)))

    result, events, facts = run_adjacent_platform_cron(runtime, 'discord', paths, send)
    receipts = list_platform_delivery_receipts()
    if mode == 'unknown-text':
        assert result['cron_delivery_status'] == 'unknown'
        assert len(texts) == 2 and '検証した値は7です。' in texts[0] and 'may still arrive' in texts[1]
        assert receipts[1]['status'] == 'unknown' and 'cron.delivery.unknown' in events
    else:
        assert result['cron_delivery_status'] == 'sent' and 'cron.delivery.sent' in events
        receipt, = receipts
        assert receipt['status'] == 'succeeded'
        if paths:
            assert len(uploads) == 1 and paths[0].read_bytes() in uploads[0] and texts == []
        else:
            assert len(texts) == 1 and '検証した値は7です。' in texts[0]
    assert 'cron.delivery.retry' not in events and 'cron.delivery.failed' not in events
    assert facts['last_delivery_succeeded'] is True and facts['consecutive_failures'] == 0


@pytest.mark.parametrize('channel,limit', [('discord', 1900), ('slack', 39000)])
@pytest.mark.parametrize('case', ['message', 'file', 'timeout', 'rate-limit'])
def test_long_reports_preserve_text_order_and_file_bytes(tmp_path, monkeypatch, channel, limit, case):
    runtime, paths, send = adjacent_platform_fixture(tmp_path, monkeypatch, channel, attachment=case != 'message')
    delivered, uploads = [], []
    finding = '先頭\n' + '根拠' * (limit // 2) + '\n末尾'

    limited = []
    def accept(text):
        if case == 'rate-limit' and len(delivered) == 1 and not limited:
            limited.append(text)
            httpx.Response(429, headers={'Retry-After': '0.01'},
                           request=httpx.Request('POST', 'https://adapter.test/')).raise_for_status()
        delivered.append(text)
        if case == 'timeout' and len(delivered) == 2:
            raise httpx.ReadTimeout('Connection dropped after the second part')

    if channel == 'slack':
        from slack_sdk.web import async_client
        async def message(**kw):
            accept(kw['text'])
            return {'ok': True, 'ts': str(len(delivered))}
        async def upload(**kw):
            uploads.append(Path(kw['file']).read_bytes())
            assert not kw.get('initial_comment')
            return {'ok': True, 'file': {'id': 'file'}}
        monkeypatch.setattr(async_client, 'AsyncWebClient',
            lambda **_: SimpleNamespace(chat_postMessage=message, files_upload_v2=upload))
    else:
        async def handle(request):
            body = await request.aread()
            if request.headers.get('content-type', '').startswith('multipart/'):
                assert '先頭'.encode() not in body
                uploads.append(body)
            else:
                accept(json.loads(body)['content'])
            return httpx.Response(200, json={'id': str(len(delivered))})
        original = httpx.AsyncClient
        monkeypatch.setattr(httpx, 'AsyncClient',
                            lambda **kw: original(**kw, transport=httpx.MockTransport(handle)))
    result, events, facts = run_adjacent_platform_cron(runtime, channel, paths, send, finding=finding)
    assert all(len(part) <= limit for part in delivered)
    if case == 'rate-limit':
        assert limited == delivered[1:2]
    text = ''.join(delivered)
    assert text.count('先頭') == 1 and text.count('末尾') == 1, [len(v) for v in delivered]
    assert text.count('根拠') == limit // 2
    assert len(uploads) == len(paths) and all(p.read_bytes() in body for p, body in zip(paths, uploads))
    assert 'cron.delivery.retry' not in events
    # This status tracks whether any output reached the user. A confirmed
    # prefix and the complete file do not prove the final text arrived.
    assert facts['last_delivery_succeeded']
    if case == 'timeout':
        assert result['cron_delivery_status'] == 'unknown'
        progress = result['cron_delivery_progress']
        assert progress['partial_text'] and progress['any_output_confirmed']
        assert not progress['confirmed_text'] and progress['message_ids']
        assert 'cron.delivery.sent' not in events
    else:
        assert 'cron.delivery.sent' in events


def test_scheduled_slack_splits_after_escaping_links_before_upload(tmp_path, monkeypatch):
    from slack_sdk.web import async_client

    runtime, paths, send = adjacent_platform_fixture(tmp_path, monkeypatch, 'slack', attachment=True)
    delivered, uploads = [], []
    link = '[A&B](https://example.org/catalog)'
    finding = ' '.join([link] * (38300 // (len(link)+1)))
    assert len(finding) < 39000

    async def message(**kw):
        delivered.append(kw['text'])
        return {'ok': True, 'ts': str(len(delivered))}

    async def upload(**kw):
        uploads.append(Path(kw['file']).read_bytes())
        assert not kw.get('initial_comment')
        return {'ok': True, 'file': {'id': 'file'}}

    monkeypatch.setattr(async_client, 'AsyncWebClient',
        lambda **_: SimpleNamespace(chat_postMessage=message, files_upload_v2=upload))
    result, _, _ = run_adjacent_platform_cron(runtime, 'slack', paths, send, finding=finding)
    assert result['cron_delivery_status'] == 'sent', (result.get('cron_delivery_progress'), len(delivered))
    assert len(delivered) >= 2 and all(len(part) <= 39000 for part in delivered)
    assert sum(part.count('<https://example.org/catalog|A&amp;B>') for part in delivered) == finding.count(link)
    assert uploads == [p.read_bytes() for p in paths]
