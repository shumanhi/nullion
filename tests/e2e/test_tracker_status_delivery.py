"""Real API, SQLite, notification worker, platform adapter and rendered Web UI."""
from tests.workflow_provider_protocol import workflow_provider_reply
from datetime import datetime, timedelta, timezone
import json
import os
from pathlib import Path
import sqlite3
import sys
from threading import Event, Thread
import time
from types import SimpleNamespace

import pytest

pytestmark = pytest.mark.skipif(os.environ.get('NULLION_RUN_E2E')!='1',reason='Docker E2E only')


def setup(tmp_path,monkeypatch,provider=None):
    from nullion import crons, chat_store
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.runtime import bootstrap_persistent_runtime
    from nullion.tools import ToolRegistry
    from nullion.web_app import create_app
    monkeypatch.setenv('NULLION_HOME',str(tmp_path/'home'))
    monkeypatch.setenv('NULLION_ENV_FILE',str(tmp_path/'missing.env'))
    monkeypatch.setenv('NULLION_DATA_DIR',str(tmp_path/'data'))
    monkeypatch.setenv('NULLION_MEMORY_ENABLED','false')
    db=tmp_path/'runtime.db';monkeypatch.setattr(crons,'_RUNTIME_DB_PATH',db)
    runtime=bootstrap_persistent_runtime(db)
    monkeypatch.setattr(chat_store, "_store", chat_store.ChatStore(tmp_path/"chat-history.db"))
    app=create_app(runtime=runtime,registry=ToolRegistry(filesystem_allowed_roots=(tmp_path,)),
                   orchestrator=AgentOrchestrator(model_client=provider) if provider else None)
    return app,runtime,db


def add(client,name='Aviso',channel='web',target='web:fixture'):
    response=client.post('/api/crons',json={'name':name,'task':'Comprueba la condición y avisa solo si se verifica.',
        'schedule':'0 9 * * *','delivery_channel':channel,'delivery_target':target,
        'artifact_delivery_options':{'alert_delivery_mode':'verified_matches_only','tracker_health_notifications':True}})
    assert response.status_code==200,response.text
    from nullion.crons import get_cron
    return get_cron(response.json()['job']['id'])


@pytest.mark.parametrize(('result', 'expected_outcome'), [
    ({'suspended_for_approval': True}, 'waiting_for_approval'),
    ({'execution_outcome': {'execution_succeeded': True}, 'response_fulfilled': True,
      'cron_alert_delivery_decision': 'send', 'cron_alert_delivery_reason': 'verified_match'}, 'match'),
    ({'cron_report_partial': True, 'cron_delivery_status': 'partial_success',
      'response_fulfilled': False}, 'incomplete'),
    ({'cron_delivery_failed': True, 'cron_delivery_status': 'unknown'}, 'delivery_failed'),
])
def test_late_terminal_receipt_replaces_interruption_in_real_status_api(
        tmp_path, monkeypatch, result, expected_outcome):
    from fastapi.testclient import TestClient
    from nullion.cron_scheduler_state import connection, scheduled_token
    from nullion.crons import load_crons
    from nullion.tracker_status import start_check, finish_check, tracker_statuses
    app, runtime, db = setup(tmp_path, monkeypatch)
    now = datetime.now(timezone.utc)
    with TestClient(app) as client:
        j = add(client, name='期限の確認')
        token = 'fixture:expired-worker'
        with connection(db) as conn:
            conn.execute('INSERT INTO cron_execution_leases VALUES (?,?,?)',
                (j.id, token, (now - timedelta(minutes=1)).isoformat()))
        with scheduled_token(token):
            start_check(db, j, 'delayed-persistence', now=now - timedelta(minutes=5))
        assert tracker_statuses(db, [j], now=now)[j.id]['last_outcome'] == 'interrupted'
        finish_check(db, j, 'delayed-persistence', result, now=now)
        status = next(row['tracker_status'] for row in client.get('/api/crons').json() if row['id'] == j.id)
        assert status['last_outcome'] == expected_outcome
        assert status['consecutive_failures'] == 0
        assert app.state.tracker_status_tick(load_crons(refresh_next_runs=False), now) == 0



@pytest.mark.parametrize('notice_only', [False, True])
def test_publication_prepared_after_claim_suppresses_interruption_notice(tmp_path, monkeypatch, notice_only):
    from fastapi.testclient import TestClient
    from nullion.cron_scheduler_state import connection, scheduled_token
    from nullion.tracker_status import dispatch_tracker_updates, start_check
    from nullion.web_cron_publication import WebCronPublication, web_cron_failure_notice_id, web_cron_publication_pending

    app, runtime, db = setup(tmp_path, monkeypatch)
    now = datetime.now(timezone.utc)
    with TestClient(app) as client:
        job = add(client, name='期限の確認')
        token = 'fixture:expired-worker'
        run_id = 'late-publication'
        with connection(db) as conn:
            conn.execute('INSERT INTO cron_execution_leases VALUES (?,?,?)',
                         (job.id, token, (now - timedelta(minutes=1)).isoformat()))
        with scheduled_token(token):
            start_check(db, job, run_id, now=now - timedelta(minutes=5))

        publication = WebCronPublication(runtime, db, lambda *args: None, lambda *args: [])
        publication_id = web_cron_failure_notice_id(run_id) if notice_only else run_id
        with publication.outbox.claim(publication_id) as acquired:
            assert acquired

            def current_jobs():
                publication.outbox.enqueue(publication_id, {'status': 'pending', 'cron_id': job.id})
                return [job]

            assert dispatch_tracker_updates(
                db, [job], resolve_route=lambda job: ('web', 'web:fixture'),
                send=lambda *args: pytest.fail('An interruption notice would precede the report'),
                now=now, current_jobs=current_jobs,
            ) == 0
            assert web_cron_publication_pending(db, run_id=run_id) is True
            history = client.get('/api/chat/history/web:fixture').json()['messages']
            assert not history


@pytest.mark.parametrize('mode', ['pending', 'legacy_unknown', 'route_changed'])
def test_deferred_web_timeout_notice_settles_its_original_run_once(tmp_path, monkeypatch, mode):
    from fastapi.testclient import TestClient
    from nullion import crons
    from nullion.chat_store import get_chat_store
    from nullion.cron_delivery import _notify_cron_terminal_failure
    from nullion.cron_scheduler_state import connection, scheduled_token
    from nullion.tracker_status import finish_check, start_check, tracker_statuses
    from nullion.web_cron_publication import WebCronPublication, web_cron_failure_notice_id, web_cron_publication_pending

    recover_due = WebCronPublication.recover_due
    monkeypatch.setattr(WebCronPublication, 'recover_due', lambda self: None)
    monkeypatch.setattr(crons.CronScheduler, 'start', lambda self: None)
    app, runtime, db = setup(tmp_path, monkeypatch)
    now = datetime.now(timezone.utc)
    run_id = 'notice-parent-run'
    publication_id = web_cron_failure_notice_id(run_id)
    conv_id = 'web:fixture'

    with TestClient(app) as client:
        job = add(client, name='期限の確認')
        token = 'fixture:expired-worker'
        with connection(db) as conn:
            conn.execute('INSERT INTO cron_execution_leases VALUES (?,?,?)',
                         (job.id, token, (now - timedelta(minutes=1)).isoformat()))
        with scheduled_token(token):
            start_check(db, job, run_id, now=now - timedelta(minutes=5))
        get_chat_store().save_message(conv_id, 'user', 'Confirma el resultado.')
        publication = WebCronPublication(runtime, db, lambda *args, **kwargs: None, lambda *args: [])

        def publish(job, conversation, target, text, artifacts, result, **options):
            return publication.prepare(job, conversation, target, text, text, artifacts, result, **options)

        result = {'reason': 'cron_run_model_timeout', 'cron_delivery_status': 'failed',
                  'cron_delivery_failed': True, 'cron_run_failed': True, 'response_fulfilled': False}
        with sqlite3.connect(get_chat_store()._path) as blocked_history:
            blocked_history.execute('BEGIN IMMEDIATE')
            _notify_cron_terminal_failure(job, 'web', conv_id, conv_id, 'Scheduled task', result,
                                          SimpleNamespace(publish_web_delivery=publish), run_id=run_id)
            assert result['cron_web_publication_pending'] is True
            record = publication.outbox.get(publication_id)
            assert record['status'] == 'pending' and web_cron_publication_pending(db, run_id=run_id) is True
            assert publication._prepared_payload(record)['parent_run_id'] == run_id

            if mode == 'legacy_unknown':
                payload = publication._prepared_payload(record)
                del payload['parent_run_id']
                record['prepared'] = publication._cipher().encrypt(json.dumps(payload).encode()).decode('ascii')
                finish_check(db, job, run_id, {**result, 'cron_failure_notice_pending': True}, now=now)
            publication.outbox.put(publication_id, {**record, 'retry_at': 0})
            assert app.state.tracker_status_tick(crons.load_crons(refresh_next_runs=False), now) == 0
            status = tracker_statuses(db, [job], now=now)[job.id]
            assert status['last_outcome'] == ('delivery_failed' if mode == 'legacy_unknown' else None)
            assert status['consecutive_failures'] == 0
            blocked_history.rollback()

        if mode == 'route_changed':
            response = client.patch(f'/api/crons/{job.id}', json={'delivery_target': 'web:changed'})
            assert response.status_code == 200, response.text
        # A fresh publisher instance can settle the stored notice without rerunning the job.
        restarted = WebCronPublication(runtime, db, lambda *args, **kwargs: None, lambda *args: [])
        recover_due(restarted)
        recover_due(restarted)
        sent = mode != 'route_changed'
        assert restarted.outbox.get(publication_id)['status'] == ('published' if sent else 'failed_terminal')
        assert web_cron_publication_pending(db, run_id=run_id) is False
        status = tracker_statuses(db, [job])[job.id]
        assert status['last_outcome'] == 'delivery_failed'
        assert status['last_delivery_succeeded'] is sent
        assert status['consecutive_failures'] == (0 if sent else 1)
        assert app.state.tracker_status_tick(crons.load_crons(refresh_next_runs=False), now) == 0
        visible = client.get(f'/api/chat/history/{conv_id}').json()['messages']
        notices = [message for message in visible if message['role'] == 'bot']
        assert len(notices) == int(sent)
        if sent:
            assert notices[0]['metadata']['web_publication_id'] == f'cron-web-{publication_id}'
            assert next(row for row in client.get('/api/crons').json() if row['id'] == job.id)['tracker_status'] == status
        assert not client.get('/api/chat/history/web:changed').json()['messages']


@pytest.mark.parametrize(('mode', 'status', 'send_count'), [
    ('unchanged', 'sent', 1),
    ('unresolved_target', 'failed', 0),
    ('retargeted', 'failed', 0),
    ('deleted', 'failed', 0),
    ('stopped_during_preparation', 'cancelled', 0),
    ('stopped_before_retry', 'cancelled', 1),
    ('retargeted_after_unknown', 'unknown', 1),
])
def test_scheduled_messaging_revalidates_target_and_stop_at_send_boundary(tmp_path, monkeypatch, mode, status, send_count):
    from fastapi.testclient import TestClient
    from nullion import crons
    from nullion.cron_delivery import CronRunDeliveryCallbacks, run_cron_delivery_workflow
    from nullion.cron_scheduler_state import load_job
    from nullion.delivery_acknowledgement import UnconfirmedDelivery
    from nullion.tracker_status import tracker_statuses

    monkeypatch.setattr(crons.CronScheduler, 'start', lambda self: None)
    app, _, db = setup(tmp_path, monkeypatch)
    stop = Event()
    calls = []
    events = []
    private_text = 'Informe privado 4079.'
    target = '771'
    next_target = '772'
    artifact = tmp_path / 'private-report.txt'
    artifact.write_text(private_text)
    attachments = [] if mode == 'stopped_before_retry' else [str(artifact)]

    with TestClient(app) as client:
        job = add(client, channel='telegram', target=target)

        def retarget():
            response = client.patch(f'/api/crons/{job.id}', json={'delivery_target': next_target})
            assert response.status_code == 200, response.text

        def prepare(_result, _text, _paths):
            if mode == 'retargeted':
                retarget()
            elif mode == 'deleted':
                response = client.delete(f'/api/crons/{job.id}')
                assert response.status_code == 200, response.text
            elif mode == 'stopped_during_preparation':
                stop.set()
            return None

        def record(event, *_args, **_meta):
            events.append(event)
            if mode == 'stopped_before_retry' and event == 'cron.delivery.retry':
                stop.set()

        def send(_, channel, delivery_target, text, **options):
            calls.append((channel, delivery_target, text))
            if mode == 'stopped_before_retry':
                return False
            if mode == 'retargeted_after_unknown':
                retarget()
                raise UnconfirmedDelivery(uncertain=attachments)
            return True

        callbacks = CronRunDeliveryCallbacks(
            effective_channel=lambda j: j.delivery_channel,
            delivery_target=lambda j, _: '' if mode == 'unresolved_target' else j.delivery_target,
            run_agent_turn=lambda *_: {'text': private_text, 'artifacts': attachments, 'response_fulfilled': True},
            record_event=record, block_reason=prepare, save_web_delivery=lambda *_: pytest.fail('Delivery was rerouted'),
            send_platform_delivery=send, health_store_path=db, load_current_job=lambda job_id: load_job(db, job_id),
        )
        result = run_cron_delivery_workflow(job, label='Scheduled task', callbacks=callbacks, cancellation_checker=stop.is_set)

    assert result['cron_delivery_status'] == status
    assert len(calls) == send_count
    assert all(channel == 'telegram' and sent_to == target and private_text in text for channel, sent_to, text in calls)
    tracker = tracker_statuses(db, [job])[job.id]
    if status == 'failed':
        assert result['reason'] == ('cron_delivery_binding_unavailable' if mode == 'unresolved_target'
                                    else 'cron_delivery_binding_changed')
        assert result['artifacts'] == [] and private_text not in result['text']
        assert events.count('cron.delivery.failed') == 1
    elif status == 'cancelled':
        assert result['execution_outcome']['status'] == 'cancelled'
        assert result['reason'] == 'stopped_by_user' and result['artifacts'] == []
        assert tracker['last_outcome'] == 'cancelled' and tracker['consecutive_failures'] == 0
        assert events.count('cron.delivery.cancelled') == 1
    elif status == 'unknown':
        assert result['cron_delivery_progress']['uncertain_artifacts'] == attachments
        assert result['cron_user_output_delivered'] is False
        assert tracker['consecutive_failures'] == 0


def record(db,j,kind,when):
    from nullion.tracker_status import start_check,finish_check
    run_id=j.id+':'+when.isoformat()
    start_check(db,j,run_id,now=when)
    result=({'cron_report_failed':True,'response_fulfilled':False} if kind=='incomplete' else
        {'execution_outcome':{'execution_succeeded':True},'response_fulfilled':True,
         'cron_alert_delivery_decision':'silent','cron_alert_delivery_reason':'no_verified_match'})
    finish_check(db,j,run_id,result,now=when+timedelta(seconds=1))


def test_doctor_keeps_delivered_partial_visible_without_sending_a_generic_alert(tmp_path, monkeypatch):
    from fastapi.testclient import TestClient
    from nullion.chat_store import get_chat_store
    from nullion.crons import load_crons
    from nullion.tracker_status import finish_check, start_check, tracker_statuses

    app, runtime, db = setup(tmp_path, monkeypatch)
    now = datetime.now(timezone.utc)
    with TestClient(app) as client:
        from nullion.crons import get_cron
        response = client.post('/api/crons', json={'name': '朝の報告', 'task': '朝の報告を作成してください。',
            'schedule': '0 9 * * 1-5', 'delivery_channel': 'web', 'delivery_target': 'web:fixture'})
        assert response.status_code == 200, response.text
        job = get_cron(response.json()['job']['id'])
        for index in range(3):
            when = now - timedelta(seconds=120 - index * 20)
            run_id = f'partial-{index}'
            start_check(db, job, run_id, now=when)
            finish_check(db, job, run_id, {'response_fulfilled': False, 'cron_report_partial': True,
                'execution_outcome': {'status': 'partially_succeeded', 'execution_succeeded': False,
                                      'delivery_succeeded': True}}, now=when + timedelta(seconds=1))

        facts = tracker_statuses(db, [job], now=now)[job.id]
        assert facts['last_issue'] == 'partial_delivered'
        assert facts['last_delivery_succeeded'] is True and facts['last_success_at'] is None
        assert facts['consecutive_failures'] == 0
        assert app.state.tracker_status_tick(load_crons(refresh_next_runs=False), now) == 0
        assert not get_chat_store().load_messages('web:fixture', limit=50)
        assert not runtime.store.list_doctor_actions()

        for index in range(3):
            when = now + timedelta(seconds=1 + index * 3)
            run_id = f'delivery-failed-{index}'
            start_check(db, job, run_id, now=when)
            finish_check(db, job, run_id, {'cron_delivery_failed': True},
                         now=when + timedelta(seconds=1))
            assert app.state.tracker_status_tick(load_crons(refresh_next_runs=False),
                                                when + timedelta(seconds=2)) == 1  # A daily report tells each failed run.
        notice = get_chat_store().load_messages('web:fixture', limit=50)[-1]['text']
        assert 'The result could not be delivered.' in notice


def test_real_worker_delivers_failure_and_verified_recovery_to_web(tmp_path,monkeypatch):
    import sqlite3
    from fastapi.testclient import TestClient
    from nullion.crons import load_crons
    from nullion.chat_store import get_chat_store
    from nullion.runtime_persistence import load_runtime_store
    app,runtime,db=setup(tmp_path,monkeypatch)
    now=datetime.now(timezone.utc)
    with TestClient(app) as client:
        j=add(client,name='確認')
        assert app.state.tracker_status_tick(load_crons(refresh_next_runs=False),now)==0
        record(db,j,'incomplete',now-timedelta(seconds=1))
        assert app.state.tracker_status_tick(load_crons(refresh_next_runs=False),now)==1
        assert app.state.tracker_status_tick(load_crons(refresh_next_runs=False),now+timedelta(days=1))==0
        actions=runtime.store.list_doctor_actions()
        assert len(actions)==1 and actions[0]['status']=='pending'
        record(db,j,'no_match',now+timedelta(days=1,seconds=1))
        recovered = now+timedelta(days=1,seconds=3)
        with sqlite3.connect(db) as conn:
            notice_key,pending_recovery = conn.execute(
                "SELECT notice_key,payload FROM cron_tracker_notices WHERE notice_key LIKE '%:doctor:recovery:%'"
            ).fetchone()
        assert app.state.tracker_status_tick(load_crons(refresh_next_runs=False),recovered)==1
        assert app.state.tracker_status_tick(load_crons(refresh_next_runs=False),recovered+timedelta(minutes=5))==0
        assert runtime.store.list_doctor_actions()[0]['status']=='cancelled'
        history=get_chat_store().load_messages('web:fixture',limit=50)
        assert len(history)==2
        assert any('could not finish its last check' in message['text'] and '確認' in message['text'] for message in history)
        assert any('確認' in message['text'] and 'works again' in message['text']
                   and 'Nothing met the saved conditions.' in message['text'] for message in history)
        from nullion.saved_history import saved_events
        events=saved_events(load_runtime_store(db),'cron.tracker_status.sent')
        assert [e.payload['notification_kind'] for e in events]==['failure','recovery']
        # Web committed the visible message before the worker could record its acknowledgement.
        get_chat_store().save_message('web:fixture','user','確認しました')
        with sqlite3.connect(db) as conn:
            conn.execute("UPDATE cron_tracker_notices SET payload=? WHERE notice_key=?", (pending_recovery,notice_key))
        assert app.state.tracker_status_tick(load_crons(refresh_next_runs=False),recovered+timedelta(minutes=6))==1
        history=client.get('/api/chat/history/web%3Afixture').json()['messages']
        recoveries=[message for message in history if 'works again' in message['text']]
        assert len(recoveries)==1
        assert recoveries[0]['metadata']['web_publication_id'].startswith('doctor-cron-')


def test_rotated_failure_streak_does_not_send_old_notice(tmp_path, monkeypatch):
    from fastapi.testclient import TestClient
    from nullion.tracker_status import dispatch_tracker_updates

    app, _, db = setup(tmp_path, monkeypatch)
    now = datetime.now(timezone.utc)
    with TestClient(app) as client:
        job = add(client, name='障害の確認')
        for index in range(3):
            record(db, job, 'incomplete', now-timedelta(minutes=5, seconds=5-index))
        deliveries = []

        def rotate_streak():
            record(db, job, 'no_match', now-timedelta(minutes=2))
            for index in range(3):
                record(db, job, 'incomplete', now-timedelta(seconds=30-index*5))
            return [job]

        def send(job, channel, target, text, kind, notice_id):
            deliveries.append((kind, text))
            return True

        args = {"resolve_route": lambda job: ("web", "web:fixture"), "send": send, "now": now}
        assert dispatch_tracker_updates(db, [job], current_jobs=rotate_streak, **args) == 0
        observed = []

        def observe(job, status, notice, scope):
            assert deliveries, "Doctor bookkeeping must not delay delivery"
            observed.append(notice.kind)

        assert dispatch_tracker_updates(db, [job], observe=observe, **args) == 1
        assert dispatch_tracker_updates(db, [job], **args) == 0
        assert len(deliveries) == 1 and deliveries[0][0] == "failure"
        assert observed == ["failure"]


def test_notice_refreshes_active_check_and_doctor_does_not_reopen_after_recovery(tmp_path, monkeypatch):
    from fastapi.testclient import TestClient
    from nullion.doctor_crons import sync_cron_doctor_action
    from nullion.tracker_status import dispatch_tracker_updates, finish_check, start_check

    app, runtime, db = setup(tmp_path, monkeypatch)
    now = datetime.now(timezone.utc)
    with TestClient(app) as client:
        job = add(client, name='障害の確認')
        for index in range(3):
            record(db, job, 'incomplete', now-timedelta(seconds=30-index*5))
        deliveries = []

        def current_jobs():
            start_check(db, job, 'fresh-check', now=now-timedelta(seconds=2))
            return [job]

        def send(job, channel, target, text, kind, notice_id):
            deliveries.append(text)
            return True

        assert dispatch_tracker_updates(db, [job], resolve_route=lambda j: ("web", "web:fixture"),
            send=send, now=now, current_jobs=current_jobs,
            observe=lambda j, facts, notice, scope: sync_cron_doctor_action(runtime, j, facts, notice, scope=scope)) == 0
        finish_check(db, job, 'fresh-check', {'response_fulfilled': True,
            'execution_outcome': {'execution_succeeded': True}, 'cron_alert_delivery_decision': 'silent',
            'cron_alert_delivery_reason': 'no_verified_match'}, now=now)
        assert app.state.tracker_status_tick([job], now + timedelta(seconds=1)) == 0
        assert not deliveries and not runtime.store.list_doctor_actions()


@pytest.mark.parametrize('timeout',[True,False])
def test_report_review_outage_keeps_diagnostics_without_a_doctor_alert(tmp_path,monkeypatch,timeout):
    from fastapi.testclient import TestClient
    from nullion.crons import load_crons
    from nullion.tracker_status import start_check,finish_check
    app,runtime,db=setup(tmp_path,monkeypatch);now=datetime.now(timezone.utc)
    with TestClient(app) as client:
        j=add(client,name='資料の報告')
        patch=client.patch('/api/crons/'+j.id,json={'artifact_delivery_options':{
            'alert_delivery_mode':'report_each_run','tracker_health_notifications':True}})
        assert patch.status_code==200
        from nullion.crons import get_cron
        j=get_cron(j.id)
        for index in range(12):
            when=now-timedelta(seconds=120-index*5);identity=str(index)
            start_check(db,j,identity,now=when)
            finish_check(db,j,identity,{'response_fulfilled':False,
                'cron_source_verification_required':True,'cron_source_verification_satisfied':False,
                'response_presentation':{'outcome_review_status':'unavailable','outcome_review_timeout':timeout},
                'execution_outcome':{'execution_succeeded':False,'delivery_succeeded':True}},now=when+timedelta(seconds=1))
        assert app.state.tracker_status_tick(load_crons(refresh_next_runs=False),now)==0
        messages=client.get('/api/chat/history/web%3Afixture?sync_runtime=1').json()['messages']
        assert not messages
        status=client.get('/api/crons').json()[0]['tracker_status']
        assert status['consecutive_failures']==0 and status['last_success_at'] is None
        assert status['last_issue']==('review_timeout' if timeout else 'review_unavailable')
        assert not runtime.store.list_doctor_actions()



@pytest.mark.parametrize('emoji_level', ['minimal', 'none'])
def test_tracker_notification_uses_actual_telegram_formatter_and_receipt(tmp_path,monkeypatch,emoji_level):
    from fastapi.testclient import TestClient
    from nullion import config, web_app
    from nullion.config import NullionSettings,TelegramSettings
    from nullion.crons import load_crons
    from nullion.preferences import save_preferences
    deliveries=[]
    class Bot:
        def __init__(self,*a,**kw):pass
        async def __aenter__(self):return self
        async def __aexit__(self,*a):pass
        async def send_message(self,chat_id,text,**kw):
            deliveries.append((str(chat_id),text,kw));return SimpleNamespace(message_id=len(deliveries))
        async def send_document(self,*a,**kw):raise AssertionError('Tracker status must not attach files')
    import telegram as telegram_sdk
    monkeypatch.setattr(telegram_sdk, "Bot", Bot)
    settings=NullionSettings(doctor_enabled=False,telegram=TelegramSettings(bot_token='12345:synthetic'))
    monkeypatch.setattr(config,'load_settings',lambda *a,**kw:settings)
    monkeypatch.setattr(web_app,'load_settings',lambda *a,**kw:settings)
    app,runtime,db=setup(tmp_path,monkeypatch);now=datetime.now(timezone.utc)
    save_preferences({'emoji_level':emoji_level})
    with TestClient(app) as client:
        j=add(client,name='Condition <neutral>',channel='telegram',target='4242')
        for i in range(3):record(db,j,'incomplete',now-timedelta(seconds=120-i*5))
        from nullion.tracker_status import finish_check, start_check
        assert app.state.tracker_status_tick(load_crons(refresh_next_runs=False),now)==1
        assert len(deliveries)==1 and deliveries[0][0]=='4242'
        assert ('❌' in deliveries[0][1]) is (emoji_level == 'minimal')
        assert '✅' not in deliveries[0][1]
        assert 'last 3 checks' in deliveries[0][1]
        assert 'Next scheduled check' in deliveries[0][1]
        assert app.state.tracker_status_tick(load_crons(refresh_next_runs=False),now+timedelta(seconds=1))==0
        assert deliveries[0][2]['parse_mode']=='HTML'
        assert '&lt;neutral&gt;' in deliveries[0][1]
        start_check(db,j,'next-attempt',now=now+timedelta(seconds=1))
        assert client.get('/api/crons').json()[0]['tracker_status']['state']=='running'
        finish_check(db,j,'next-attempt',{'response_fulfilled':True,
            'execution_outcome':{'execution_succeeded':True},
            'cron_alert_delivery_decision':'silent','cron_alert_delivery_reason':'no_verified_match'},
            now=now+timedelta(seconds=2))
        assert app.state.tracker_status_tick(load_crons(refresh_next_runs=False),now+timedelta(seconds=3))==1
        assert app.state.tracker_status_tick(load_crons(refresh_next_runs=False),now+timedelta(minutes=6))==0
        assert len(deliveries)==2 and deliveries[1][0]=='4242'
        assert ('🩺' in deliveries[1][1]) is (emoji_level == 'minimal')
        assert ('✅' in deliveries[1][1]) is (emoji_level == 'minimal')
        assert '❌' not in deliveries[1][1] and '&lt;neutral&gt;' in deliveries[1][1]
        assert 'works again' in deliveries[1][1] and 'Nothing met the saved conditions.' in deliveries[1][1]
        visible = client.get('/api/crons').json()[0]['tracker_status']
        assert visible['consecutive_failures']==0 and visible['last_outcome']=='no_match'
        receipts=[json.loads(line) for line in (tmp_path/'data/delivery_receipts.jsonl').read_text().splitlines()]
        assert receipts[-1]['status']=='succeeded' and receipts[-1]['channel']=='telegram'
        assert not receipts[-1].get('attachment_paths')

        from nullion.cron_scheduler_state import connection, scheduled_token

        token = 'fixture:expired-worker'
        with connection(db) as conn:
            conn.execute('INSERT INTO cron_execution_leases VALUES (?,?,?)',
                         (j.id, token, (now + timedelta(minutes=9)).isoformat()))
        with scheduled_token(token):
            start_check(db, j, 'interrupted-check', now=now + timedelta(minutes=5))
        assert app.state.tracker_status_tick(load_crons(refresh_next_runs=False), now + timedelta(minutes=10)) == 1
        assert app.state.tracker_status_tick(load_crons(refresh_next_runs=False), now + timedelta(minutes=11)) == 0
        assert len(deliveries) == 3
        interrupted_text = deliveries[-1][1]
        assert 'Scheduled task interrupted' in interrupted_text
        assert 'No completed report could be confirmed' in interrupted_text
        assert ('❌' in interrupted_text) is (emoji_level == 'minimal')
        assert '✅' not in interrupted_text
        interrupted = client.get('/api/crons').json()[0]['tracker_status']
        assert interrupted['last_outcome'] == 'interrupted' and interrupted['consecutive_failures'] == 0


def test_lost_terminal_notice_acknowledgement_does_not_create_a_no_output_streak(tmp_path, monkeypatch):
    import asyncio
    import sqlite3

    import httpx
    import telegram
    from fastapi.testclient import TestClient

    from nullion.cron_delivery import CronRunDeliveryCallbacks, run_cron_delivery_workflow
    from nullion.crons import get_cron
    from nullion.telegram_entrypoint import _send_operator_telegram_delivery

    accepted = []

    class Bot:
        def __init__(self, *args, **kwargs):
            pass

        async def __aenter__(self):
            return self

        async def __aexit__(self, *args):
            pass

        async def send_message(self, chat_id, text, **kwargs):
            accepted.append((chat_id, text))
            raise httpx.ReadTimeout("Telegram accepted the write but its acknowledgement was lost")

    monkeypatch.setattr(telegram, "Bot", Bot)
    app, runtime, db = setup(tmp_path, monkeypatch)

    def timeout(job, conversation_id):
        raise TimeoutError("fixture provider timed out")

    def send(job, channel, target, text, **delivery_options):
        assert channel == "telegram"
        return asyncio.run(_send_operator_telegram_delivery("12345:synthetic", target, text, **delivery_options))

    with TestClient(app) as client:
        job = add(client, name="التحقق المجدول", channel="telegram", target="4242")
        response = client.patch(f"/api/crons/{job.id}", json={"artifact_delivery_options": {
            "alert_delivery_mode": "report_each_run", "tracker_health_notifications": True}})
        assert response.status_code == 200, response.text
        job = get_cron(job.id)
        callbacks = CronRunDeliveryCallbacks(
            effective_channel=lambda job: "telegram", delivery_target=lambda job, channel: "4242",
            run_agent_turn=timeout, record_event=lambda *a, **kw: None,
            block_reason=lambda *a: None, save_web_delivery=lambda *a: False,
            send_platform_delivery=send, health_store_path=db,
        )
        for _ in range(3):
            result = run_cron_delivery_workflow(job, label="Scheduled task", callbacks=callbacks)
            assert result["cron_delivery_failed"] is True and result["cron_failure_notice_sent"] is False
            assert result["cron_delivery_progress"]["status"] == "unknown"

        facts = next(row["tracker_status"] for row in client.get("/api/crons").json() if row["id"] == job.id)
        assert facts["last_outcome"] == "delivery_failed" and facts["consecutive_failures"] == 0
        with sqlite3.connect(db) as conn:
            assert conn.execute("SELECT status, COUNT(*) FROM cron_tracker_runs GROUP BY status").fetchall() == [
                ("delivery_unknown", 3)
            ]
        assert app.state.tracker_status_tick([job], datetime.now(timezone.utc)) == 0
        assert not runtime.store.list_doctor_actions()
        assert len(accepted) == 3 and all(str(target) == "4242" for target, _ in accepted)


@pytest.mark.parametrize("stage", ["file_not_created", "file_not_verified"])
def test_web_publication_keeps_missing_file_diagnostics_in_status(tmp_path, monkeypatch, stage):
    from fastapi.testclient import TestClient

    from nullion.chat_store import get_chat_store
    from nullion.crons import get_cron
    from nullion.tracker_status import start_check
    from nullion.web_cron_publication import WebCronPublication

    app, runtime, db = setup(tmp_path, monkeypatch)
    notice = {"file_not_created": "The scheduled task could not create the required report file.",
              "file_not_verified": "A report file was created, but the required attachments could not all be verified for delivery."}[stage]
    with TestClient(app) as client:
        response = client.post("/api/crons", json={"name": "作品を添付", "task": "作品を添付してください。",
            "schedule": "0 9 * * *", "delivery_channel": "web", "delivery_target": "web:fixture"})
        assert response.status_code == 200, response.text
        job = get_cron(response.json()["job"]["id"])
        run_id = "missing-attachment-notice"
        start_check(db, job, run_id)
        publication = WebCronPublication(runtime, db, lambda *a, **kw: None, lambda *a, **kw: [])
        result = {"cron_delivery_status": "saved", "cron_report_failed": True, "cron_run_failed": True,
                  "cron_failure_notice": True, "cron_artifact_failure_stage": stage, "response_fulfilled": False,
                  "reason": "cron_required_artifact_missing",
                  "execution_outcome": {"execution_succeeded": False, "delivery_succeeded": True}}
        assert publication.prepare(job, "web:fixture", "web:fixture", notice, notice, [], result,
                                   run_id=run_id, run_label="Scheduled task") == "saved"
        assert get_chat_store().load_messages("web:fixture", limit=5)[-1]["text"] == notice
        facts = next(row["tracker_status"] for row in client.get("/api/crons").json() if row["id"] == job.id)
        assert facts["last_issue"] == stage
        assert facts["last_delivery_succeeded"] is True and facts["consecutive_failures"] == 0


def test_notification_names_are_readable_and_never_attach_files(tmp_path,monkeypatch):
    from fastapi.testclient import TestClient
    from nullion.crons import load_crons
    app,runtime,db=setup(tmp_path,monkeypatch);now=datetime.now(timezone.utc)
    with TestClient(app) as client:
        j=add(client,name='[Condition] **neutral**')
        for i in range(12):record(db,j,'incomplete',now-timedelta(seconds=120-i*5))
        assert app.state.tracker_status_tick(load_crons(refresh_next_runs=False),now)==1
        history=client.get('/api/chat/history/web%3Afixture?sync_runtime=1').json()['messages']
        assert len(history)==1
        assert '\\[' not in history[0]['text'] and '\\*' not in history[0]['text']
        assert '[Condition]' in history[0]['text']
        assert history[0]['metadata']['source']=='tracker_status'
        assert not history[0]['metadata'].get('artifacts')


def test_rendered_scheduler_health_and_optout_preserve_match_policy(tmp_path,monkeypatch):
    from fastapi.testclient import TestClient
    from playwright.sync_api import sync_playwright,expect
    from test_web_surface_contracts import _UvicornThread,_free_port
    from nullion.crons import get_cron
    app,runtime,db=setup(tmp_path,monkeypatch);now=datetime.now(timezone.utc)
    with TestClient(app) as client:
        j=add(client,name='確認');record(db,j,'no_match',now-timedelta(minutes=1))
    with _UvicornThread(app,_free_port()) as server,sync_playwright() as pw:
        browser=pw.chromium.launch(headless=True);page=browser.new_page()
        def open_jobs():
            # The page and the tab each load the list. Use the row that the tab draws, not the earlier one.
            row=page.locator('#crow-'+j.id);expect(row).to_be_attached()
            row.evaluate("row => row.dataset.earlier = '1'")
            page.locator('#sidebar [data-view="scheduled"]').click()
            expect(page.locator('#crow-'+j.id+':not([data-earlier])')).to_be_visible()
            return row
        page.goto(server.base_url)
        row=open_jobs()
        row.locator('summary',has_text='Details').click()
        expect(row.locator('.cron-health')).to_have_text('Checked — no match')
        expect(row).to_contain_text('Last time it worked:')
        expect(row).to_contain_text('1 worked, 0 did not finish')
        row.locator('summary',has_text='Tell me when it fails').click()
        checkbox=row.locator('#cron-doctor-'+j.id)
        expect(checkbox).to_be_checked()
        with page.expect_response(lambda response: response.request.method=='PATCH' and response.url.endswith('/api/crons/'+j.id)) as saved:
            checkbox.uncheck()
            row.locator('#cron-limit-'+j.id).fill('5')
            row.get_by_role('button',name='Save',exact=True).click()
        assert saved.value.ok and saved.value.json()['ok']
        # The page draws the row again after saving and then says so. A change before that would be lost.
        expect(page.locator('#cron-doctor-message-'+j.id)).to_have_text('Saved')
        expect(page.locator('#cron-doctor-'+j.id)).not_to_be_checked()
        updated=get_cron(j.id)
        assert updated.artifact_delivery_options['alert_delivery_mode']=='verified_matches_only'
        assert updated.artifact_delivery_options['doctor_monitoring_enabled'] is False
        assert updated.artifact_delivery_options['doctor_streak_limit']==5
        assert updated.enabled
        for i in range(5):record(db,updated,'incomplete',now+timedelta(minutes=i+1))
        from nullion.crons import load_crons
        assert app.state.tracker_status_tick(load_crons(refresh_next_runs=False),now+timedelta(minutes=6))==0
        row=page.locator('#crow-'+j.id)
        with page.expect_response(lambda response: response.request.method=='PATCH' and response.url.endswith('/api/crons/'+j.id)):
            row.locator('#cron-doctor-'+j.id).check()
            row.get_by_role('button',name='Save',exact=True).click()
        assert app.state.tracker_status_tick(load_crons(refresh_next_runs=False),now+timedelta(minutes=7))==1
        page.reload()
        row=open_jobs()
        row.locator('summary',has_text='Details').click()
        row.locator('summary',has_text='Tell me when it fails').click()
        expect(row.locator('#cron-doctor-'+j.id)).to_be_checked()
        expect(row.locator('#cron-limit-'+j.id)).to_have_value('5')
        assert page.request.get(server.base_url+'/api/crons').json()[0]['tracker_status']['no_match_checks_24h']==1
        page.screenshot(path=str(tmp_path/'tracker-health-ui.png'))
        browser.close()


def test_plain_chat_does_not_load_tracker_history_or_add_model_calls(tmp_path,monkeypatch,record_property):
    from fastapi.testclient import TestClient
    from nullion import tracker_status
    class Provider:
        calls=0
        def create(self,**kwargs):
            protocol_reply = workflow_provider_reply(kwargs, completion=True)
            if protocol_reply is not None: return protocol_reply
            self.calls+=1
            return {'content':[{'type':'text','text':'24'}]}
    p=Provider();app,runtime,db=setup(tmp_path,monkeypatch,p)
    def slow_history(*a,**kw):
        time.sleep(2);raise AssertionError('Tracker history entered plain-chat path')
    samples=[]
    with TestClient(app) as client:
        add(client)
        monkeypatch.setattr(tracker_status,'tracker_statuses',slow_history)
        csrf=client.get('/api/session').json()['csrf_token']
        for index,prompt in enumerate(['4 × 6 だけ。','Solo 4 × 6.','فقط 4 × 6.']):
            started=time.monotonic()
            response=client.post('/api/chat',headers={'x-nullion-csrf':csrf},json={'text':prompt,'conversation_id':f'web:plain-{index}'})
            assert response.status_code==200 and response.json()['text']=='24'
            samples.append(time.monotonic()-started)
    assert p.calls==3 and sum(samples)/len(samples)<1.5 and max(samples)<2.5
    record_property('tracker_plain_average_seconds',sum(samples)/len(samples))


@pytest.mark.parametrize('channel,name',[('web','通知条件'),('telegram','تنبيه')])
def test_delayed_and_slow_checks_do_not_deliver_false_health_alerts(tmp_path,monkeypatch,channel,name):
    """Replay the incident through HTTP, SQLite, worker and delivery adapter."""
    import hashlib
    import sqlite3
    from fastapi.testclient import TestClient
    from nullion import config,web_app
    from nullion.config import NullionSettings,TelegramSettings
    from nullion.crons import load_crons
    from nullion.tracker_status import _scope,start_check,finish_check
    deliveries=[]
    class Bot:
        def __init__(self,*a,**kw):pass
        async def __aenter__(self):return self
        async def __aexit__(self,*a):pass
        async def send_message(self,chat_id,text,**kw):
            deliveries.append((str(chat_id),text,kw));return SimpleNamespace(message_id=len(deliveries))
        async def send_document(self,*a,**kw):raise AssertionError('Tracker status must not attach files')
    import telegram as telegram_sdk
    monkeypatch.setattr(telegram_sdk, "Bot", Bot)
    settings=NullionSettings(doctor_enabled=False,telegram=TelegramSettings(bot_token='12345:synthetic'))
    monkeypatch.setattr(config,'load_settings',lambda *a,**kw:settings)
    monkeypatch.setattr(web_app,'load_settings',lambda *a,**kw:settings)
    app,runtime,db=setup(tmp_path,monkeypatch);now=datetime.now(timezone.utc)
    target='web:fixture' if channel=='web' else '4242'
    with TestClient(app) as client:
        j=add(client,name=name,channel=channel,target=target)
        record(db,j,'no_match',now-timedelta(minutes=30))
        # Stored overdue occurrence, as seen by both status API and notifier.
        with sqlite3.connect(db) as conn:
            conn.execute("UPDATE reminders_crons SET payload=json_set(payload,'$.next_run',?) WHERE item_key=?",
                         ((now-timedelta(minutes=11)).isoformat(),j.id))
            route=(str(j.workspace_id),channel,target)
            notice_scope=_scope(j)+':route:'+hashlib.sha256(json.dumps(route).encode()).hexdigest()
            conn.execute('INSERT INTO cron_tracker_state VALUES (?,?)',
                         (notice_scope,json.dumps({'warning_sent_at':(now-timedelta(minutes=25)).isoformat()})))
        statuses=client.get('/api/crons').json()
        status=next(x['tracker_status'] for x in statuses if x['id']==j.id)
        assert status['state']=='delayed' and status['last_success_at']
        assert status['consecutive_failures']==0
        for _ in range(3):
            assert app.state.tracker_status_tick(load_crons(refresh_next_runs=False),now)==0
        with sqlite3.connect(db) as conn:
            assert json.loads(conn.execute('SELECT payload FROM cron_tracker_state WHERE scope=?',(notice_scope,)).fetchone()[0])['warning_sent_at'] is not None
        # A slow check remains active while its durable execution lease is live.
        from nullion.cron_scheduler_state import connection,scheduled_token
        token='fixture:slow'
        with connection(db) as conn:
            conn.execute('INSERT OR REPLACE INTO cron_execution_leases VALUES (?,?,?)',
                         (j.id,token,(now+timedelta(hours=3)).isoformat()))
        with scheduled_token(token):
            start_check(db,j,'slow',now=now-timedelta(minutes=12))
        status=next(x['tracker_status'] for x in client.get('/api/crons').json() if x['id']==j.id)
        assert status['state']=='running'
        assert app.state.tracker_status_tick(load_crons(refresh_next_runs=False),now)==0
        finish_check(db,j,'slow',{'execution_outcome':{'execution_succeeded':True},'response_fulfilled':True,
            'cron_alert_delivery_decision':'silent','cron_alert_delivery_reason':'no_verified_match'},now=now)
        assert app.state.tracker_status_tick(load_crons(refresh_next_runs=False),now)==0
        with sqlite3.connect(db) as conn:
            assert conn.execute('SELECT COUNT(*) FROM cron_tracker_notices').fetchone()[0]==0
        assert not deliveries
        assert app.state.tracker_status_tick(load_crons(refresh_next_runs=False),now+timedelta(days=1,seconds=1))==0
        from nullion.chat_store import get_chat_store
        history=get_chat_store().load_messages('web:fixture' if channel=='web' else 'telegram:4242',limit=20)
        assert not history and not deliveries
        client.patch('/api/crons/'+j.id,json={'enabled':False})


def test_rendered_delayed_check_has_no_failure_label(tmp_path,monkeypatch):
    import sqlite3
    from fastapi.testclient import TestClient
    from playwright.sync_api import sync_playwright,expect
    from test_web_surface_contracts import _UvicornThread,_free_port
    app,runtime,db=setup(tmp_path,monkeypatch);now=datetime.now(timezone.utc)
    with TestClient(app) as client:
        j=add(client,name='確認');record(db,j,'no_match',now-timedelta(minutes=30))
        with sqlite3.connect(db) as conn:
            conn.execute("UPDATE reminders_crons SET payload=json_set(payload,'$.next_run',?) WHERE item_key=?",
                         ((now-timedelta(minutes=11)).isoformat(),j.id))
    with _UvicornThread(app,_free_port()) as server,sync_playwright() as pw:
        browser=pw.chromium.launch(headless=True);page=browser.new_page()
        page.goto(server.base_url)
        page.locator('#sidebar [data-view="scheduled"]').click()
        row=page.locator('#crow-'+j.id)
        expect(row.locator('.cron-health')).to_have_text('Check delayed')
        expect(row).to_contain_text('1 worked, 0 did not finish')
        assert 'Needs attention' not in row.inner_text()
        assert page.request.patch(server.base_url+'/api/crons/'+j.id,data={'enabled':False}).ok
        browser.close()


def test_successful_no_match_streak_stays_silent_until_opted_in(tmp_path,monkeypatch):
    from fastapi.testclient import TestClient
    from nullion.crons import load_crons
    from nullion.chat_store import get_chat_store
    app,runtime,db=setup(tmp_path,monkeypatch);now=datetime.now(timezone.utc)
    with TestClient(app) as client:
        j=add(client,name='Flight watch')
        for i in range(12):record(db,j,'no_match',now-timedelta(minutes=20-i))
        assert app.state.tracker_status_tick(load_crons(refresh_next_runs=False),now)==0
        assert get_chat_store().load_messages('web:fixture',limit=50)==[]
        response=client.patch('/api/crons/'+j.id,json={'artifact_delivery_options':{
            **j.artifact_delivery_options,'tracker_no_match_notifications':True}})
        assert response.status_code==200,response.text
        assert app.state.tracker_status_tick(load_crons(refresh_next_runs=False),now)==1
        assert app.state.tracker_status_tick(load_crons(refresh_next_runs=False),now+timedelta(days=2))==0
        history=get_chat_store().load_messages('web:fixture',limit=50)
        assert len(history)==1 and '12 consecutive times successfully' in history[0]['text']
        assert 'saved conditions' in history[0]['text'] and 'Flight watch' in history[0]['text']
        assert runtime.store.list_doctor_actions()==[]

@pytest.mark.parametrize('options',[{'doctor_monitoring_enabled':'false'},{'doctor_streak_limit':0},
    {'doctor_streak_limit':1.5},{'tracker_no_match_notifications':'true'}])
def test_invalid_doctor_controls_rejected_at_api_boundary(tmp_path,monkeypatch,options):
    from fastapi.testclient import TestClient
    app,runtime,db=setup(tmp_path,monkeypatch)
    with TestClient(app) as client:
        j=add(client)
        response=client.patch('/api/crons/'+j.id,json={'artifact_delivery_options':options})
        assert response.status_code==400,response.text
        current=next(row for row in client.get('/api/crons').json() if row['id']==j.id)
        assert current['artifact_delivery_options']['alert_delivery_mode']=='verified_matches_only'


@pytest.mark.parametrize("retargeted", [False, True])
def test_scheduled_delivery_rechecks_binding_after_a_transient_sqlite_lock(tmp_path, monkeypatch, retargeted):
    from nullion import crons
    from nullion.cron_delivery import CronRunDeliveryCallbacks, run_cron_delivery_workflow
    from nullion.cron_scheduler_state import load_job

    _, _, db = setup(tmp_path, monkeypatch)
    job = crons.add_cron("Aviso", "0 9 * * *", "Envía el informe", delivery_channel="telegram",
                         delivery_target="771")
    with sqlite3.connect(db) as conn:
        conn.execute("PRAGMA journal_mode=DELETE")
    locked = Event()
    sends = []

    def hold_lock():
        with sqlite3.connect(db) as conn:
            conn.execute("BEGIN EXCLUSIVE")
            if retargeted:
                conn.execute("UPDATE reminders_crons SET payload=json_set(payload,'$.delivery_target','772') "
                             "WHERE item_key=?", (job.id,))
            locked.set()
            time.sleep(0.24)

    writer = Thread(target=hold_lock)

    def agent_result(*_):
        writer.start()
        assert locked.wait(2)
        return {"text": "Informe completado.", "response_fulfilled": True}

    callbacks = CronRunDeliveryCallbacks(
        effective_channel=lambda row: row.delivery_channel, delivery_target=lambda row, _: row.delivery_target,
        run_agent_turn=agent_result, record_event=lambda *a, **k: None, block_reason=lambda *_: None,
        save_web_delivery=lambda *_: pytest.fail("Delivery was rerouted"),
        send_platform_delivery=lambda _, channel, target, text: not sends.append((channel, target, text)),
        load_current_job=lambda key: load_job(db, key),
    )
    try:
        result = run_cron_delivery_workflow(job, label="Scheduled task", callbacks=callbacks)
    finally:
        writer.join(timeout=2)
    if retargeted:
        assert result["reason"] == "cron_delivery_binding_changed" and not sends
    else:
        assert result["cron_delivery_status"] == "sent", result
        assert len(sends) == 1 and sends[0][:2] == ("telegram", "771") and "Informe completado." in sends[0][2]
