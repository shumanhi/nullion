"""Real API, SQLite, notification worker, platform adapter and rendered Web UI."""
from tests.workflow_provider_protocol import workflow_provider_reply
from datetime import datetime, timedelta, timezone
import json
import os
from pathlib import Path
import sys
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


@pytest.mark.parametrize('approval', [True, False])
def test_late_terminal_receipt_replaces_interruption_in_real_status_api(tmp_path, monkeypatch, approval):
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
        result = ({'suspended_for_approval': True} if approval else
            {'execution_outcome': {'execution_succeeded': True}, 'response_fulfilled': True,
             'cron_alert_delivery_decision': 'send', 'cron_alert_delivery_reason': 'verified_match'})
        finish_check(db, j, 'delayed-persistence', result, now=now)
        status = next(row['tracker_status'] for row in client.get('/api/crons').json() if row['id'] == j.id)
        assert status['last_outcome'] == ('waiting_for_approval' if approval else 'match')
        assert status['consecutive_failures'] == 0
        assert app.state.tracker_status_tick(load_crons(refresh_next_runs=False), now) == 0


def record(db,j,kind,when):
    from nullion.tracker_status import start_check,finish_check
    run_id=j.id+':'+when.isoformat()
    start_check(db,j,run_id,now=when)
    result=({'cron_report_failed':True,'response_fulfilled':False} if kind=='incomplete' else
        {'execution_outcome':{'execution_succeeded':True},'response_fulfilled':True,
         'cron_alert_delivery_decision':'silent','cron_alert_delivery_reason':'no_verified_match'})
    finish_check(db,j,run_id,result,now=when+timedelta(seconds=1))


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
        for index in range(2):record(db,j,'incomplete',now-timedelta(seconds=120-index*5))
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
        assert any('last 3 checks' in message['text'] and '確認' in message['text'] for message in history)
        assert any('確認' in message['text'] and 'recovered' in message['text']
                   and 'Nothing met the saved conditions.' in message['text'] for message in history)
        events=[e for e in load_runtime_store(db).events if e.event_type=='cron.tracker_status.sent']
        assert [e.payload['notification_kind'] for e in events]==['failure','recovery']
        # Web committed the visible message before the worker could record its acknowledgement.
        get_chat_store().save_message('web:fixture','user','確認しました')
        with sqlite3.connect(db) as conn:
            conn.execute("UPDATE cron_tracker_notices SET payload=? WHERE notice_key=?", (pending_recovery,notice_key))
        assert app.state.tracker_status_tick(load_crons(refresh_next_runs=False),recovered+timedelta(minutes=6))==1
        history=client.get('/api/chat/history/web%3Afixture').json()['messages']
        recoveries=[message for message in history if 'recovered' in message['text']]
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
            finish_check(db, job, 'fresh-check', {'response_fulfilled': True,
                'execution_outcome': {'execution_succeeded': True},
                'cron_alert_delivery_decision': 'silent',
                'cron_alert_delivery_reason': 'no_verified_match'}, now=now)
            return True

        assert dispatch_tracker_updates(db, [job], resolve_route=lambda j: ("web", "web:fixture"),
            send=send, now=now, current_jobs=current_jobs,
            observe=lambda j, facts, notice, scope: sync_cron_doctor_action(runtime, j, facts, notice, scope=scope)) == 1
        assert len(deliveries) == 1 and "A check is in progress." in deliveries[0]
        assert "Next scheduled check" not in deliveries[0]
        assert not runtime.store.list_doctor_actions()


@pytest.mark.parametrize('timeout',[True,False])
def test_report_review_outage_delivered_result_and_doctor_reason_reach_real_web_history(tmp_path,monkeypatch,timeout):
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
        assert app.state.tracker_status_tick(load_crons(refresh_next_runs=False),now)==1
        assert app.state.tracker_status_tick(load_crons(refresh_next_runs=False),now+timedelta(seconds=1))==0
        messages=client.get('/api/chat/history/web%3Afixture?sync_runtime=1').json()['messages']
        assert len(messages)==1
        text=messages[0]['text']
        assert 'last 12 runs' in text and 'latest result was delivered' in text
        assert ('final review timed out' if timeout else 'final review was unavailable') in text
        assert 'source evidence could not be verified' not in text and 'source access, permissions' not in text
        status=client.get('/api/crons').json()[0]['tracker_status']
        assert status['consecutive_failures']==12 and status['last_success_at'] is None
        assert status['last_issue']==('review_timeout' if timeout else 'review_unavailable')
        assert len(runtime.store.list_doctor_actions())==1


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
        start_check(db,j,'next-attempt',now=now-timedelta(seconds=2))
        assert client.get('/api/crons').json()[0]['tracker_status']['state']=='running'
        assert app.state.tracker_status_tick(load_crons(refresh_next_runs=False),now)==1
        assert len(deliveries)==1 and deliveries[0][0]=='4242'
        assert ('❌' in deliveries[0][1]) is (emoji_level == 'minimal')
        assert '✅' not in deliveries[0][1]
        assert 'last 3 checks' in deliveries[0][1]
        assert 'A check is in progress.' in deliveries[0][1]
        assert 'Next scheduled check' not in deliveries[0][1]
        assert app.state.tracker_status_tick(load_crons(refresh_next_runs=False),now+timedelta(seconds=1))==0
        assert deliveries[0][2]['parse_mode']=='HTML'
        assert '&lt;neutral&gt;' in deliveries[0][1]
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
        assert 'recovered' in deliveries[1][1] and 'Nothing met the saved conditions.' in deliveries[1][1]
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
        assert len(deliveries) == 3
        interrupted_text = deliveries[-1][1]
        assert 'Scheduled task interrupted' in interrupted_text
        assert ('❌' in interrupted_text) is (emoji_level == 'minimal')
        assert '✅' not in interrupted_text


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
        page.goto(server.base_url)
        page.locator("#settings-btn").click()
        page.locator(".settings-nav button",has_text="Crons").click()
        row=page.locator('#crow-'+j.id)
        expect(row.locator('.cron-health')).to_have_text('Checked — no match')
        expect(row).to_contain_text('Last successful check:')
        expect(row).to_contain_text('1 successful · 0 incomplete')
        row.locator('summary',has_text='Doctor monitoring').click()
        checkbox=row.locator('#cron-doctor-'+j.id)
        expect(checkbox).to_be_checked()
        with page.expect_response(lambda response: response.request.method=='PATCH' and response.url.endswith('/api/crons/'+j.id)) as saved:
            checkbox.uncheck()
            row.locator('#cron-limit-'+j.id).fill('5')
            row.get_by_role('button',name='Save monitoring').click()
        assert saved.value.ok and saved.value.json()['ok']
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
            row.get_by_role('button',name='Save monitoring').click()
        assert app.state.tracker_status_tick(load_crons(refresh_next_runs=False),now+timedelta(minutes=7))==1
        page.reload()
        page.locator('#settings-btn').click()
        page.locator('.settings-nav button',has_text='Crons').click()
        row=page.locator('#crow-'+j.id)
        row.locator('summary',has_text='Doctor monitoring').click()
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
        page.locator('#settings-btn').click()
        page.locator('.settings-nav button',has_text='Crons').click()
        row=page.locator('#crow-'+j.id)
        expect(row.locator('.cron-health')).to_have_text('Check delayed')
        expect(row).to_contain_text('1 successful · 0 incomplete')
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
