from datetime import datetime,timedelta,timezone
from dataclasses import replace
from concurrent.futures import ThreadPoolExecutor
import pytest
from nullion.crons import CronJob
from nullion.tracker_status import start_check,finish_check,dispatch_tracker_updates,tracker_statuses

NOW=datetime(2026,10,15,12,tzinfo=timezone.utc)
@pytest.fixture
def isolated(tmp_path,monkeypatch):
    from nullion import crons
    monkeypatch.setenv('NULLION_HOME',str(tmp_path))
    monkeypatch.setattr(crons,'_RUNTIME_DB_PATH',tmp_path/'runtime.db')
    return tmp_path/'runtime.db'

def job(**kw):
    return replace(CronJob(id='watch',name='NYC–SFO fare tracker under $600',schedule='*/30 * * * *',task='Stored requirements',
        workspace_id='workspace_admin',delivery_channel='web',delivery_target='web:fixture',schedule_timezone='America/New_York',
        artifact_delivery_options={'alert_delivery_mode':'verified_matches_only'},next_run=(NOW+timedelta(days=3)).isoformat()),**kw)

def record(db,j,kind,index):
    when=NOW+timedelta(minutes=index);key=str(index)
    start_check(db,j,key,now=when)
    result={'execution_outcome':{'execution_succeeded':True},'response_fulfilled':True,
        'cron_alert_delivery_decision':'send' if kind=='match' else 'silent',
        'cron_alert_delivery_reason':'verified_match' if kind=='match' else 'no_verified_match'}
    if kind=='failure':result={'cron_run_failed':True,'reason':'cron_run_model_timeout'}
    if kind=='approval':result={'suspended_for_approval':True}
    if kind=='cancelled':result={'cron_run_cancelled':True}
    finish_check(db,j,key,result,now=when+timedelta(seconds=1))
    return result

def owned_check(db, j, run_id, started):
    from nullion.cron_scheduler_state import connection, scheduled_token
    token='fixture:'+run_id
    with connection(db) as conn:
        conn.execute('INSERT OR REPLACE INTO cron_execution_leases VALUES (?,?,?)',
                     (j.id,token,(NOW+timedelta(days=2)).isoformat()))
    with scheduled_token(token):
        start_check(db,j,run_id,now=started)

def tick(db,j,sent,minute=30,**kwargs):
    return dispatch_tracker_updates(db,[j],now=NOW+timedelta(minutes=minute),
        resolve_route=lambda j:(j.delivery_channel,j.delivery_target),
        send=lambda j,c,t,text,kind,notice_id:sent.append((text,kind)) or True,**kwargs)

@pytest.mark.parametrize('kind,notice_kind',[('no_match','no_match'),('failure','failure')])
def test_exact_threshold_once_per_episode_and_recovery_only_for_failure(isolated,kind,notice_kind):
    db=isolated;j=job(artifact_delivery_options={'alert_delivery_mode':'verified_matches_only',
        'doctor_streak_limit':12,'tracker_no_match_notifications':kind=='no_match'});sent=[]
    for i in range(11):record(db,j,kind,i)
    assert tick(db,j,sent)==0
    record(db,j,kind,11)
    assert tick(db,j,sent)==1
    assert sent[0][1]==notice_kind and j.name in sent[0][0] and '12' in sent[0][0]
    if kind=='failure':assert 'model/provider' in sent[0][0] and 'No repair has been confirmed' in sent[0][0]
    else:assert 'successfully' in sent[0][0] and 'saved conditions' in sent[0][0]
    for i in range(12,25):record(db,j,kind,i)
    assert tick(db,j,sent,minute=1440)==0
    record(db,j,'match',1441)
    assert tick(db,j,sent,minute=1442)==int(kind=='failure')
    for i in range(1443,1455):record(db,j,kind,i)
    assert tick(db,j,sent,minute=1460)==1
    expected=[notice_kind,'recovery',notice_kind] if kind=='failure' else [notice_kind,notice_kind]
    assert [k for _,k in sent]==expected

@pytest.mark.parametrize('interrupt',['match','failure','approval','cancelled'])
def test_no_match_streak_requires_consecutive_verified_checks(isolated,interrupt):
    db=isolated;j=job(artifact_delivery_options={'alert_delivery_mode':'verified_matches_only',
        'tracker_no_match_notifications':True});sent=[]
    for i in range(11):record(db,j,'no_match',i)
    record(db,j,interrupt,11);record(db,j,'no_match',12)
    assert tick(db,j,sent)==0
    assert tracker_statuses(db,[j],now=NOW+timedelta(hours=1))[j.id]['consecutive_no_matches']==1

def test_running_or_missed_check_does_not_create_failure(isolated):
    db=isolated;j=job(next_run=(NOW-timedelta(days=1)).isoformat());sent=[]
    owned_check(db,j,'long',NOW)
    assert tick(db,j,sent,minute=1440)==0
    assert tracker_statuses(db,[j],now=NOW+timedelta(days=1))[j.id]['consecutive_failures']==0

def test_doctor_action_persists_once_and_delivers_verified_recovery(isolated):
    from nullion.runtime import bootstrap_persistent_runtime
    from nullion.doctor_crons import sync_cron_doctor_action
    db=isolated;j=job();sent=[];runtime=bootstrap_persistent_runtime(db)
    observer=lambda j,f,n,s:sync_cron_doctor_action(runtime,j,f,n,scope=s)
    for i in range(12):record(db,j,'failure',i)
    assert tick(db,j,sent,observe=observer)==1
    assert tick(db,j,sent,observe=observer)==0
    actions=runtime.store.list_doctor_actions()
    assert len(actions)==1 and actions[0]['status']=='pending'
    record(db,j,'no_match',31)
    assert tick(db,j,sent,minute=32,observe=observer)==1
    assert runtime.store.list_doctor_actions()[0]['status']=='cancelled'
    assert tick(db,j,sent,minute=33,observe=observer)==0
    assert [kind for _,kind in sent]==['failure','recovery']
    assert 'Nothing met the saved conditions.' in sent[-1][0]


def test_unreported_failure_cannot_replace_a_pending_recovery(isolated):
    db=isolated;j=job();sent=[]
    for i in range(3):record(db,j,'failure',i)
    assert tick(db,j,sent,minute=3)==1
    record(db,j,'no_match',4)
    record(db,j,'failure',5)
    record(db,j,'match',6)
    with ThreadPoolExecutor(max_workers=3) as pool:
        assert sum(pool.map(lambda _:tick(db,j,sent,minute=7),range(3)))==1
    assert [kind for _,kind in sent]==['failure','recovery']
    assert 'Nothing met the saved conditions.' in sent[-1][0]


def test_recovery_requires_an_acknowledged_warning_on_the_same_route(isolated):
    db=isolated;j=job();sent=[]
    for i in range(3):record(db,j,'failure',i)
    args={'resolve_route':lambda _:('web','web:fixture'), 'send':lambda *args:False}
    assert dispatch_tracker_updates(db,[j],now=NOW+timedelta(minutes=3),**args)==0
    record(db,j,'no_match',4)
    assert tick(db,j,sent,minute=5)==0
    for i in range(6,9):record(db,j,'failure',i)
    assert tick(db,j,sent,minute=9)==1
    record(db,j,'match',10)
    different={'resolve_route':lambda _:('telegram','4242'),
               'send':lambda *args:pytest.fail('Recovery reached a different route')}
    assert dispatch_tracker_updates(db,[j],now=NOW+timedelta(minutes=11),**different)==0
    assert tick(db,j,sent,minute=12)==1
    assert 'A match met the saved conditions.' in sent[-1][0]


@pytest.mark.parametrize('intervening',['approval','cancelled'])
def test_nonterminal_check_keeps_warning_open_for_later_recovery(isolated,intervening):
    db=isolated;j=job();sent=[]
    for i in range(3):record(db,j,'failure',i)
    assert tick(db,j,sent,minute=3)==1
    record(db,j,intervening,4)
    assert tick(db,j,sent,minute=5)==0
    record(db,j,'no_match',6)
    assert tick(db,j,sent,minute=7)==1
    assert [kind for _,kind in sent]==['failure','recovery']

def test_monitor_setting_and_threshold_preserve_check_history(isolated):
    db=isolated;j=job();sent=[]
    for i in range(5):record(db,j,'failure',i)
    muted=replace(j,artifact_delivery_options={**j.artifact_delivery_options,'doctor_monitoring_enabled':False,'doctor_streak_limit':5})
    assert tick(db,muted,sent)==0
    enabled=replace(muted,artifact_delivery_options={**muted.artifact_delivery_options,'doctor_monitoring_enabled':True})
    assert tick(db,enabled,sent)==1
    assert '5 checks' in sent[0][0]

def test_ordinary_report_is_also_monitored_and_language_independent(isolated):
    db=isolated;j=job(name='確認',task='条件を確認する',artifact_delivery_options={});sent=[]
    for i in range(12):record(db,j,'failure',i)
    assert tick(db,j,sent)==1 and '確認' in sent[0][0]

def test_restart_and_concurrent_workers_do_not_duplicate(isolated):
    db=isolated;j=job();sent=[]
    for i in range(12):record(db,j,'failure',i)
    with ThreadPoolExecutor(max_workers=4) as pool:
        list(pool.map(lambda _:tick(db,j,sent),range(4)))
    assert len(sent)==1
    assert tick(db,j,sent)==0

def test_late_completions_are_counted_in_run_order(isolated):
    db=isolated;j=job(artifact_delivery_options={'alert_delivery_mode':'verified_matches_only',
        'tracker_no_match_notifications':True});sent=[]
    owned_check(db,j,'older',NOW-timedelta(minutes=1))
    for i in range(11):record(db,j,'no_match',i)
    assert tick(db,j,sent)==0
    finish_check(db,j,'older',{'execution_outcome':{'execution_succeeded':True},'response_fulfilled':True,
        'cron_alert_delivery_decision':'silent','cron_alert_delivery_reason':'no_verified_match'},now=NOW+timedelta(minutes=20))
    assert tick(db,j,sent)==1

@pytest.mark.parametrize('change',['pause','mute','edit'])
def test_doctor_incident_closes_when_monitoring_scope_is_removed(isolated,change):
    from nullion.runtime import bootstrap_persistent_runtime
    from nullion.doctor_crons import sync_cron_doctor_action
    db=isolated;j=job();sent=[];runtime=bootstrap_persistent_runtime(db)
    observer=lambda j,f,n,s:sync_cron_doctor_action(runtime,j,f,n,scope=s)
    for i in range(12):record(db,j,'failure',i)
    tick(db,j,sent,observe=observer)
    changed=(replace(j,enabled=False) if change=='pause' else
        replace(j,artifact_delivery_options={**j.artifact_delivery_options,'doctor_monitoring_enabled':False}) if change=='mute' else
        replace(j,task='Revised requirements'))
    tick(db,changed,sent,observe=observer)
    assert runtime.store.list_doctor_actions()[0]['status']=='cancelled'
    assert len(sent)==1

@pytest.mark.parametrize('value',[True,0,-1,1001,1.5,'12'])
def test_threshold_validation_is_typed(isolated,value):
    from nullion.crons import add_cron
    with pytest.raises(ValueError):
        add_cron('Task','0 9 * * *','Check',artifact_delivery_options={'doctor_streak_limit':value})


DAY=1440


def test_an_alert_job_reports_its_first_failure_and_one_line_when_it_works(isolated):
    db=isolated;j=job();sent=[]
    record(db,j,'failure',0)
    assert tick(db,j,sent,minute=1)==1 and tick(db,j,sent,minute=2)==0
    assert 'could not finish its last check' in sent[0][0]
    record(db,j,'no_match',DAY)
    assert tick(db,j,sent,minute=DAY+1)==1
    assert [kind for _,kind in sent]==['failure','recovery'] and len(sent[1][0].strip().splitlines())==1


def test_a_failing_alert_job_is_repeated_weekly_as_a_message_of_its_own(isolated):
    db=isolated;j=job();ids=[]
    for day in range(16):
        record(db,j,'failure',day*DAY)
        for minute in (1,30):
            dispatch_tracker_updates(db,[j],now=NOW+timedelta(minutes=day*DAY+minute),
                resolve_route=lambda j:('web','web:fixture'),
                send=lambda j,c,t,text,kind,notice_id:ids.append((day,kind,notice_id)) or True)
    assert [(day,kind) for day,kind,_ in ids]==[(0,'failure'),(7,'failure'),(14,'failure')]
    assert len({notice_id for *_,notice_id in ids})==3
    # Without a new failed check there is nothing to repeat, and one success ends the series once.
    sent=[]
    assert tick(db,j,sent,minute=40*DAY)==0
    record(db,j,'match',41*DAY)
    assert tick(db,j,sent,minute=41*DAY+1)==1 and tick(db,j,sent,minute=41*DAY+2)==0
    assert [kind for _,kind in sent]==['recovery']


def test_a_job_that_flips_all_day_sends_one_early_notice(isolated):
    db=isolated;j=job();sent=[]
    for index in range(20):
        record(db,j,'match' if index%2 else 'failure',index*30)
        tick(db,j,sent,minute=index*30+1)
    assert [kind for _,kind in sent]==['failure','recovery']


@pytest.mark.parametrize('options, first',[({},3),({'alert_delivery_mode':'verified_matches_only','doctor_streak_limit':5},5),
                                           ({'doctor_streak_limit':2},2)])
def test_other_jobs_and_a_chosen_threshold_keep_their_number(isolated,options,first):
    db=isolated;j=job(artifact_delivery_options=options);sent=[]
    for index in range(1,first+1):
        record(db,j,'failure',index*DAY)
        assert tick(db,j,sent,minute=index*DAY+1)==int(index==first)


def test_a_job_whose_runs_established_the_alert_policy_counts_as_one(isolated):
    db=isolated;j=job(artifact_delivery_options={});sent=[]
    start_check(db,j,'run',now=NOW)
    finish_check(db,j,'run',{'cron_alert_delivery_mode':'verified_matches_only','cron_report_failed':True,
        'cron_delivery_status':'silent','response_fulfilled':False},now=NOW+timedelta(seconds=1))
    assert tick(db,j,sent,minute=1)==1


def test_an_unclear_reminder_is_not_replayed_and_keeps_the_recovery(isolated):
    from nullion.delivery_acknowledgement import UnconfirmedDelivery
    db=isolated;j=job();sent=[]
    record(db,j,'failure',0)
    assert tick(db,j,sent,minute=1)==1
    for day in range(1,8):record(db,j,'failure',day*DAY)
    tries=[]
    def unclear(*args):
        tries.append(args)
        raise UnconfirmedDelivery()
    for minute in (1,11,21):
        assert dispatch_tracker_updates(db,[j],now=NOW+timedelta(minutes=7*DAY+minute),
            resolve_route=lambda j:('web','web:fixture'),send=unclear)==0
    assert len(tries)==1
    record(db,j,'no_match',8*DAY)
    assert tick(db,j,sent,minute=8*DAY+1)==1 and tick(db,j,sent,minute=8*DAY+2)==0
    assert [kind for _,kind in sent]==['failure','recovery']


def test_an_unclear_first_notice_counts_for_the_daily_limit(isolated):
    from nullion.delivery_acknowledgement import UnconfirmedDelivery
    db=isolated;j=job();sent=[]
    def unclear(*args):raise UnconfirmedDelivery()
    record(db,j,'failure',0)
    dispatch_tracker_updates(db,[j],now=NOW+timedelta(minutes=1),resolve_route=lambda j:('web','web:fixture'),send=unclear)
    record(db,j,'match',30)
    record(db,j,'failure',60)
    assert tick(db,j,sent,minute=61)==0 and not sent


@pytest.mark.parametrize('channel,outcome,minutes,lost',[
    ('web','arrived',0,False),('web','unclear',0,True),('web','failed',0,False),('web','failed',61,True),
    ('telegram','failed',61,False),('telegram','unclear',0,True),('','failed',0,True)])
def test_admin_is_told_when_a_failure_notice_may_not_have_arrived(isolated,channel,outcome,minutes,lost):
    from nullion.delivery_acknowledgement import UnconfirmedDelivery
    from nullion.doctor_crons import sync_cron_doctor_action
    from nullion.doctor_notices import doctor_notice
    from nullion.runtime import bootstrap_persistent_runtime
    db=isolated;j=job(delivery_channel=channel,delivery_target=channel and f'{channel}:fixture')
    runtime=bootstrap_persistent_runtime(db)
    def send(*args):
        if outcome=='unclear':raise UnconfirmedDelivery()
        return outcome=='arrived'
    for i in range(12):record(db,j,'failure',i)
    for minute in sorted({30,30+minutes}):
        dispatch_tracker_updates(db,[j],now=NOW+timedelta(minutes=minute),send=send,
            resolve_route=lambda j:(j.delivery_channel,j.delivery_target),
            observe=lambda j,f,n,s:sync_cron_doctor_action(runtime,j,f,n,scope=s))
    action,=runtime.store.list_doctor_actions()
    notice=doctor_notice(action,settings=None)
    assert notice.push is lost and notice.needs_you
    assert ("couldn't confirm" in notice.happened) is lost


@pytest.mark.parametrize('name',['Morning brief','朝のまとめ'])
def test_each_failed_run_of_a_daily_job_is_told_once_and_short(isolated,name):
    from nullion.doctor_crons import sync_cron_doctor_action
    from nullion.runtime import bootstrap_persistent_runtime
    db=isolated;j=job(name=name,schedule='0 9 * * *',artifact_delivery_options={});sent=[]
    runtime=bootstrap_persistent_runtime(db)
    observer=lambda j,f,n,s:sync_cron_doctor_action(runtime,j,f,n,scope=s)
    for day in range(3):
        # A little earlier each day, so less than 24 hours pass between two notices.
        record(db,j,'failure',day*DAY-day)
        assert [tick(db,j,sent,minute=day*DAY+minute,observe=observer) for minute in (1,2,300)]==[1,0,0]
    assert [kind for _,kind in sent]==['failure']*3
    assert all(name in text and 'No repair' not in text for text,_ in sent)
    assert len(runtime.store.list_doctor_actions())==1
    record(db,j,'match',3*DAY)
    assert [tick(db,j,sent,minute=3*DAY+minute,observe=observer) for minute in (1,10,20)]==[1,0,0]
    assert sent[-1][1]=='recovery' and runtime.store.list_doctor_actions()[0]['status']=='cancelled'


@pytest.mark.parametrize('schedule,options,told',[
    ('0 9,17 * * *',{},[3]),('0 * * * *',{},[3]),('0 9 * * 1-5',{},[1,2,3,4]),('0 9 * * *',{'doctor_streak_limit':2},[2]),
    # An alert job already tells the first one, and a website that stays closed isn't news every day.
    ('0 9 * * *',{'alert_delivery_mode':'verified_matches_only'},[1])])
def test_only_a_job_that_runs_at_most_once_a_day_tells_each_failed_run(isolated,schedule,options,told):
    db=isolated;j=job(schedule=schedule,artifact_delivery_options=options);sent=[]
    assert [n for n in range(1,5) if record(db,j,'failure',n*DAY) and tick(db,j,sent,minute=n*DAY+1)]==told


@pytest.mark.parametrize('schedule,daily',[('5 7 * * *',True),('0 7 1 * *',True),('0 7 * * 1#1',True),('0 7 * * *',True),
    ('0,30 7 * * *',False),('0 7-9 * * *',False),('*/30 * * * *',False),('0 7 * * * *',False),('0 7 * * * 0',True),('',False),(None,False),('soon',False)])
def test_a_daily_schedule_names_one_time_of_day(schedule,daily):
    from nullion.crons import runs_at_most_daily
    assert runs_at_most_daily(schedule) is daily


def test_an_interrupted_run_that_fails_late_is_told_only_once(isolated):
    from nullion.tracker_status import _db
    db=isolated;j=job(schedule='0 9 * * *',artifact_delivery_options={});sent=[]
    owned_check(db,j,'run',NOW)
    finish_check(db,j,'run',{'reason':'cron_execution_lease_lost'},now=NOW+timedelta(minutes=1))
    assert tick(db,j,sent,minute=2)==1
    finish_check(db,j,'run',{'cron_run_failed':True},now=NOW+timedelta(minutes=5))
    with _db(db,write=False) as conn:
        assert conn.execute('SELECT status FROM cron_tracker_runs').fetchone()[0]=='no_output'
    assert tick(db,j,sent,minute=6)==0 and [kind for _,kind in sent]==['interrupted']
    record(db,j,'failure',DAY)
    assert tick(db,j,sent,minute=DAY+1)==1


@pytest.mark.parametrize('shown',[True,False])
def test_a_failed_run_started_by_hand_is_told_only_if_its_end_was_not_shown(isolated,shown,monkeypatch):
    from nullion import tracker_status
    db=isolated;j=job(schedule='0 9 * * *',artifact_delivery_options={});sent=[];real=tracker_status._utc;clock=[NOW]
    monkeypatch.setattr(tracker_status,'_utc',lambda value=None:real(value or clock[0]))
    ended=tracker_status.run_started_by_hand(db,j)
    record(db,j,'failure',1)
    assert tick(db,j,sent,minute=2)==0  # Its end is about to be shown.
    clock[0]=NOW+timedelta(minutes=3);ended(shown)
    assert tick(db,j,sent,minute=4)==int(not shown)
    record(db,j,'failure',DAY)
    assert tick(db,j,sent,minute=DAY+1)==1


def test_a_run_by_hand_that_was_cut_off_silences_nothing_for_long(isolated,monkeypatch):
    from nullion import tracker_status
    db=isolated;j=job(schedule='0 9 * * *',artifact_delivery_options={});sent=[];real=tracker_status._utc
    monkeypatch.setattr(tracker_status,'_utc',lambda value=None:real(value or NOW))
    tracker_status.run_started_by_hand(db,j)
    record(db,j,'failure',1)
    assert tick(db,j,sent,minute=10)==0 and tick(db,j,sent,minute=130)==1


def test_a_run_told_under_the_key_of_its_series_is_not_told_again(isolated,monkeypatch):
    from nullion import tracker_status
    db=isolated;j=job(schedule='0 9 * * *',artifact_delivery_options={});sent=[]
    with monkeypatch.context() as before:
        before.setattr(tracker_status,'_each_failure_told',lambda job,alert:False)
        for day in range(3):
            record(db,j,'failure',day*DAY);tick(db,j,sent,minute=day*DAY+1)
        assert len(sent)==1
    assert tick(db,j,sent,minute=2*DAY+10)==0
    record(db,j,'failure',3*DAY)
    assert tick(db,j,sent,minute=3*DAY+1)==1
