import base64
import json
from types import SimpleNamespace

import pytest
from nullion.cron_checkpoint_journal import CronCheckpointJournal, commit_delivered_checkpoints
from nullion.tools import ToolInvocation


def test_checkpoint_is_restored_until_successful_delivery(monkeypatch, tmp_path):
    monkeypatch.setattr('nullion.workspace_storage.workspace_storage_roots_for_principal', lambda *a, **k: SimpleNamespace(root=tmp_path))
    path = tmp_path/'checkpoint.json'; path.write_text('{"reported": []}')
    journal = CronCheckpointJournal('operator')
    call = SimpleNamespace(tool_name='file_write', arguments={'path':str(path)})
    tracked = journal.before(call); path.write_text('{"reported": ["new"]}')
    journal.after(tracked, SimpleNamespace(status='completed'))
    updates = journal.defer()
    assert json.loads(path.read_text()) == {'reported': []}
    result = {'cron_pending_file_updates': updates, 'response_fulfilled': True}
    commit_delivered_checkpoints(result)
    assert json.loads(path.read_text()) == {'reported': ['new']}
    assert 'cron_pending_file_updates' not in result


@pytest.mark.parametrize('failed', ['cron_report_failed', 'cron_run_failed'])
def test_failure_notice_never_acknowledges_a_checkpoint(failed, tmp_path):
    path=tmp_path/'state.json';path.write_text('old')
    result={failed:True,'cron_pending_file_updates':[{'path':str(path),'before':base64.b64encode(b'old').decode(),'after':base64.b64encode(b'new').decode()}]}
    commit_delivered_checkpoints(result)
    assert path.read_text()=='old'


def test_checkpoint_commit_preserves_concurrent_changes(tmp_path):
    path=tmp_path/'state.json';path.write_text('changed by another run')
    result={'cron_pending_file_updates':[{'path':str(path),'before':base64.b64encode(b'old').decode(),'after':base64.b64encode(b'new').decode()}]}
    commit_delivered_checkpoints(result)
    assert path.read_text()=='changed by another run'
    assert result['cron_checkpoint_commit_conflicts']==1


def test_partial_failed_write_is_also_restored(monkeypatch, tmp_path):
    monkeypatch.setattr('nullion.workspace_storage.workspace_storage_roots_for_principal', lambda *a, **k: SimpleNamespace(root=tmp_path))
    path=tmp_path/'state.json';path.write_text('original')
    journal=CronCheckpointJournal('operator')
    tracked=journal.before(SimpleNamespace(tool_name='file_write',arguments={'path':str(path)}))
    path.write_text('partial')
    journal.after(tracked,SimpleNamespace(status='failed'))
    journal.defer()
    assert path.read_text()=='original'


def test_alert_context_includes_actual_receipts_for_its_own_job_only(tmp_path):
    from nullion.runtime import bootstrap_persistent_runtime
    from nullion.cron_delivery import _cron_delivery_history
    runtime=bootstrap_persistent_runtime(tmp_path/'history.db')
    for cron_id,report in [('own','Failure notice; report did not reach the user'),('other','Unrelated private report')]:
        runtime.store.add_conversation_event({'event_type':'conversation.chat_turn','conversation_id':'telegram:123',
            'cron_id':cron_id,'assistant_reply':report,'created_at':'2026-10-10T14:00:00+00:00'})
    job=SimpleNamespace(id='own',delivery_channel='telegram',delivery_target='123',artifact_delivery_options={'alert_delivery_mode':'verified_matches_only'})
    text=json.dumps(_cron_delivery_history(job,runtime,'web:operator'))
    assert 'Failure notice; report did not reach the user' in text
    assert 'Unrelated private report' not in text
    assert 'checkpoint is not proof' in text


def test_regular_report_does_not_load_alert_delivery_history():
    from nullion.cron_delivery import _cron_delivery_history
    class Store:
        def list_recent_conversation_events(self,*a,**k):
            raise AssertionError('Unrelated turns must stay on the existing path')
    assert _cron_delivery_history(SimpleNamespace(artifact_delivery_options={}),SimpleNamespace(store=Store()),'web:operator')==[]


@pytest.mark.parametrize(('receipts', 'status', 'delivery_count', 'absence_verified'), [
    (0, 'silent', 1, True),
    (0, 'failed', 1, True),
    (1, 'sent', 1, False),
    (0, 'sent', 1, False),
    (0, 'unknown', 1, False),
    (0, 'partial', 1, False),
    (1, 'sent', 2, False),
    (6, 'sent', 6, False),
])
def test_alert_deduplication_requires_complete_current_day_history(
        tmp_path, receipts, status, delivery_count, absence_verified):
    from datetime import datetime

    from nullion.cron_delivery import _cron_prior_delivery_context
    from nullion.events import make_event
    from nullion.runtime import bootstrap_persistent_runtime

    runtime = bootstrap_persistent_runtime(tmp_path/'history.db')
    job = SimpleNamespace(id='due', delivery_channel='telegram', delivery_target='123',
                          artifact_delivery_options={'alert_delivery_mode':'verified_matches_only'})
    for index in range(receipts):
        runtime.store.add_conversation_event({'event_type':'conversation.chat_turn',
            'conversation_id':'telegram:123', 'cron_id':'due', 'assistant_reply':f'Receipt {index}',
            'created_at':f'2026-11-07T05:0{index}:00+00:00'})
    for index in range(delivery_count):
        event = make_event('cron.delivery.' + status, 'scheduler',
                           {'cron_id':'due', 'conversation_id':'telegram:123'})
        event.created_at = datetime.fromisoformat(f'2026-11-07T05:0{index}:00+00:00')
        runtime.store.add_event(event)
    runtime.checkpoint(force=True)
    evidence = _cron_prior_delivery_context(job, runtime, 'web:operator', run_context={
        'current_datetime':'2026-11-07T12:00:00+00:00', 'timezone':'America/New_York'})
    assert evidence['current_local_day'] == {'date':'2026-11-07', 'timezone':'America/New_York',
        'absence_verified':absence_verified}
    assert evidence['no_prior_delivered_messages'] is absence_verified
    assert len(evidence['receipts']) == receipts


ALERT_JOB = SimpleNamespace(id='due', delivery_channel='telegram', delivery_target='123',
                            artifact_delivery_options={'alert_delivery_mode': 'verified_matches_only'})


@pytest.mark.parametrize('nothing', ['There was nothing new to report.', 'Es gab nichts Neues.'])
def test_messages_without_news_never_push_out_the_alert_that_named_an_event(tmp_path, nothing):
    from nullion.cron_delivery import _cron_prior_delivery_context
    from nullion.runtime import bootstrap_persistent_runtime

    runtime = bootstrap_persistent_runtime(tmp_path/'history.db')
    messages = ['Treffen am 14.03.2027, 19:00', *[nothing] * 70, 'Meetup 2027-04-02', *[nothing] * 9]
    for index, message in enumerate(messages):
        runtime.store.add_conversation_event({'event_type': 'conversation.chat_turn', 'conversation_id': 'telegram:123',
            'cron_id': 'due', 'assistant_reply': message, 'created_at': f'2026-11-07T{index // 60:02}:{index % 60:02}:00+00:00'})
    runtime.checkpoint(force=True)
    evidence = _cron_prior_delivery_context(ALERT_JOB, runtime, 'web:operator')
    assert [row['report'] for row in evidence['receipts']] == [messages[0], 'Meetup 2027-04-02', nothing]
    assert evidence['receipts'][-1]['created_at'] == '2026-11-07T01:20:00+00:00'
    assert evidence['receipt_count'] == 3 and evidence['older_messages_not_shown'] == 0


@pytest.mark.parametrize(('sizes', 'shown', 'left_out', 'cut'), [
    ([], [], 0, False),
    ([10] * 70, [10] * 60, 10, False),
    ([10, 9_000, 9_000, 9_000], [9_000, 9_000], 2, False),
    ([10, 25_000], [20_000], 1, True),
])
def test_the_newest_messages_that_fit_are_shown_and_the_others_counted(sizes, shown, left_out, cut):
    from nullion.cron_delivery import _delivered_messages

    rows = [{'created_at': str(index), 'assistant_reply': f'{index:03}'.ljust(size, 'x')} for index, size in enumerate(sizes)]
    receipts, older = _delivered_messages(rows)
    assert ([len(row['report']) for row in receipts], older) == (shown, left_out)
    assert [row['report_truncated'] for row in receipts] == [cut] * len(shown)
    assert [row['created_at'] for row in receipts] == [str(index) for index in range(len(sizes))][len(sizes) - len(shown):]


def test_interrupted_run_restores_unacknowledged_checkpoint(monkeypatch, tmp_path):
    monkeypatch.setattr('nullion.workspace_storage.workspace_storage_roots_for_principal', lambda *a, **k: SimpleNamespace(root=tmp_path))
    path=tmp_path/'state.json';path.write_text('original')
    journal=CronCheckpointJournal('operator')
    tracked=journal.before(SimpleNamespace(tool_name='file_write',arguments={'path':str(path),'content':'unacknowledged'}))
    path.write_text('unacknowledged');journal.after(tracked,None)
    data=json.loads(journal.journal_path.read_text());data['pid']=999999999
    journal.journal_path.write_text(json.dumps(data))
    CronCheckpointJournal('operator')
    assert path.read_text()=='original'
    assert not journal.journal_path.exists()


def test_checkpoint_io_failure_does_not_invalidate_successful_receipt(tmp_path, monkeypatch):
    path=tmp_path/'state.json';path.write_text('old')
    result={'response_fulfilled':True,'cron_pending_file_updates':[{'path':str(path),'before':base64.b64encode(b'old').decode(),'after':base64.b64encode(b'new').decode()}]}
    def fail(*a, **k):
        raise OSError('filesystem unavailable')
    monkeypatch.setattr(type(path), 'write_bytes', fail)
    commit_delivered_checkpoints(result)
    assert result['response_fulfilled'] is True
    assert result['cron_checkpoint_commit_conflicts']==1
    assert path.read_text()=='old'
