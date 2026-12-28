"""Real SQLite, runner, approval route and Web delivery; external model/data faked."""
import json
import os
import threading
import time

import pytest

from tests.e2e.test_scheduled_report_completion import setup_runtime, run_scheduled, tool_response, text_response, telegram_boundary
from tests.workflow_provider_protocol import workflow_provider_reply

pytestmark = pytest.mark.skipif(os.environ.get('NULLION_RUN_E2E') != '1', reason='Docker E2E')


@pytest.mark.parametrize('task', ['選択した{count}件の記録を確認して報告。', 'Revisa los {count} registros seleccionados y resume sus valores.'])
@pytest.mark.parametrize('target_count', [6, 24])
@pytest.mark.parametrize('surface', ['web', 'telegram'])
@pytest.mark.parametrize('with_action', [False, True])
@pytest.mark.parametrize('manual', [False, True])
def test_budget_approval_resumes_same_run_through_web_api_once(tmp_path, monkeypatch, task, record_property, surface, with_action, target_count, manual):
    if with_action and target_count == 6:
        target_count = 5  # Repeating the finished action uses one step of the next portion.
    task = task.format(count=target_count)
    from fastapi.testclient import TestClient
    from nullion import crons, web_app
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.tools import ToolRegistry, ToolSpec, ToolResult, ToolRiskLevel, ToolSideEffectClass
    monkeypatch.setenv('HOME', str(tmp_path))
    monkeypatch.setenv('NULLION_ENV_FILE', str(tmp_path/'absent.env'))
    monkeypatch.setenv('NULLION_MEMORY_ENABLED', '0')
    monkeypatch.setenv('NULLION_KEY_STORAGE', 'file')
    monkeypatch.setenv('NULLION_TASK_PLANNER_FEED_MODE', 'off')
    monkeypatch.setenv('NULLION_CRON_AGENT_MAX_ITERATIONS', '2')
    monkeypatch.setenv('NULLION_TELEGRAM_BOT_TOKEN', 'synthetic-token')
    monkeypatch.setattr(crons.CronScheduler, 'start', lambda self: None)
    runtime = setup_runtime(tmp_path, monkeypatch)
    reads = []
    writes = []
    deliveries, _ = telegram_boundary(monkeypatch)
    resume_started = threading.Event()
    release = threading.Event()
    registry = ToolRegistry()
    def read(inv):
        record = inv.arguments['record']
        reads.append(record)
        return ToolResult(inv.invocation_id, inv.tool_name, 'completed', {'text': f'Record {record}: value 7.'})
    registry.register(ToolSpec('browser_extract_text', 'Read one selected record', ToolRiskLevel.LOW,
        ToolSideEffectClass.READ, False, 2, input_schema={'type': 'object',
            'properties': {'record': {'type': 'string'}}, 'required': ['record']}), read)
    if with_action:
        def update(inv):
            writes.append(inv)
            return ToolResult(inv.invocation_id, inv.tool_name, 'completed', {'action_receipt': {'object_id': 'saved-setting'}})
        registry.register(ToolSpec('opaque_update', 'Apply the requested setting', ToolRiskLevel.LOW,
            ToolSideEffectClass.WRITE, False, 2, replay_safe_after_completion=True), update)
        task += '\n指定の設定を一度だけ更新。' if task.startswith('選択') else '\nActualiza una vez el ajuste seleccionado.'
    class Provider:
        replay_requested = False
        scope_declared = False
        def create(self, **kw):
            system = kw.get('system') or ''
            if 'material-requirements planner' in system:
                return text_response(json.dumps({'all_material_requirements_enumerated': True,
                    'requested_artifact_extensions': [], 'material_requirements': [
                        {'requirement': f'Check all {target_count} selected records.', 'requirement_kind': 'fact',
                         'evidence_subject_id': 'selected-records', 'eligible_evidence_tool_names': ['browser_extract_text']}]}))
            if 'semantic completion reviewer' in system:
                packet = json.loads(kw['messages'][0]['content'][0]['text'])
                complete = len(reads) == target_count
                return text_response(json.dumps({'disposition': 'complete' if complete else 'retry',
                    'all_material_requirements_enumerated': True,
                    'unresolved_requirements': [] if complete else ['Check the remaining selected records.'],
                    'retry_tool_names': [] if complete else ['browser_extract_text'],
                    'material_requirements': [{'requirement_id': row['requirement_id'], 'satisfied': complete,
                        'draft_covered': complete, 'evidence_invocation_ids': [r['invocation_id'] for r in packet['tool_evidence']
                            if r['tool_name'] == 'browser_extract_text' and r['status'] == 'completed']}
                        for row in packet['material_requirement_contract']]}))
            if 'You repair scheduled-task final answers' in system:
                return text_response(json.dumps({'requirements_satisfied': len(reads) == target_count,
                    'source_state': 'available', 'evidence_refs': ['e0'], 'delivery_decision': 'send',
                    'delivery_reason': 'report', 'remaining_work': [] if len(reads) == target_count else ['Check the remaining selected records.'],
                    'report': f'{len(reads)} selected records checked; each has value 7.'}))
            protocol = workflow_provider_reply(kw, completion=False)
            if protocol is not None:
                return protocol
            assert kw.get('tools'), 'A new unscoped setup/model path was introduced'
            if target_count == 24 and not self.scope_declared:
                self.scope_declared = True
                return tool_response('request_tool_scope', {'capabilities':['web'],
                    'tool_names':['browser_extract_text'], 'research_effort':'exhaustive',
                    'research_questions':['Inspect all twenty-four selected records']})
            if with_action and not writes:
                return tool_response('opaque_update', {})
            if len(reads) == (3 if with_action else 4):
                resume_started.set()
                release.wait(timeout=2)
                if with_action and not self.replay_requested:
                    self.replay_requested = True
                    return tool_response('opaque_update', {})
            if len(reads) < target_count:
                return tool_response('browser_extract_text', {'record': 'ABCDEFGHIJKLMNOPQRSTUVWXYZ'[len(reads)]})
            return text_response(f'All {target_count} selected records were checked. Each has value 7.')
    provider = Provider()
    runtime.model_client = provider
    job = crons.CronJob('budget-case', '確認', '* * * * *', task,
        delivery_channel=surface, delivery_target='web:budget-case' if surface == 'web' else '123')
    crons.save_crons([job])
    origin = 'web:budget-case' if surface == 'web' else 'telegram:123'
    agent_conversation = origin+':background:selected-run' if manual else None
    sent, cards = [], []
    first = run_scheduled(job, provider, runtime, registry, lambda *a, **kw: bool(sent.append(a[3])),
        agent_conversation_id=agent_conversation,
        notify_approval_required=lambda *a: cards.append((a[-1]['approval_id'], len(sent))) or True)
    initial_reads = (3 if with_action else 4) - int(target_count == 24)
    assert not first.get('suspended_for_approval') and len(cards) == 1 and reads == list('ABCD'[:initial_reads]), {key: value for key, value in first.items()
        if key not in {'tool_results', 'response_presentation', '_cron_retained_text_report'}}
    # The report could not be delivered. Only then does the card ask.
    ident, sent_before = cards[0]
    assert surface == 'web' or sent_before >= 1 and f'{initial_reads} selected records' in sent[0]
    before = runtime.store.get_suspended_turn(ident).resume_token['scheduled_execution']
    assert before['result']['work_usage']['model_calls'] == 4
    assert before['flow_context']['browser_session_id']
    assert before['conversation_id'] == origin
    assert before['agent_conversation_id'] == (agent_conversation or origin)
    # Start a fresh runtime to prove this is persisted state, not a live agent.
    from nullion.runtime import bootstrap_persistent_runtime
    runtime = bootstrap_persistent_runtime(runtime.checkpoint_path)
    app = web_app.create_app(runtime, AgentOrchestrator(model_client=provider), registry)
    with TestClient(app) as client:
        started = time.perf_counter()
        response = client.post('/api/approve/'+ident, json={'mode': 'limit_1x'})
        elapsed = time.perf_counter() - started
        assert response.status_code == 200, response.text
        record_property('approval_response_seconds', elapsed)
        assert elapsed < 1, 'Approval waited for the scheduled model instead of queuing saved work'
        assert resume_started.wait(1)
        duplicate = client.post('/api/approve/'+ident, json={'mode': 'limit_1x'})
        assert duplicate.json()['already_handled'] is True
        release.set()
        deadline = time.monotonic() + 5
        messages = []

        def told():
            if surface == 'telegram':
                return [row.get('text') or '' for row in deliveries]
            history = client.get('/api/chat/history/web:budget-case?sync_runtime=1').json()
            return [m.get('text', '') for m in history['messages'] if m.get('role') == 'bot']

        while time.monotonic() < deadline:
            if surface == 'web':
                history = client.get('/api/chat/history/web:budget-case?sync_runtime=1').json()
                messages = [m for m in history['messages'] if m.get('role') == 'bot' and f'{target_count} selected records' in m.get('text', '')]
            else:
                history = runtime.store.list_recent_conversation_events('telegram:123', event_type='conversation.chat_turn')
                messages = [{'text': row['assistant_reply']} for row in history
                    if f'{target_count} selected records' in row.get('assistant_reply', '')]
            from nullion.scheduled_budget import _current_job
            current_job = _current_job(runtime, job.id)
            if runtime.store.get_suspended_turn(ident) is None and ((messages and current_job.last_result == 'ok')
                    or target_count == 24 and len(reads) > initial_reads and any('remain incomplete' in text for text in told())):
                break
            time.sleep(.02)
        if target_count == 24:
            pending = [r for r in runtime.store.list_approval_requests() if r.status.value == 'pending'
                and r.request_kind == 'agent_turn_limit_extension']
            # The next portion also ended early. Its report arrived and says so, so nobody asks again.
            assert pending == [] and len(reads) > initial_reads
            assert sum('remain incomplete' in text for text in told()) == 1, told()
            assert len(writes) == (1 if with_action else 0)
            return
        assert reads == list('ABCDEF'[:target_count]), response.text
        assert len(messages) == 1, json.dumps({'history': history, 'deliveries': deliveries,
            'suspended': runtime.store.get_suspended_turn(ident) is not None,
            'turns': runtime.store.list_recent_conversation_events('telegram:123', event_type='conversation.chat_turn'),
            'events': [{'type': event.event_type, 'payload': event.payload} for event in runtime.store.list_events()[-8:]]}, default=str)
        assert 'value 7' in messages[0]['text']
        repeated = client.post('/api/approve/'+ident, json={'mode': 'limit_1x'})
        assert repeated.status_code == 200 and repeated.json()['already_handled'] is True
        assert reads == list('ABCDEF'[:target_count])
    assert current_job.enabled and current_job.schedule == job.schedule
    assert current_job.last_result == 'ok'
    assert runtime.store.get_suspended_turn(ident) is None
    assert len(writes) == (1 if with_action else 0), 'A retained successful action was executed twice'
    if surface == 'telegram':
        assert len(deliveries) == 1 and f'{target_count} selected records' in deliveries[0]['text']


@pytest.mark.parametrize('change', ['task', 'destination', 'schedule', 'newer_run', 'history_busy', 'cancelled'])
def test_task_changed_after_queue_delivers_the_terminal_notice_without_executing(tmp_path, monkeypatch, change):
    import sqlite3
    from fastapi.testclient import TestClient
    from nullion import crons, web_app, chat_store
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.cron_delivery import _manual_cron_background_serial_lock, cancel_manual_cron_background_run
    from nullion.tools import ToolRegistry
    from nullion.web_cron_publication import _path as publication_path, web_cron_publication_pending
    from tests.test_scheduled_budget import saved
    monkeypatch.setenv('HOME', str(tmp_path))
    monkeypatch.setenv('NULLION_ENV_FILE', str(tmp_path/'absent.env'))
    monkeypatch.setenv('NULLION_KEY_STORAGE', 'file')
    monkeypatch.setenv('NULLION_MEMORY_ENABLED', '0')
    monkeypatch.setattr(chat_store, '_store', None)
    monkeypatch.setattr(crons.CronScheduler, 'start', lambda self: None)
    runtime, job, ident = saved(tmp_path, monkeypatch)
    class Provider:
        def create(self, **kw):
            pytest.fail('Superseded work must not start a model or an action')
    app = web_app.create_app(runtime, AgentOrchestrator(model_client=Provider()), ToolRegistry())
    with TestClient(app) as client:
        lock = _manual_cron_background_serial_lock('web:selected')
        blocker = None
        with lock:
            response = client.post('/api/approve/'+ident, json={'mode': 'limit_2x'})
            assert response.status_code == 200
            if change in {'task', 'history_busy'}:
                job.task = '別の依頼。'
            elif change == 'destination':
                job.delivery_target = 'web:replacement'
            elif change in {'schedule', 'cancelled'}:
                job.schedule = '10 * * * *'
                job.last_result = 'ok'
            else:
                job.last_run = '2026-12-03T16:00:00+00:00'
                job.last_result = 'ok'
            crons.save_crons([job])
            if change == 'cancelled':
                workers = [thread for thread in threading.enumerate()
                           if thread.name == 'nullion-manual-cron-selected']
                worker, = workers
                assert cancel_manual_cron_background_run(conversation_id='web:selected',
                    task_group_id='scheduled-budget-turn-1') == 1
            if change == 'history_busy':
                blocker = sqlite3.connect(chat_store._default_db_path())
                blocker.execute('BEGIN IMMEDIATE')
        if blocker is not None:
            try:
                deadline = time.monotonic() + 5
                outbox = publication_path(runtime.checkpoint_path)
                while True:
                    if outbox.exists():
                        with sqlite3.connect(outbox.as_uri() + '?mode=ro', uri=True) as store:
                            ready = store.execute("SELECT 1 FROM delivery_outbox WHERE group_id=? "
                                "AND json_extract(payload,'$.status')='pending' "
                                "AND json_extract(payload,'$.retry_at')>0",
                                (f'scheduled-continuation-{ident}',)).fetchone()
                            if ready:
                                assert web_cron_publication_pending(runtime.checkpoint_path, job_id=job.id) is False
                                break
                    assert time.monotonic() < deadline, 'The notice was not deferred after the history write failed'
                    time.sleep(.02)
            finally:
                blocker.close()
        if change == 'cancelled':
            worker.join(timeout=5)
            assert not worker.is_alive()
            assert client.get('/api/chat/history/web:selected?sync_runtime=1').json()['messages'] == []
            assert crons.get_cron(job.id).last_result == 'ok'
            return
        deadline = time.monotonic()+5
        notices = []
        while time.monotonic() < deadline:
            history = client.get('/api/chat/history/web:selected?sync_runtime=1').json()
            notices = [row for row in history['messages'] if row.get('role') == 'bot'
                and 'older continuation was not started' in row.get('text', '')]
            if notices:
                break
            time.sleep(.02)
        assert len(notices) == 1, history
        assert 'Selected value: 7.' not in notices[0]['text']
        assert not (notices[0].get('metadata') or {}).get('artifacts')
        assert client.get('/api/chat/history/web:replacement?sync_runtime=1').json()['messages'] == []
        current = crons.get_cron(job.id)
        assert current.enabled and current.task == job.task and current.delivery_target == job.delivery_target
        assert current.schedule == job.schedule and current.last_run == job.last_run and current.last_result == job.last_result
