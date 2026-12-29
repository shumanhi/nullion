"""Planner visibility saves independently from activity through the real settings UI."""
import os

import pytest

pytestmark = pytest.mark.skipif(os.environ.get('NULLION_RUN_E2E') != '1', reason='Container UI E2E')


def test_planner_setting_round_trips_without_changing_activity(tmp_path, monkeypatch):
    from playwright.sync_api import expect
    from nullion import web_app, auth
    from nullion.tools import ToolRegistry
    from tests.e2e.test_quoted_reply_review_and_cleanup import isolate
    from tests.e2e.test_web_surface_contracts import _UvicornThread, _free_port, _open_page

    runtime = isolate(tmp_path, monkeypatch)
    env_path = tmp_path / '.env'
    monkeypatch.setattr(web_app, '_find_env_path', lambda: env_path)
    monkeypatch.setattr(web_app, '_read_credentials_json', lambda: {})
    monkeypatch.setattr(web_app, '_write_credentials_json', lambda value, *, before: None)
    monkeypatch.setattr(auth, 'load_stored_credentials', lambda: {})
    monkeypatch.setenv('NULLION_ENV_FILE', str(env_path))
    monkeypatch.setenv('NULLION_TASK_PLANNER_FEED_MODE', 'task')
    monkeypatch.setenv('NULLION_ACTIVITY_TRACE_ENABLED', 'false')
    monkeypatch.setenv('NULLION_SETUP_TIPS_ENABLED', 'false')
    with _UvicornThread(web_app.create_app(runtime, None, ToolRegistry()), _free_port()) as server:
        pw, browser, page, _ = _open_page(server.base_url)
        try:
            page.evaluate("openSettings(); showTab('execution');")
            planner = page.locator('#cfg-planner-enabled')
            verbose = page.locator('#cfg-verbose-enabled')
            tips = page.locator('#cfg-setup-tips')
            expect(planner).to_be_checked()
            expect(tips).not_to_be_checked()  # Always the opposite here, so a mix-up would show.
            expect(verbose).not_to_be_checked()
            for enabled in (False, True):
                planner.locator('..').click()
                tips.locator('..').click()
                assert planner.is_checked() is enabled
                with page.expect_response(lambda response: response.url == server.base_url + '/api/config'
                        and response.request.method == 'POST') as saved:
                    page.evaluate('saveConfig()')
                assert saved.value.status == 200, saved.value.text()
                assert saved.value.json()['ok'] is True
                expect(page.locator('#save-feedback')).to_have_class('ok')
                config = page.request.get(server.base_url + '/api/config').json()
                assert config['task_planner_feed'] is enabled
                assert config['setup_tips'] is not enabled
                assert config['activity_trace'] is False
                mode = 'task' if enabled else 'off'
                assert f'NULLION_TASK_PLANNER_FEED_MODE="{mode}"' in env_path.read_text()
                line = next(row for row in env_path.read_text().splitlines() if row.startswith('NULLION_SETUP_TIPS_ENABLED='))
                assert ('true' in line) is not enabled, line
                page.evaluate('loadConfig({force: true})')
                assert planner.is_checked() is enabled
                assert tips.is_checked() is not enabled
                expect(verbose).not_to_be_checked()
            invalid = page.request.post(server.base_url + '/api/config', data={'task_planner_feed': 'off'})
            assert invalid.status == 400
            assert page.request.get(server.base_url + '/api/config').json()['task_planner_feed'] is True

            # Identical titles and a later rename cannot move completion to another task.
            page.evaluate("""
                () => {
                  const state = {group_id: 'typed-card', turn_id: 'typed-turn', text: 'legacy text ignored',
                                 status_kind: 'task_summary', include_activity: false};
                  const card = {planner: 'Parallel Mission', subject: '比較', title: 'Running 2 tasks in parallel'};
                  updateTaskStatusCard({...state, planner_card: {...card, rows: [
                    {task_id: 'a', label: '確認', glyph: '☑'},
                    {task_id: 'b', label: '確認', glyph: '☐'},
                  ]}});
                  updateTaskStatusCard({...state, planner_card: {...card, rows: [
                    {task_id: 'a', label: '確認済み', glyph: '☐'},
                    {task_id: 'b', label: '確認', glyph: '◐'},
                  ]}});
                }
            """)
            card = page.locator('[data-task-group-id="typed-card"] .task-status-card')
            expect(card.locator('.task-status-row.complete')).to_contain_text('確認済み')
            expect(card.locator('.task-status-row.running')).to_contain_text('確認')
            expect(card).not_to_contain_text('legacy text ignored')

            page.evaluate("""
                () => updateTaskStatusCard({
                  group_id: 'new-group', turn_id: 'typed-turn', text: 'legacy text ignored',
                  status_kind: 'task_summary', include_activity: false,
                  planner_card: {planner: 'Sequential Mission', subject: '別の依頼', title: 'Working on 1 task',
                                 rows: [{task_id: 'a', label: '新しい確認', glyph: '☐'}]},
                })
            """)
            new_card = page.locator('[data-task-group-id="new-group"] .task-status-card')
            expect(new_card.locator('.task-status-row.pending')).to_contain_text('新しい確認')
            expect(new_card.locator('.task-status-row.complete')).to_have_count(0)

            page.evaluate("""
                () => {
                  const state = {group_id: 'scheduled', turn_id: 'scheduled-turn',
                                 text: 'legacy text ignored', status_kind: 'task_summary'};
                  const card = {heading: '**SCHEDULED TASK: レポート**', planner: '', title: '', subject: ''};
                  updateTaskStatusCard({...state, planner_card: {...card, note: '結果を準備中',
                    rows: [{task_id: 'cron-run', glyph: '✓', label: '完了'}]}});
                  updateTaskStatusCard({...state, terminal: true, planner_card: {...card, note: '承認が必要',
                    rows: [{task_id: 'cron-run', glyph: '▤', label: '待機中'}]}});
                }
            """)
            scheduled_card = page.locator('[data-task-group-id="scheduled"] .task-status-card')
            expect(scheduled_card).to_contain_text('SCHEDULED TASK: レポート')
            expect(scheduled_card.locator('.task-status-row.waiting')).to_contain_text('待機中')
            expect(scheduled_card.locator('.task-status-note')).to_have_text('承認が必要')
            expect(scheduled_card.locator('.task-status-row.complete')).to_have_count(0)
        finally:
            browser.close()
            pw.stop()


def test_websocket_native_dispatch_defaults_activity_from_chat_setting(tmp_path, monkeypatch):
    import json
    import threading
    from fastapi.testclient import TestClient
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.chat_operator import set_activity_trace_enabled_for_chat
    from nullion.task_decomposer import _DECOMPOSE_SYSTEM_PROMPT
    from nullion.tools import ToolRegistry
    from nullion.web_app import create_app
    from tests.e2e.test_quoted_reply_review_and_cleanup import isolate
    from tests.workflow_provider_protocol import workflow_provider_reply

    runtime = isolate(tmp_path, monkeypatch)
    monkeypatch.setenv('NULLION_TASK_DECOMPOSITION_ENABLED', 'true')
    monkeypatch.setenv('NULLION_MULTI_AGENT_ENABLED', 'true')
    monkeypatch.setenv('NULLION_TASK_PLANNER_FEED_MODE', 'task')
    monkeypatch.setenv('NULLION_ACTIVITY_TRACE_ENABLED', 'true')
    conversation = 'web:planner-default-activity'
    set_activity_trace_enabled_for_chat(runtime, chat_id=conversation, enabled=False)
    registry = ToolRegistry()
    runtime.active_tool_registry = registry
    release = threading.Event()

    class Model:
        def create(self, **kwargs):
            if _DECOMPOSE_SYSTEM_PROMPT in str(kwargs.get('system', '')):
                return {'stop_reason': 'end_turn', 'content': [{'type': 'text', 'text': json.dumps({
                    'disposition': 'parallel_mission', 'needs_clarification': False,
                    'clarification_question': None, 'routing_evidence': ['model_structured_plan'],
                    'tasks': [{'title': title, 'description': title, 'tool_scope': [],
                        'priority': 'normal', 'dependencies': [], 'context_key_in': None,
                        'context_key_out': None, 'required_inputs': [], 'can_start': True}
                        for title in ['選択肢 A', '選択肢 B']]})}]}
            protocol = workflow_provider_reply(kwargs, completion=True)
            if protocol is not None:
                return protocol
            assert release.wait(10)
            return {'stop_reason': 'end_turn', 'content': [{'type': 'text', 'text': '結果: A37 and B73.'}]}

    orchestrator = AgentOrchestrator(model_client=Model())
    try:
        with TestClient(create_app(runtime, orchestrator, registry)) as client, client.websocket_connect('/ws/chat') as socket:
            socket.send_json({'text': '/planner 二つの選択肢を比較してください。',
                'conversation_id': conversation, 'turn_id': 'turn:planner-default', 'stream': False})
            events = []
            try:
                while True:
                    event = socket.receive_json()
                    events.append(event)
                    if event.get('type') == 'done' and event.get('turn_id') == 'turn:planner-default':
                        break
                assert not [event for event in events if event.get('type') == 'error'], events
                summaries = [event for event in events if event.get('type') == 'task_status'
                    and event.get('status_kind') == 'task_summary'
                    and event.get('turn_id') == 'turn:planner-default']
                assert summaries, events
                summary = summaries[-1]
                assert summary['conversation_id'] == conversation
                assert summary['include_activity'] is False
                assert summary['group_id'] and '選択肢 A' in summary['text'] and '選択肢 B' in summary['text']
                card = summary['planner_card']
                assert '二つの選択肢を比較してください。' in card['subject']
                assert [row['label'] for row in card['rows']] == ['選択肢 A', '選択肢 B']
                assert len({row['task_id'] for row in card['rows']}) == 2
                runs = runtime.store.list_mini_agent_runs()
                assert len(runs) == 2
                assert any(str(getattr(run.status, 'value', run.status)) in {'pending', 'running'} for run in runs)
                turns = runtime.store.list_conversation_events(conversation)
                assert any(row.get('output', {}).get('task_group_id') == summary['group_id']
                    for turn in turns if turn.get('event_type') == 'conversation.chat_turn'
                    for row in turn.get('tool_results', []))
            finally:
                release.set()
    finally:
        release.set()
        orchestrator.shutdown_dispatcher_sync()

@pytest.mark.parametrize('repeat', [None, '9'], ids=['direct-selection', 'invalid-first'])
def test_web_resumes_planner_with_structured_numbered_clarification(tmp_path, monkeypatch, repeat):
    import json

    from fastapi.testclient import TestClient
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.task_decomposer import _DECOMPOSE_SYSTEM_PROMPT
    from nullion.tools import ToolRegistry
    from nullion.web_app import create_app
    from tests.e2e.test_quoted_reply_review_and_cleanup import isolate
    from tests.workflow_provider_protocol import workflow_provider_reply

    runtime = isolate(tmp_path, monkeypatch)
    monkeypatch.setenv('NULLION_TASK_DECOMPOSITION_ENABLED', 'true')
    monkeypatch.setenv('NULLION_MULTI_AGENT_ENABLED', 'true')
    registry = ToolRegistry()
    runtime.active_tool_registry = registry
    planned = []

    class Model:
        def create(self, **kwargs):
            if _DECOMPOSE_SYSTEM_PROMPT in str(kwargs.get('system', '')):
                planned.append(json.dumps(kwargs['messages'], ensure_ascii=False))
                plan = {
                    'disposition': 'clarification', 'needs_clarification': True,
                    'clarification_question': 'どちらにしますか？',
                    'clarification_options': ['北館', '南館'], 'tasks': [],
                }
                if len(planned) > 1:
                    assert 'User clarification:' in planned[-1] and '南館' in planned[-1]
                    plan.update(clarification_question='南館を確認しました。日付を入力してください。', clarification_options=[])
                return {'stop_reason': 'end_turn', 'content': [{'type': 'text', 'text': json.dumps(plan)}]}
            protocol = workflow_provider_reply(kwargs, completion=True)
            if protocol is not None:
                return protocol
            return {'stop_reason': 'end_turn', 'content': [{'type': 'text', 'text': 'Unexpected path.'}]}

    orchestrator = AgentOrchestrator(model_client=Model())
    conversation_id = 'web:typed-planner-clarification'
    try:
        with TestClient(create_app(runtime, orchestrator, registry)) as client:
            question = client.post('/api/chat', json={'text': '/planner 美術館の訪問を計画して。',
                'conversation_id': conversation_id}).json()['text']
            assert '1. 北館' in question and '2. 南館' in question
            previous = runtime.store.latest_conversation_event_after_reset(conversation_id, 'conversation.chat_turn')
            assert previous['numbered_choices'] == ['北館', '南館']
            if repeat:
                reprompt = client.post('/api/chat', json={'text': repeat, 'conversation_id': conversation_id}).json()['text']
                assert '1. 北館' in reprompt and '2. 南館' in reprompt
                assert len(planned) == 1
            followup = client.post('/api/chat', json={'text': '２', 'conversation_id': conversation_id}).json()['text']
            assert '南館を確認しました' in followup
            assert len(planned) == 2
    finally:
        orchestrator.shutdown_dispatcher_sync()
