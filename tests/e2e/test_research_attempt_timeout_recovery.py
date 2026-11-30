"""A model attempt timeout cannot retire a still-budgeted native source read."""
import json
import os
import statistics
import threading
import time

import pytest

from tests.workflow_provider_protocol import is_tool_scope_request, workflow_provider_reply

pytestmark = pytest.mark.skipif(os.environ.get('NULLION_RUN_E2E') != '1', reason='Container E2E only')


def test_retried_model_can_read_once_without_resetting_the_request_budget(tmp_path, monkeypatch, record_property):
    from datetime import UTC, datetime
    from fastapi.testclient import TestClient
    from nullion import agent_orchestrator, preferences, web_app
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.policy import BoundaryKind, GLOBAL_PERMISSION_PRINCIPAL, BoundaryPolicyRule, PolicyMode
    from nullion.runtime import bootstrap_persistent_runtime
    from nullion.tools import ToolRegistry, register_web_fetch_tool

    monkeypatch.setenv('NULLION_HOME', str(tmp_path/'home'))
    monkeypatch.setenv('NULLION_ENV_FILE', str(tmp_path/'home'/'.env'))
    monkeypatch.setenv('NULLION_DIRECT_WEB_FETCH_ENABLED', '1')
    for key in ('NULLION_TASK_DECOMPOSITION_ENABLED', 'NULLION_MULTI_AGENT_ENABLED',
                'NULLION_SKILL_LEARNING_ENABLED', 'NULLION_DOCTOR_ENABLED'):
        monkeypatch.setenv(key, '0')
    monkeypatch.setattr(preferences, '_PREFS_PATH', tmp_path/'home'/'preferences.json')
    monkeypatch.setattr(web_app, '_schedule_web_builder_reflection', lambda *a, **kw: None)
    monkeypatch.setattr(web_app, '_schedule_web_no_tool_memory_capture', lambda *a, **kw: None)
    monkeypatch.setattr(agent_orchestrator, '_agent_model_timeout_seconds', lambda: .04)
    runtime = bootstrap_persistent_runtime(tmp_path/'runtime.db')
    runtime.store.add_boundary_policy_rule(BoundaryPolicyRule(
        rule_id='fixture-network', principal_id=GLOBAL_PERMISSION_PRINCIPAL,
        kind=BoundaryKind.OUTBOUND_NETWORK, mode=PolicyMode.ALLOW, selector='*',
        created_by='fixture-user', created_at=datetime.now(UTC)))
    registry = ToolRegistry(); reads=[]
    def fetch(url, timeout):
        reads.append(url)
        return {'url':url, 'status_code':200, 'text':'Verified sample value: 37.'}
    from nullion import tools as tools_module
    monkeypatch.setattr(tools_module, '_default_web_fetcher', fetch)
    register_web_fetch_tool(registry, fetch)

    class Model:
        attempts = 0
        completed_read = False
        def __init__(self, slow):
            self.slow=slow; self.release=threading.Event()
        def create(self, **kw):
            protocol=workflow_provider_reply(kw, completion=True)
            if protocol is not None: return protocol
            names={tool['name'] for tool in kw.get('tools', [])}
            def text(value): return {'stop_reason':'end_turn','content':[{'type':'text','text':value}]}
            def tool(name, arguments):
                return {'stop_reason':'tool_use','content':[{'type':'tool_use','id':name+str(self.attempts),
                    'name':name,'input':arguments}]}
            if 'select_attachment_format' in names:
                return tool('select_attachment_format', {'extension':None,'confidence':1})
            if not names: return text('{}')
            if not self.slow: return text('READY37')
            if 'web_fetch' not in names:
                assert self.attempts == 0, 'Source tools were retired after one attempt timeout'
                return tool('request_tool_scope', {'capabilities':['web'], 'tool_names':['web_fetch'],
                    'required_tool_names':['web_fetch']})
            self.attempts+=1
            if self.attempts == 1:
                self.release.wait(2)
                return text('LATE_RESPONSE_MUST_BE_DISCARDED')
            if self.attempts == 2:
                return tool('web_fetch', {'url':'https://source.test/value'})
            assert self.attempts == 3
            self.completed_read=True
            return text('Verified sample value: 37. Source: https://source.test/value')

    samples=[]; retry_counts=[]
    for index,prompt in enumerate(('Read the sample source and report its value.',
            'Lee la fuente de muestra e informa su valor.', '資料を読み、その値を報告してください。')):
        for slow in (True, False):
            model=Model(slow); runtime.model_client=model
            cid=f'web:attempt-recovery:{index}:{slow}'
            try:
                with TestClient(web_app.create_app(runtime,
                        orchestrator=AgentOrchestrator(model_client=model), registry=registry)) as client:
                    started=time.perf_counter()
                    response=client.post('/api/chat',json={'text':prompt if slow else 'READY37', 'conversation_id':cid})
                    samples.append(time.perf_counter()-started)
                    data=response.json(); assert response.status_code == 200, data
                    assert not data.get('artifacts') and 'LATE_RESPONSE' not in data['text'], data
                    turns=runtime.store.list_recent_conversation_events(cid,event_type='conversation.chat_turn')
                    turn=turns[-1]; results=turn.get('tool_results', [])
                    source_reads=[r for r in results if r.get('tool_name')=='web_fetch']
                    if slow:
                        assert len(source_reads)==1 and source_reads[0]['status']=='completed', turn
                        assert turn['response_fulfilled'] is True and '37' in data['text'], turn
                        assert model.completed_read and model.attempts==3
                        failures=runtime.store.list_recent_conversation_events(cid,event_type='conversation.model_failure')
                        assert len(failures)==1 and failures[0]['failure_kind']=='local_attempt_deadline', failures
                        assert failures[0]['elapsed_ms'] >= 40 and 'http_status' not in failures[0]['provider_error']
                        retry_counts.append(len(failures))
                    else:
                        assert data['text']=='READY37' and not results, turn
            finally:
                model.release.set()
    assert len(reads)==3 and retry_counts==[1,1,1]
    record_property('elapsed_seconds',json.dumps(samples))
    assert statistics.mean(samples)<1.5 and max(samples)<3, samples


@pytest.mark.parametrize('mode', ['retry_answer', 'double_timeout', 'misplanned_reply', 'misplanned_enriched',
    'misplanned_timeout', 'misplanned_bad_citations', 'incomplete_draft', 'typed_rows', 'legacy_commentary',
    'wrong_details', 'single_fact_timeout'])
def test_telegram_keeps_captured_rows_when_the_model_drops_them(tmp_path, monkeypatch, mode):
    import asyncio
    from types import SimpleNamespace

    from playwright.sync_api import sync_playwright

    from nullion import agent_orchestrator, telegram_app
    from nullion.config import load_settings
    from nullion.plugins.browser_plugin.browser_reads import text_links_script
    from nullion.tools import ToolRegistry, ToolResult, ToolRiskLevel, ToolSideEffectClass, ToolSpec
    from tests.e2e.test_quoted_reply_review_and_cleanup import call, isolate, text

    runtime = isolate(tmp_path, monkeypatch)
    monkeypatch.setattr(agent_orchestrator, '_agent_model_timeout_seconds', lambda: .08)
    monkeypatch.setenv('NULLION_CODE_MODE', 'off')
    monkeypatch.setenv('NULLION_TASK_DECOMPOSITION_ENABLED', '0')
    url = 'https://source.test/listing'
    url_from_prompt = (url + '?utm_source=Newsletter&utm_campaign=campaign-plan&utm_medium=email'
                       '&utm_term=archived&goal=0_account-campaign-123456&mc_cid=campaign')
    prompt = f'{url_from_prompt} 開催日と最寄り駅を一覧にして'
    with sync_playwright() as playwright:
        browser = playwright.chromium.launch(headless=True)
        page = browser.new_page()
        page.set_content(
            '<main><article><h1>催し一覧</h1><div><h2>森の音楽祭</h2><p>6月1日 · 森駅</p>'
            '<aside><h2>ニュースレター</h2></aside>'
            '<h2>湖の夏祭り</h2><p>6月2日 · 湖駅</p><h2>丘の展覧会</h2><p>6月3日 · 丘駅</p></div></article>'
            '<article><h2>関連リンク</h2></article></main>')
        capture = page.evaluate(text_links_script(capture_text=True, capture_sections=True))
        browser.close()
    assert [row['title'] for row in capture['section_records']] == ['森の音楽祭', '湖の夏祭り', '丘の展覧会']

    registry = ToolRegistry()
    reads = []

    def read(invocation):
        reads.append(invocation.invocation_id)
        return ToolResult(invocation.invocation_id, invocation.tool_name, 'completed', {
            'result_kind': 'browser_page_collection',
            'pages': [{'status': 'completed', 'read_kind': 'text', 'requested_url': url, 'page_url': url}],
            'documents': [{**capture, 'url': url}], 'completed_pages': 1, 'requested_pages': 1,
        })

    registry.register(ToolSpec('browser_read_pages', 'Read pages', ToolRiskLevel.LOW,
        ToolSideEffectClass.READ, False, 3, capability_tags=('web',),
        input_schema={'type': 'object'}), read)
    runtime.active_tool_registry = registry

    class Model:
        def __init__(self):
            self.phase = 0
            self.release = threading.Event()
            self.observed = {}

        def create(self, **kwargs):
            if protocol := workflow_provider_reply(kwargs, completion=True):
                return protocol
            if is_tool_scope_request(kwargs):
                return text('{"capabilities":[],"confidence":1}')
            self.phase += 1
            names = {tool['name'] for tool in kwargs.get('tools', ())}
            if self.phase == 1:
                outcomes = [{'id': 'date', 'description': '開催日'}, {'id': 'station', 'description': '最寄り駅'}]
                if mode.startswith('misplanned') or mode == 'legacy_commentary':
                    outcomes.append({'id': 'layout', 'kind': 'artifact', 'description': '一覧'})
                return call('request_tool_scope', {'capabilities': ['web'], 'tool_names': ['browser_read_pages'],
                    'required_tool_names': ['browser_read_pages'], 'required_outcomes': outcomes,
                    **({'inline_source_table': True} if mode not in {'legacy_commentary', 'single_fact_timeout'} else {}),
                    **({'table_delivery': 'inline'} if mode == 'retry_answer' else {})})
            if self.phase == 2:
                return call('browser_read_pages', {'pages': [{'url': url}]})
            self.observed[self.phase] = (names, kwargs.get('messages'))
            if self.phase == 3 and mode in {'misplanned_reply', 'typed_rows', 'legacy_commentary'}:
                return call('present_research_answer', {
                    'answer': '先ほどの表を訂正します。', 'outcome_updates': [],
                })
            if self.phase == 3 and mode == 'incomplete_draft':
                return {**text('| 催し | 開催日 |\n|---|---|\n| 森の音楽祭 | UNVERIFIED_CURRENT_DRAFT |'),
                    'completion': {'status': 'incomplete', 'reason': 'length'}}
            if self.phase in {3, 4} and mode == 'misplanned_bad_citations':
                return call('present_research_answer', {
                    'answer': 'UNVERIFIED_CURRENT_DRAFT',
                    'outcome_updates': [{'id': 'date', 'status': 'verified', 'evidence': [{'evidence_ref': 'E' + '0' * 16}]}],
                })
            if (self.phase == 4 and mode == 'retry_answer') or (
                    self.phase == 3 and mode in {'misplanned_enriched', 'wrong_details'}):
                from nullion.prompt_injection import UNTRUSTED_TOOL_OUTPUT_BOUNDARY_START

                if mode in {'misplanned_enriched', 'wrong_details'}:
                    evidence = kwargs['messages'][-1]['content'][0]['text']
                else:
                    evidence = kwargs['messages'][0]['content'][1]['text']
                payload = json.JSONDecoder().raw_decode(
                    evidence.split(UNTRUSTED_TOOL_OUTPUT_BOUNDARY_START, 1)[1].lstrip())[0]
                items = (payload.get('article') or payload)['sections']
                answer = ('| # | 催し | 開催日 | 最寄り駅 |\n|---|---|---|---|\n'
                    '| 1 | 森の音楽祭 | 6月1日 | 森駅 |\n| 2 | 湖の夏祭り | 6月2日 | 湖駅 |\n'
                    '| 3 | 丘の展覧会 | 6月3日 | 丘駅 |')
                if mode == 'wrong_details':
                    answer = answer.replace('丘駅', '誤った駅')
                return call('present_research_answer', {
                    'answer': answer,
                    'outcome_updates': [
                        {'id': 'date', 'status': 'verified', 'evidence': [
                            {'evidence_ref': row['detail_evidence_ref']} for row in items]},
                        {'id': 'station', 'status': 'verified', 'evidence': [
                            {'evidence_ref': row['detail_evidence_ref']} for row in items]},
                    ],
                })
            self.release.wait(2)
            return text('LATE_REPLY_MUST_NOT_BE_DELIVERED')

    model = Model()
    orchestrator = agent_orchestrator.AgentOrchestrator(model_client=model)
    service = telegram_app.ChatOperatorService(runtime=runtime, settings=load_settings(env={
        'NULLION_TELEGRAM_OPERATOR_CHAT_ID': '77', 'NULLION_TELEGRAM_CHAT_ENABLED': 'true',
        'NULLION_TELEGRAM_BOT_TOKEN': '123456:abcdefghijklmnopqrstuvwxyz',
    }), bot_token='fixture', operator_chat_id='77', model_client=model, agent_orchestrator=orchestrator)
    sent = []

    class Message:
        chat_id = message_id = 77
        from_user = chat = SimpleNamespace(id=77, send_action=lambda **_: asyncio.sleep(0))
        caption = reply_to_message = None
        text = prompt

        def __init__(self, text=prompt, message_id=77):
            self.text = text
            self.message_id = message_id

        async def reply_text(self, value, **kwargs):
            sent.append(value)
            return SimpleNamespace(message_id=78)

    async def run():
        from nullion.table_delivery import TableDeliveryScope

        context = SimpleNamespace(bot=SimpleNamespace(id=888))
        await service.on_message(SimpleNamespace(message=Message(), update_id=719), context)
        scope = TableDeliveryScope('telegram', '77', '77')
        if runtime.store.latest_conversation_event_after_reset('telegram:77', scope.event_type()):
            assert any('1. Show the rows in chat' in part for part in sent)
            sent.clear()
            await service.on_message(SimpleNamespace(message=Message('1', 79), update_id=720), context)

    try:
        asyncio.run(run())
    finally:
        model.release.set()
    reply = '\n'.join(sent)
    events = runtime.store.list_recent_conversation_events('telegram:77', event_type='conversation.model_failure')
    turns = runtime.store.list_recent_conversation_events('telegram:77', event_type='conversation.chat_turn')
    assert len(reads) == 1, reply
    assert 'ニュースレター' not in reply and 'LATE_REPLY' not in reply and 'UNVERIFIED_CURRENT_DRAFT' not in reply, reply
    if mode in {'single_fact_timeout', 'wrong_details'}:
        assert turns[-1]['response_fulfilled'] is False
        if mode == 'single_fact_timeout':
            assert 'timed out' in reply and '森の音楽祭' not in reply
        else:
            assert '丘の展覧会' in reply
        return

    assert all(label in reply for label in ('森の音楽祭', '湖の夏祭り', '丘の展覧会', '6月3日', '丘駅')), reply
    assert reply.count('丘の展覧会') == 1
    if mode.startswith('misplanned') or mode in {'typed_rows', 'legacy_commentary', 'incomplete_draft'}:
        from nullion.request_outcomes import unfinished_event_outcomes

        assert '先ほどの表' not in reply and ('最寄り駅' in reply or mode == 'misplanned_timeout')
        assert turns[-1]['response_fulfilled'] is (mode == 'misplanned_enriched')
        if mode != 'misplanned_enriched':
            obligations = {row['id'] for row in unfinished_event_outcomes(turns[-1])}
            assert 'layout' in obligations if mode == 'legacy_commentary' else 'layout' not in obligations
        assert model.phase == (4 if mode in {'misplanned_timeout', 'misplanned_bad_citations'} else 3)
        if mode == 'misplanned_timeout':
            assert [event['research_phase'] for event in events] == ['research', 'research']
        else:
            assert not events
    else:
        assert model.phase == 4, (reply, model.phase)
        assert {'present_research_answer', 'browser_read_pages'} <= model.observed[4][0]
        assert len(model.observed[4][1]) == 1 < len(model.observed[3][1])
        assert [event['research_phase'] for event in events] == (
            ['research'] if mode == 'retry_answer' else ['research', 'research'])
