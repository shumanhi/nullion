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
    from nullion import preferences, web_app
    import nullion.agent_turn.prepare as turn_prepare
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
    monkeypatch.setattr(turn_prepare, '_agent_model_timeout_seconds', lambda effort=None: .04)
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
    'wrong_details', 'single_fact_timeout', 'source_link_file_timeout', 'verified_source_timeout',
    'hard_limit', 'hard_limit_slack', 'hard_limit_discord', 'hard_limit_web', 'hard_limit_verified_source'])
def test_telegram_keeps_captured_rows_when_the_model_drops_them(tmp_path, monkeypatch, mode):
    import asyncio
    from types import SimpleNamespace

    from playwright.sync_api import sync_playwright

    from nullion import agent_orchestrator, telegram_app
    import nullion.agent_turn.prepare as turn_prepare
    from nullion.config import load_settings
    from nullion.plugins.browser_plugin.browser_reads import _parse_captured_listings, text_links_script
    from nullion.plugins.browser_plugin.crawl4ai_records import parse_page_references
    from nullion.tools import ToolRegistry, ToolResult, ToolRiskLevel, ToolSideEffectClass, ToolSpec
    from tests.e2e.test_quoted_reply_review_and_cleanup import call, isolate, text

    runtime = isolate(tmp_path, monkeypatch)
    monkeypatch.setattr(turn_prepare, '_agent_model_timeout_seconds', lambda effort=None: .08)
    monkeypatch.setenv('NULLION_CODE_MODE', 'off')
    monkeypatch.setenv('NULLION_TASK_DECOMPOSITION_ENABLED', '0')
    url = 'https://source.test/listing'
    url_from_prompt = (url + '?utm_source=Newsletter&utm_campaign=campaign-plan&utm_medium=email'
                       '&utm_term=archived&goal=0_account-campaign-123456&mc_cid=campaign')
    hard_limit = mode.startswith('hard_limit')
    verified_source = mode in {'verified_source_timeout', 'hard_limit_verified_source'}
    link_only = hard_limit or verified_source or mode in {'single_fact_timeout', 'source_link_file_timeout'}
    prompt = f'{url_from_prompt} 開催日と最寄り駅を一覧にして'
    if mode == 'source_link_file_timeout':
        monkeypatch.setattr(turn_prepare, '_artifact_model_timeout_seconds', lambda: .08)
        prompt += ' report.pdf'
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
    _parse_captured_listings(parse_page_references(capture), capture["url"])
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
                if link_only:
                    outcomes.append({'id': 'sources', 'kind': 'source_link', 'description': '一次資料へのリンク'})
                if mode.startswith('misplanned') or mode == 'legacy_commentary':
                    outcomes.append({'id': 'layout', 'kind': 'artifact', 'description': '一覧'})
                return call('request_tool_scope', {'capabilities': ['web'], 'tool_names': ['browser_read_pages'],
                    'required_tool_names': ['browser_read_pages'], 'required_outcomes': outcomes,
                    **({'artifact_extensions': ['.pdf']} if mode == 'source_link_file_timeout' else {}),
                    **({'inline_source_table': True} if not link_only and mode != 'legacy_commentary' else {}),
                    **({'table_delivery': 'inline'} if mode == 'retry_answer' else {})})
            if self.phase == 2:
                return call('browser_read_pages', {'pages': [{'url': url}]})
            self.observed[self.phase] = (names, kwargs.get('messages'))
            source_ref = {'invocation_id': reads[0], 'json_pointer': '/documents/0/url', 'value': url}
            if verified_source and self.phase == 3:
                updates = [{'id': 'sources', 'status': 'verified', 'evidence': [source_ref]}]
                if hard_limit:
                    from tests.workflow_provider_protocol import shown_pages
                    (page, _), = shown_pages(kwargs).items()
                    assert 'present_research_answer' in names
                    return call('present_research_answer', {
                        'answer': f'[{page}]', 'outcomes': [
                        *({'id': name, 'complete': False, 'still_open': f'{label}は確認できませんでした。', 'evidence': []}
                          for name, label in (('date', '開催日'), ('station', '最寄り駅'))),
                        {'id': 'sources', 'complete': True, 'evidence': [{'page': page}]}]})
                return call('request_tool_scope', {'capabilities': [], 'outcome_updates': updates})
            if hard_limit and self.phase == (4 if verified_source else 3):
                def finding(value):
                    return {'invocation_id': reads[0], 'json_pointer': '/documents/0/text',
                            'value': value, 'text_match': 'unique_substring'}
                return call('request_tool_scope', {
                    'capabilities': [],
                    'outcome_updates': [{'id': name, 'status': 'verified', 'evidence': [ref]} for name, ref in (
                        ('date', finding('6月1日')), ('station', finding('森駅')), ('sources', source_ref))],
                })
            if hard_limit:
                return text(f'開催日は6月1日。最寄り駅は森駅です。 {url}')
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
    class Orchestrator(agent_orchestrator.AgentOrchestrator):
        def run_turn(self, **kwargs):
            if hard_limit:
                context = kwargs.get('tool_flow_context') or {}
                kwargs['tool_flow_context'] = {**context, 'execution_model_call_budget': {
                    'limit': 3 if verified_source else 2, 'baseline': 0}}
                kwargs['user_message'] = f"続きの依頼\n{kwargs['user_message']}"
            return super().run_turn(**kwargs)

        def resume_turn(self, **kwargs):
            if hard_limit:
                previous = kwargs['previous_result']
                assert any(row.invocation_id == reads[0] for row in previous.tool_results)
                principal = 'web:77' if mode == 'hard_limit_web' else 'telegram_chat'
                assert previous.workflow_checkpoint and kwargs['principal_id'] == principal
                assert kwargs['user_message'] == f'続きの依頼\n{prompt}'
                assert kwargs['tool_registry'].get_spec('browser_read_pages')
            result = super().resume_turn(**kwargs)
            if hard_limit:
                self.resume_outcomes = result.workflow_checkpoint['outcomes']
            return result

    orchestrator = Orchestrator(model_client=model)
    settings = load_settings(env={
        'NULLION_TELEGRAM_OPERATOR_CHAT_ID': '77', 'NULLION_TELEGRAM_CHAT_ENABLED': 'true',
        'NULLION_TELEGRAM_BOT_TOKEN': '123456:abcdefghijklmnopqrstuvwxyz',
        'NULLION_SLACK_OPERATOR_USER_ID': '77', 'NULLION_SLACK_ENABLED': 'true',
        'NULLION_DISCORD_OPERATOR_USER_ID': '77', 'NULLION_DISCORD_ENABLED': 'true',
    })

    def service_for(runtime):
        return telegram_app.ChatOperatorService(runtime=runtime, settings=settings, bot_token='fixture',
            operator_chat_id='77', model_client=model, agent_orchestrator=orchestrator,
            chat_channels=('telegram', 'slack', 'discord'))

    service = service_for(runtime)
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

        async def edit_text(self, value, **kwargs):
            sent.append(value)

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
        channel = mode.removeprefix('hard_limit_') if mode in {'hard_limit_slack', 'hard_limit_discord',
                                                               'hard_limit_web'} else 'telegram'
        if channel == 'telegram':
            asyncio.run(run())
        elif channel == 'web':
            from fastapi.testclient import TestClient
            from nullion.web_app import create_app

            with TestClient(create_app(runtime, orchestrator, registry)) as client:
                response = client.post('/api/chat', json={'text': prompt, 'conversation_id': 'web:77'})
                card = response.json()
                assert response.status_code == 200 and card['type'] == 'approval_required', card
                assert card['display_choices'][0] == 'Continue'
                sent.append(f"{card['text']}\n1. {card['display_choices'][0]}")
        else:
            from nullion.messaging_adapters import MessagingIngress, handle_messaging_ingress_result
            response = handle_messaging_ingress_result(service, MessagingIngress(channel, '77', prompt,
                request_id='request-719', message_id='719'))
            sent.append(response.reply or '')
    finally:
        model.release.set()
    reply = '\n'.join(sent)
    events = runtime.store.list_recent_conversation_events('telegram:77', event_type='conversation.model_failure')
    turns = runtime.store.list_recent_conversation_events('telegram:77', event_type='conversation.chat_turn')
    assert len(reads) == 1, reply
    assert 'ニュースレター' not in reply and 'LATE_REPLY' not in reply and 'UNVERIFIED_CURRENT_DRAFT' not in reply, reply
    if hard_limit and verified_source:
        assert turns[-1]['response_fulfilled'] is False and model.phase == 3, reply
        assert '開催日' in reply and '最寄り駅' in reply, reply
        assert reply.count(f'href="{url}"') == 1 and '森の音楽祭' not in reply, reply
        assert not runtime.store.list_approval_requests() and not events
        return
    if hard_limit:
        from nullion.agent_turn_limits import HARD_LIMIT_CHECKPOINT
        from nullion.approvals import ApprovalStatus
        from nullion.runtime import bootstrap_persistent_runtime

        turns = runtime.store.list_recent_conversation_events(f'{channel}:77', event_type='conversation.chat_turn')
        assert turns[-1]['response_fulfilled'] is False and model.phase == (3 if verified_source else 2), reply
        source_heading = 'Sources' if verified_source else 'Pages I opened'
        assert 'Doctor paused this request' in reply and source_heading in reply and url in reply, reply
        assert '1. Continue' in reply and not events, reply
        approval, = runtime.store.list_approval_requests()
        assert approval.status is ApprovalStatus.PENDING
        restarted = bootstrap_persistent_runtime(runtime.checkpoint_path)
        restarted.active_tool_registry = registry
        saved = restarted.store.get_suspended_turn(approval.approval_id)
        assert saved.resume_token[HARD_LIMIT_CHECKPOINT]['conversation_turn_id'] == turns[-1]['turn_id']
        assert not restarted.store.list_permission_grants()
        resumed = service_for(restarted)
        sent.clear()
        if channel == 'telegram':
            async def accept():
                callback = SimpleNamespace(message=Message(), from_user=Message.from_user,
                    answer=lambda *_, **__: asyncio.sleep(0),
                    data=telegram_app._build_callback_data(kind='approval', action='extend_limit_1x',
                                                         record_id=approval.approval_id))
                await resumed.on_callback_query(SimpleNamespace(callback_query=callback, update_id=721),
                                                SimpleNamespace(bot=SimpleNamespace(id=888)))
            asyncio.run(accept())
        elif channel == 'web':
            with TestClient(create_app(restarted, orchestrator, registry)) as client:
                response = client.post(f'/api/approve/{approval.approval_id}', json={'mode': 'limit_2x'})
                assert response.status_code == 200, response.json()
                sent.append(response.json()['resume']['text'])
        else:
            foreign = 'discord' if channel == 'slack' else 'slack'
            result = handle_messaging_ingress_result(resumed, MessagingIngress(foreign, '77',
                f'/approve {approval.approval_id} 1', request_id='attempt-foreign'))
            assert 'different conversation' in result.reply and model.phase == 2
            # This compatibility ingress has no native outbound receipt.
            # Exercise the explicit command displayed on that surface.
            continuation = f'/approve {approval.approval_id}'
            assert continuation in reply
            response = handle_messaging_ingress_result(resumed, MessagingIngress(channel, '77', continuation + ' 1',
                request_id='request-721', message_id='721'))
            sent.append(response.reply or '')
        terminal = restarted.store.list_recent_conversation_events(f'{channel}:77', event_type='conversation.chat_turn')[-1]
        resumed_text = '\n'.join(sent)
        expected_resume_phase = 5 if verified_source else 4
        assert expected_resume_phase <= model.phase <= expected_resume_phase + 2 and len(reads) == 1, resumed_text
        assert all(value in resumed_text for value in ('6月1日', '森駅', url)), resumed_text
        assert all(row['status'] == 'verified' and row['evidence'][0]['invocation_id'] == reads[0]
                   for row in orchestrator.resume_outcomes.values()), orchestrator.resume_outcomes
        assert terminal['turn_id'] == turns[-1]['turn_id'] and terminal['response_fulfilled'] is True, terminal
        assert restarted.store.get_approval_request(approval.approval_id).context['approved_multiplier'] == 1
        assert not restarted.store.list_permission_grants()
        return
    if link_only or mode == 'wrong_details':
        assert turns[-1]['response_fulfilled'] is False
        if link_only:
            source_heading = 'Sources' if verified_source else 'Pages I opened'
            assert source_heading in reply and reply.count(f'href="{url}"') == 1 and '森の音楽祭' not in reply, reply
            assert 'timed out' in reply, reply
            if mode == 'source_link_file_timeout':
                assert 'required report file' in reply, reply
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
        assert model.phase == (4 if mode == 'misplanned_timeout' else 3)
        assert 'UNVERIFIED_CURRENT_DRAFT' not in reply and 'Tool scope updated' not in reply
        if mode == 'misplanned_timeout':
            assert [event['research_phase'] for event in events] == ['research', 'research']
        else:
            assert not events
    else:
        assert model.phase == 4, (reply, model.phase)
        assert {'present_research_answer', 'browser_read_pages'} <= model.observed[4][0]
        assert len(model.observed[4][1]) == 1 < len(model.observed[3][1])
        compact_prompt, = model.observed[4][1]
        assert any(block.get('text', '').startswith('Citation inventory (')
                   for block in compact_prompt['content'])
        assert [event['research_phase'] for event in events] == (
            ['research'] if mode == 'retry_answer' else ['research', 'research'])
