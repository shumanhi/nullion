"""Real chat, shell, SQLite, Web UI and Telegram delivery; only the model/transport are faked."""
from datetime import UTC, datetime
from html import unescape
import asyncio
import json
import os
import shlex
import time
from pathlib import Path
from types import SimpleNamespace

import pytest

pytestmark = pytest.mark.skipif(os.environ.get('NULLION_RUN_E2E') != '1', reason='Container E2E only')

CASES = [
    ('What are some of the privacy concerns connecting Gemini with gmail?',
     '1. You need to review which services can access your email.\n2. Connected apps can process message content.'),
    ('¿Qué riesgos de privacidad tiene conectar un asistente con mi correo?',
     'Revisa los permisos y las políticas de conservación del correo antes de conectar una aplicación.'),
    ('メールとアシスタントを接続するときのプライバシー上の懸念は？',
     '接続するアプリの権限と、メールの内容がどのように処理されるかを確認してください。'),
]


def setup(tmp_path, monkeypatch, probe):
    from nullion import chat_store
    from nullion.runtime import bootstrap_persistent_runtime
    from nullion.tools import create_core_tool_registry
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.approvals import create_permission_grant
    from nullion.policy import OPERATOR_PERMISSION_PRINCIPAL
    from test_memory_and_document_recall_contract import ScriptedProvider, response, tool
    home = tmp_path/'home'
    for name, value in {'NULLION_HOME':home, 'NULLION_ENV_FILE':home/'.env',
        'NULLION_WORKSPACE_STORAGE_ROOT':home/'workspaces', 'NULLION_MEMORY_ENABLED':'0',
        'NULLION_TASK_PLANNER_FEED_MODE':'off', 'NULLION_ACTIVITY_TRACE_ENABLED':'0',
        'NULLION_TERMINAL_ENABLED':'1', 'NULLION_CHAT_STARTUP_WARMUP':'0'}.items():
        monkeypatch.setenv(name, str(value))
    monkeypatch.setattr(chat_store, '_store', None)
    runtime = bootstrap_persistent_runtime(home/'runtime.db')
    registry = create_core_tool_registry(workspace_root=home)
    runtime.store.add_permission_grant(create_permission_grant(approval_id='fixture-consent',
        principal_id=OPERATOR_PERMISSION_PRINCIPAL, permission='tool:terminal_exec',
        granted_by='fixture', granted_at=datetime.now(UTC)))
    # A real approval is saved. Web's status refresh reloads the saved state.
    runtime.checkpoint(force=True)
    class Model(ScriptedProvider):
        scope_calls = 0
        scope_context = []
        chat_calls = 0
        answer = ''
        pending_commands = ()
        def create(self, **kw):
            from tests.workflow_provider_protocol import workflow_provider_reply
            reply = workflow_provider_reply(kw, reasoned=True)
            if reply is not None: return reply
            if 'assistant_no_tool_draft' in str(kw.get('messages', [])) and not kw.get('tools'):
                self.scope_calls += 1

                time.sleep(.8)  # Former slow recovery dependency must stay off the hot path.
                return response(json.dumps({'requested_tool_names':[], 'required_tool_names':[], 'confidence':1}))
            aux = self.auxiliary(kw)
            if aux is not None:
                return aux
            self.chat_calls += 1
            if self.pending_commands:
                command, *self.pending_commands = self.pending_commands
                return tool('terminal_exec', {'command':command, 'network_mode':'none'})
            return response(self.answer)
    model = Model()
    runtime.model_client = model
    orchestrator = AgentOrchestrator(model_client=model)
    def prepare(answer, commands=None):
        model.answer = answer
        if commands is None:
            commands = ["printf 'Local terminal capability verified.'"] if probe else []
        model.pending_commands = commands
    return runtime, registry, orchestrator, model, prepare


def assert_turn(runtime, conversation, answer, probe):
    events = runtime.store.list_conversation_events(conversation)
    turn = next(row for row in reversed(events) if row.get('event_type') == 'conversation.chat_turn')
    assert turn['assistant_reply'] == answer, turn
    results = turn['tool_results']
    assert [row['tool_name'] for row in results] == (['terminal_exec'] if probe else []), results
    if probe:
        assert results[0]['status'] == 'completed'
        assert results[0]['output']['stdout'] == 'Local terminal capability verified.'
    assert not turn.get('artifact_paths')
    assert not runtime.store.list_approval_requests()


@pytest.mark.parametrize('surface', ['api', 'telegram', 'browser'])
@pytest.mark.parametrize('probe', [False, True])
def test_full_answer_survives_shell_and_plain_turns_stay_fast(tmp_path, monkeypatch, record_property, surface, probe):
    from fastapi.testclient import TestClient
    from nullion.web_app import create_app
    from nullion.chat_operator import handle_chat_operator_message
    from nullion.config import NullionSettings, TelegramSettings
    from nullion.telegram_app import _deliver_reply
    runtime, registry, orchestrator, model, prepare = setup(tmp_path, monkeypatch, probe)
    app = create_app(runtime, orchestrator=orchestrator, registry=registry)
    elapsed = []
    def run(index, prompt, answer, client=None, page=None):
        prepare(answer)
        conversation = 'telegram:90200' if surface == 'telegram' else f'web:answer-{index}'
        before = time.perf_counter()
        if surface == 'api':
            response = client.post('/api/chat', json={'text':prompt, 'conversation_id':conversation})
            assert response.status_code == 200, response.text
            assert response.json()['text'] == answer, response.json()
        elif surface == 'telegram':
            settings = NullionSettings(telegram=TelegramSettings(bot_token='123456:abcdefghijklmnopqrstuvwxyz',
                operator_chat_id='90200', chat_enabled=True))
            reply = handle_chat_operator_message(runtime, prompt, chat_id='90200', settings=settings,
                model_client=model, agent_orchestrator=orchestrator, append_activity_trace=False, allow_mini_agents=False)
            assert reply == answer
            wire = []
            class Message:
                chat = SimpleNamespace(id=90200)
                message_id = index + 1
                async def reply_text(self, text, **kw):
                    wire.append(text)
                    return SimpleNamespace(message_id=index+100)
            asyncio.run(_deliver_reply(Message(), reply, principal_id='telegram:90200'))
            assert wire and unescape(wire[-1]) == answer
        else:
            conversation = page.evaluate("localStorage.getItem('nullion_conversation_id')") or 'web:browser'
            page.locator('#user-input').fill(prompt)
            page.get_by_role('button', name='Send', exact=True).click()
            from playwright.sync_api import expect
            for line in answer.splitlines():
                # Ordered-list numbering is supplied by the browser's <ol>,
                # while textContent contains only each item's authored text.
                rendered = line.split('. ',1)[1] if line[:1].isdigit() and '. ' in line else line
                expect(page.locator('#messages')).to_contain_text(rendered, timeout=15000)
            conversation = next(row['conversation_id'] for row in reversed(runtime.store.list_conversation_events())
                if row.get('event_type') == 'conversation.chat_turn' and row.get('assistant_reply') == answer)
            assert page.get_by_text('Local terminal capability verified.', exact=True).count() == 0
        elapsed.append(time.perf_counter()-before)
        assert_turn(runtime, conversation, answer, probe)
    if surface == 'browser':
        from test_web_surface_contracts import _UvicornThread, _free_port, _open_page
        with _UvicornThread(app, _free_port()) as server:
            playwright, browser, page, errors = _open_page(server.base_url)
            try:
                for index, (prompt, answer) in enumerate(CASES): run(index, prompt, answer, page=page)
                assert not errors, errors
            finally:
                browser.close(); playwright.stop()
    else:
        with TestClient(app) as client:
            for index, (prompt, answer) in enumerate(CASES): run(index, prompt, answer, client=client)
    assert model.scope_calls == 0, model.scope_context
    record_property("provider_call_count", model.chat_calls)
    assert sum(elapsed)/len(elapsed) < (2 if surface == 'browser' else .6), elapsed
    assert max(elapsed) < (3 if surface == 'browser' else 1.2), elapsed
    record_property('chat_latency_seconds', json.dumps(elapsed))
    runtime.checkpoint(force=True)
    from nullion.runtime_persistence import load_runtime_store
    stored = load_runtime_store(runtime.checkpoint_path)
    assert any(row.get('assistant_reply') == CASES[-1][1] for row in stored.list_conversation_events())


@pytest.mark.parametrize("surface", ["api", "telegram"])
def test_shell_discovery_and_diagnostics_preserve_answer(tmp_path, monkeypatch, surface):
    from fastapi.testclient import TestClient
    from nullion.config import NullionSettings, TelegramSettings
    from nullion.telegram_app import ChatOperatorService
    from nullion.web_app import create_app

    prompt = "登録済みのユーザーは何人ですか？"
    answer = "Nullionには4人のユーザーが登録されています。"
    runtime, registry, orchestrator, model, prepare = setup(tmp_path, monkeypatch, probe=False)
    sources = [str(tmp_path / "home" / name) for name in ("fixture-config.json", "fixture-settings.json")]
    (tmp_path / "home").mkdir(exist_ok=True)
    for path in sources:
        Path(path).write_text("{}", encoding="utf-8")
    diagnostics = ["dict;", "TOP_KEYS ['multi_user_enabled', 'users'];", "LIST users 4;"]
    prepare(answer, [shlex.join(["printf", "%s\n", *lines]) for lines in (sources, diagnostics)])
    wire = []

    class Message:
        chat = SimpleNamespace(id=90200, send_action=lambda **kwargs: asyncio.sleep(0))
        message_id = 51003
        reply_to_message = None
        text = prompt

        async def reply_text(self, value, **kwargs):
            wire.append(unescape(value))
            return SimpleNamespace(message_id=51004)

    app = create_app(runtime, orchestrator=orchestrator, registry=registry)
    with TestClient(app) as client:
        if surface == "api":
            conversation = "web:shell-diagnostics"
            response = client.post("/api/chat", json={"text": prompt, "conversation_id": conversation})
            assert response.status_code == 200, response.text
            assert response.json()["text"] == answer
        else:
            conversation = "telegram:90200"
            settings = NullionSettings(telegram=TelegramSettings(bot_token="123456:abcdefghijklmnopqrstuvwxyz",
                operator_chat_id="90200", chat_enabled=True))
            service = ChatOperatorService(runtime=runtime, settings=settings, bot_token=settings.telegram.bot_token,
                operator_chat_id="90200", model_client=model, agent_orchestrator=orchestrator)
            asyncio.run(service.on_message(SimpleNamespace(update_id=51003, message=Message()),
                SimpleNamespace(bot=None)))
            assert wire == [answer]

    turns = runtime.store.list_conversation_events(conversation)
    turn = next(row for row in reversed(turns) if row.get("event_type") == "conversation.chat_turn")
    assert turn["assistant_reply"] == answer
    native = [row for row in turn["tool_results"] if row["tool_name"] == "terminal_exec"]
    assert [row["status"] for row in native] == ["completed", "completed"]
    assert [row["output"]["stdout"].splitlines() for row in native] == [sources, diagnostics]
    assert not turn.get("artifact_paths")
    assert model.chat_calls == 3


@pytest.mark.parametrize('prompt', ['この端末は公開されている動作条件を満たしていますか？',
    '¿Este equipo cumple los requisitos publicados?'])
@pytest.mark.parametrize('mode', ['native', 'code_mode', 'failed_program', 'failed_optional_read'])
def test_chat_verifies_local_observation_and_public_requirement_together(
        tmp_path, monkeypatch, prompt, mode, record_property):
    from fastapi.testclient import TestClient
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.approvals import create_permission_grant
    from nullion.policy import OPERATOR_PERMISSION_PRINCIPAL
    from nullion.tools import ToolResult, ToolRiskLevel, ToolSideEffectClass, ToolSpec, create_core_tool_registry
    from nullion.web_app import create_app
    from tests.e2e.test_quoted_reply_review_and_cleanup import call, isolate
    from tests.e2e.test_research_document_recovery import evidence_packet
    from tests.workflow_provider_protocol import workflow_provider_reply

    runtime = isolate(tmp_path, monkeypatch)
    code_mode = mode != 'native'
    monkeypatch.setenv('NULLION_TERMINAL_ENABLED', '1')
    monkeypatch.setenv('NULLION_CODE_MODE', 'on' if code_mode else 'off')
    monkeypatch.setenv('NULLION_TASK_DECOMPOSITION_ENABLED', '0')
    registry = create_core_tool_registry(workspace_root=tmp_path)
    runtime.active_tool_registry = registry
    runtime.store.add_permission_grant(create_permission_grant(approval_id='fixture-local-consent',
        principal_id=OPERATOR_PERMISSION_PRINCIPAL, permission='tool:terminal_exec',
        granted_by='fixture', granted_at=datetime.now(UTC)))

    diagnostic_line = 'Fixture diagnostic row alpha'
    local_data = 'Mémoire disponible : 24 Gio\n' + diagnostic_line + '\n'
    source = 'https://manual.example.test/requirements'
    requirement = 'Mémoire minimale : 16 Gio'
    answer = '互換性あり。搭載メモリは24 GiB、公開条件は16 GiBです。'
    profile = tmp_path / 'fixture-profile.txt'
    profile.write_text(local_data, encoding='utf-8')
    browser_reads = []

    def fetch(invocation):
        assert invocation.arguments == {'url': source}
        browser_reads.append(invocation.invocation_id)
        return ToolResult(invocation.invocation_id, invocation.tool_name, 'completed', {
            'result_kind': 'browser_page_collection', 'completed_pages': 1,
            'pages': [{'requested_url': source, 'page_url': source, 'status': 'completed', 'read_kind': 'text'}],
            'documents': [{'url': source, 'text': requirement}],
        })

    registry.register(ToolSpec('browser_read_pages', 'Read a public requirement', ToolRiskLevel.LOW,
        ToolSideEffectClass.READ, False, 3, capability_tags=('web',),
        input_schema={'type': 'object', 'properties': {'url': {'type': 'string'}}, 'required': ['url']}), fetch)

    class Model:
        calls = 0
        error = None

        def create(self, **kwargs):
            if reply := workflow_provider_reply(kwargs, completion=False):
                return reply
            self.calls += 1
            try:
                return self.advance(kwargs)
            except Exception as error:
                if self.error is None:
                    self.error = error
                raise

        def advance(self, kwargs):
            if self.calls == 1:
                return call('request_tool_scope', {'capabilities': ['local_shell', 'web'],
                    'tool_names': ['terminal_exec', 'browser_read_pages'],
                    'required_tool_names': ['terminal_exec', 'browser_read_pages'], 'required_outcomes': [
                        {'id': 'installed', 'description': '搭載メモリ'},
                        {'id': 'minimum', 'description': '公開動作条件'},
                        {'id': 'compatibility', 'description': prompt, 'kind': 'computation'},
                    ]})
            if self.calls == 2:
                command = {'command': shlex.join(['cat', str(profile)]), 'network_mode': 'none'}
                assert 'Run required observations separately from optional probes' in registry.get_spec('terminal_exec').description
                if code_mode:
                    program = (f'local = call_tool("terminal_exec", {command!r})\n'
                               f'public = call_tool("browser_read_pages", {{"url": {source!r}}})\n')
                    if mode == 'failed_optional_read':
                        optional = {'command': shlex.join(['cat', str(tmp_path / 'missing-optional.txt')]),
                                    'network_mode': 'none'}
                        program += f'call_tool("terminal_exec", {optional!r})'
                    elif mode == 'failed_program':
                        program += 'raise ValueError("fixture projection error")'
                    else:
                        program += '{"local":local,"public":public,"unused":"x" * 40000}'
                    return call('code_mode', {'tool_names': ['terminal_exec', 'browser_read_pages'], 'code': program})
                return call('terminal_exec', command)
            if self.calls == 3 and not code_mode:
                return call('browser_read_pages', {'url': source})
            assert self.calls == (3 if code_mode else 4)
            assert 'present_research_answer' in {tool['name'] for tool in kwargs['tools']}
            packet = evidence_packet(kwargs['messages'])
            receipt_name = 'code_mode-id' if code_mode else 'terminal_exec-id'
            receipt = next(json.loads(block['content'][0]['text'])
                for message in kwargs['messages'] if isinstance(message.get('content'), list)
                for block in message['content'] if block.get('type') == 'tool_result'
                and block.get('tool_use_id') == receipt_name)
            reference_view = receipt['output'] if code_mode else receipt
            local = next(record for record in reference_view['native_evidence_refs']
                         if record.get('local_command_output') == local_data)
            assert local['inspection_request']['json_pointer'] == '/stdout'
            passage = next(row for record in packet for document in record.get('documents', ())
                for row in document['text_windows'] if row['value'] == requirement)
            local_ref, browser_ref = ({'evidence_ref': record['evidence_ref']} for record in (local, passage))
            return call('present_research_answer', {'answer': answer, 'outcome_updates': [
                {'id': 'installed', 'status': 'verified', 'evidence': [local_ref]},
                {'id': 'minimum', 'status': 'verified', 'evidence': [browser_ref]},
                {'id': 'compatibility', 'status': 'verified', 'evidence': [local_ref, browser_ref]},
            ]})

    conversation = 'web:combined-local-public'
    model = Model()
    with TestClient(create_app(runtime, AgentOrchestrator(model_client=model), registry)) as client:
        started = time.monotonic()
        response = client.post('/api/chat', json={'text': prompt, 'conversation_id': conversation})
        elapsed = time.monotonic() - started
    if model.error:
        raise model.error
    assert response.status_code == 200 and response.json()['text'] == answer, response.text
    assert diagnostic_line not in response.json()['text'] and not response.json().get('artifacts')
    assert model.calls == (3 if code_mode else 4) and len(browser_reads) == 1
    assert elapsed < 4, elapsed
    record_property('combined_research_seconds', elapsed)
    turn = next(event for event in reversed(runtime.store.list_conversation_events(conversation))
        if event.get('event_type') == 'conversation.chat_turn')
    assert turn['response_fulfilled'] is True
    shell, *other_shell = [result for result in turn['tool_results'] if result['tool_name'] == 'terminal_exec']
    assert shell['status'] == 'completed' and shell['output']['stdout'] == local_data
    assert [row['status'] for row in other_shell] == (['failed'] if mode == 'failed_optional_read' else [])
    if code_mode:
        program, = [result for result in turn['tool_results'] if result['tool_name'] == 'code_mode']
        assert program['status'] == ('failed' if mode in {'failed_program', 'failed_optional_read'} else 'completed')
    import sqlite3
    with sqlite3.connect(runtime.checkpoint_path) as conn:
        saved, = conn.execute('SELECT payload FROM workflow_checkpoints WHERE conversation_id=?', (conversation,)).fetchone()
    outcomes = json.loads(saved)['outcomes']
    assert {row['status'] for row in outcomes.values()} == {'verified'}
    assert [row['invocation_id'] for row in outcomes['compatibility']['evidence']] == [shell['invocation_id'], browser_reads[0]]
