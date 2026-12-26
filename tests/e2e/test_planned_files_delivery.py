"""Real writers, archive, SQLite, chat and Telegram upload. Only the model and Telegram's API are scripted."""
import asyncio
import io
import json
import os
import re
import zipfile
from pathlib import Path
from types import SimpleNamespace

import pytest

pytestmark = pytest.mark.skipif(os.environ.get('NULLION_RUN_E2E') != '1', reason='Container E2E')

FACTS = 'Venus turns once in 243 Earth days, which is longer than its year of 225 Earth days.'
PAGE = ('<!doctype html><html lang="en"><head><meta charset="utf-8"><title>Venus</title>'
        '<link rel="stylesheet" href="styles.css"></head><body><h1>Venus</h1><p>' + FACTS + '</p></body></html>')
ALONE = ('<!doctype html><html lang="en"><head><meta charset="utf-8"><title>Venus</title>'
         '<style>body{color:#222}</style></head><body><h1>Venus</h1><p>' + FACTS + '</p></body></html>')
CAPTION = {'en': 'Your three files are ready.', 'ja': '三つのファイルができました。'}
PROMPT = {'en': 'Write two facts about Venus as a table, a page that works alone, and a zipped page with its stylesheet.',
          'ja': '金星の事実を表、単独で開けるページ、スタイルシート付きページのZIPにまとめてください。'}


@pytest.mark.parametrize('surface', ['api', 'telegram'])
@pytest.mark.parametrize('language,settled,dropped_command', [
    ('en', True, False), ('ja', True, False), ('en', False, False), ('en', True, True), ('ja', True, True)])
def test_the_files_and_the_message_always_agree(tmp_path, monkeypatch, surface, language, settled, dropped_command):
    """A finished plan sends each file once. An open choice sends none and says so once.

    A command that only the first plan asked for, and that never ran, changes nothing.
    """
    from fastapi.testclient import TestClient
    from nullion import tools
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.artifacts import artifact_root_for_principal
    from nullion.config import NullionSettings, TelegramSettings
    from nullion.messaging_turn_graph import PlatformChatRequest, run_platform_chat_request
    from nullion.telegram_app import _deliver_reply
    from nullion.telegram_turn_graph import plan_telegram_post_run_delivery
    from nullion.web_app import create_app
    from tests.e2e.test_quoted_reply_review_and_cleanup import isolate, text, call
    from tests.workflow_provider_protocol import workflow_provider_reply

    runtime = isolate(tmp_path, monkeypatch)
    conversation = 'web:planned-files' if surface == 'api' else 'telegram:90210'
    root = artifact_root_for_principal(conversation)
    web = root / 'web'
    web.mkdir(parents=True, exist_ok=True)
    table, alone, page, sheet, bundle = (root / 'facts.csv', root / 'facts.html', web / 'index.html',
                                         web / 'styles.css', root / 'web.zip')
    registry = tools.ToolRegistry(filesystem_allowed_roots=[tmp_path])
    made = {}

    def recorded(handler):
        def run(invocation):
            result = handler(invocation)
            made[str(invocation.arguments.get('path') or invocation.arguments.get('output_path'))] = result
            return result
        return run

    writer = recorded(tools._build_file_write_handler(tmp_path, allowed_roots=[tmp_path]))
    archiver = recorded(tools._build_archive_create_handler(tmp_path, allowed_roots=[tmp_path]))
    for name, handler in (('file_write', writer), ('archive_create', archiver)):
        registry.register(tools.ToolSpec(name, name, tools.ToolRiskLevel.LOW, tools.ToolSideEffectClass.WRITE,
                                         False, 10), handler)
    ran = []
    registry.register(tools.ToolSpec('terminal_exec', 'terminal_exec', tools.ToolRiskLevel.LOW,
        tools.ToolSideEffectClass.DANGEROUS_EXEC, False, 10, capability_tags=('local_shell',)), ran.append)
    writes = [(table, 'fact,source\nVenus turns once in 243 Earth days,NASA\nIts year lasts 225 Earth days,NASA\n'),
              (alone, ALONE), (page, PAGE), (sheet, 'body{color:#222}')]

    class Model:
        phase = 0
        choices = 0
        first_plan = dropped_command

        def create(self, **kw):
            protocol = workflow_provider_reply(kw, completion=True)
            if protocol is not None:
                return protocol
            names = {tool['name'] for tool in kw.get('tools') or ()}
            if names == {'select_artifact_delivery'}:
                self.choices += 1
                rows = json.loads(re.search(r'^\[\{"candidate_id".*$', kw['messages'][0]['content'][0]['text'], re.M)[0])
                if not settled:
                    return call('select_artifact_delivery', {'status': 'none_ready', 'selected_ids': [],
                                                             'reason': 'Not decided'})
                return call('select_artifact_delivery', {'status': 'selected', 'reason': 'All requested files',
                    'selected_ids': [row['candidate_id'] for row in rows if row['filename'] != 'index.html'],
                    'required_html_variants': ['linked', 'self_contained']})
            if not names:
                return text('{}')
            outcomes = [{'id': key, 'kind': 'artifact', 'description': key} for key in ('table', 'alone', 'zip')]
            if self.first_plan:
                self.first_plan = False
                return call('request_tool_scope', {'capabilities': ['local_files', 'local_shell'],
                    'tool_names': ['file_write', 'terminal_exec'], 'required_tool_names': ['file_write', 'terminal_exec'],
                    'artifact_extensions': ['.csv', '.html', '.zip'], 'required_outcomes': outcomes})
            self.phase += 1
            if self.phase == 1:
                return call('request_tool_scope', {'capabilities': ['local_files'],
                    'tool_names': ['file_write', 'archive_create'],
                    'required_tool_names': ['file_write', 'archive_create'],
                    'artifact_extensions': ['.csv', '.html', '.zip'],
                    'required_outcomes': outcomes})
            if self.phase <= 5:
                path, content = writes[self.phase - 2]
                return call('file_write', {'path': str(path), 'content': content})
            if self.phase == 6:
                return call('archive_create', {'output_path': str(bundle), 'source_paths': [str(page), str(sheet)]})
            if self.phase == 7 and settled:
                # The last plan can name fewer tools than the files needed.
                rest = {'capabilities': ['local_files'], 'tool_names': ['file_write'],
                        'required_tool_names': ['file_write']} if dropped_command else {'capabilities': []}
                return call('request_tool_scope', {**rest, 'outcome_updates': [
                    {'id': key, 'status': 'verified', 'evidence': [{'invocation_id': made[str(path)].invocation_id,
                        'json_pointer': '/artifact_path', 'value': made[str(path)].output['artifact_path']}]}
                    for key, path in (('table', table), ('alone', alone), ('zip', bundle))]})
            assert self.phase < 14, 'Finished files were reworked'
            return text(CAPTION[language])

    model = Model()
    runtime.active_tool_registry = registry
    runtime.model_client = model
    orchestrator = AgentOrchestrator(model_client=model)
    expected = [table, alone, bundle]
    if surface == 'api':
        with TestClient(create_app(runtime, orchestrator, registry)) as client:
            payload = client.post('/api/chat', json={'text': PROMPT[language], 'conversation_id': conversation}).json()
            visible = payload['text']
            sent = {item['name']: client.get(item['url']).content for item in payload['artifacts']}
            count = len(payload['artifacts'])
    else:
        response = run_platform_chat_request(runtime, PlatformChatRequest(text=PROMPT[language],
            conversation_id=conversation, platform='telegram', chat_id='90210',
            settings=NullionSettings(telegram=TelegramSettings(bot_token='123456:abcdefghijklmnopqrstuvwxyz',
                operator_chat_id='90210', chat_enabled=True)),
            agent_orchestrator=orchestrator, allow_mini_agents=False, append_activity_trace=False))
        lines, uploads = [], []

        class Message:
            chat = SimpleNamespace(id=90210)
            message_id = 1

            async def reply_text(self, value, **kw):
                lines.append(value)
                return SimpleNamespace(message_id=2)

            async def reply_document(self, document, **kw):
                uploads.append((Path(kw.get('filename') or document.name).name, document.read()))
                lines.append(kw.get('caption') or '')
                return SimpleNamespace(message_id=3)

        plan = plan_telegram_post_run_delivery(text_for_ack=PROMPT[language], reply=response.text,
            artifact_paths=tuple(response.artifact_paths), runtime=runtime, conversation_id=conversation,
            decision_card=None, stream_final_reply=False, streaming_mode=None, final_only_streaming_mode=None)
        asyncio.run(_deliver_reply(Message(), response.text, artifact_paths=response.artifact_paths,
            tool_results=response.tool_results, principal_id=conversation, delivery_contract=plan.delivery_contract))
        visible, sent, count = '\n'.join(lines), dict(uploads), len(uploads)
    if not settled:
        assert count == 0 and visible.count("couldn't determine which versions") == 1, (visible, sorted(sent))
        assert visible.strip().endswith('should be delivered.'), visible
        return
    # The web lists several files by name; Telegram keeps the written message.
    expected_text = [path.name for path in expected] if surface == 'api' else [CAPTION[language]]
    assert all(part in visible for part in expected_text), (visible, sorted(sent), model.phase, model.choices)
    assert count == 3 and set(sent) == {path.name for path in expected}, (visible, sorted(sent))
    assert all(sent[path.name] == path.read_bytes() for path in expected)
    with zipfile.ZipFile(io.BytesIO(sent['web.zip'])) as archive:
        assert {Path(name).name for name in archive.namelist()} == {'index.html', 'styles.css'}
    turn = next(row for row in reversed(runtime.store.list_conversation_events(conversation))
                if row.get('event_type') == 'conversation.chat_turn')
    assert turn['response_fulfilled'] is True and not ran
    assert {Path(path).name for path in turn['artifact_paths']} == set(sent)
    assert model.choices == 0 and model.phase == 8, (model.choices, model.phase)
