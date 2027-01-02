"""Searching for a file names it. It is sent only when the person asks for it.

Real search, file writer, chat, SQLite, job runner and Telegram upload. Only the model and Telegram's API are scripted.
"""
import asyncio
import os
import re
import time
from pathlib import Path
from types import SimpleNamespace

import pytest

pytestmark = pytest.mark.skipif(os.environ.get('NULLION_RUN_E2E') != '1', reason='Container E2E')

OLD, OLDER, NEW = 'steuer-2025.csv', 'steuer-2024.csv', 'neu.csv'
FIND = {'de': 'Wo liegen meine Steuerdateien?', 'ja': '税金のファイルはどこ？'}
SEND = {'de': ('Finde steuer-2025.csv und schick sie mir.', 'schick sie mir'),
        'ja': ('steuer-2025.csv を探して、送ってください。', '送ってください')}
MAKE = {'de': 'Mach mir aus meinen Steuerdateien eine neue CSV.', 'ja': '税金のファイルから新しいCSVを作って。'}


def _world(tmp_path, monkeypatch, conversation, scenario, style, files, evidence):
    from nullion import tools
    from nullion.artifacts import artifact_root_for_principal
    from tests.e2e.test_quoted_reply_review_and_cleanup import call, isolate, text
    from tests.workflow_provider_protocol import workflow_provider_reply

    runtime = isolate(tmp_path, monkeypatch)
    # The real folder name. By it, delivery knows whose file it is.
    monkeypatch.setenv('NULLION_WORKSPACE_STORAGE_ROOT', str(tmp_path / 'workspaces'))
    root = artifact_root_for_principal(conversation)
    archive = root / 'alt'
    archive.mkdir(parents=True, exist_ok=True)
    found = [archive / name for name in files]
    for path in found:
        path.write_text('Jahr,Betrag\n2025,37\n')
    # The files were there before the request.
    time.sleep(1.2)
    new = root / (OLD if scenario == 'same_name' else NEW)
    registry = tools.ToolRegistry(filesystem_allowed_roots=[tmp_path])
    for name, handler, effect in (
        ('file_search', tools._build_file_search_handler(archive, allowed_roots=(tmp_path,), include_principal_workspace=False),
         tools.ToolSideEffectClass.READ),
        ('file_read', tools._build_file_read_handler(tmp_path, allowed_roots=[tmp_path]), tools.ToolSideEffectClass.READ),
        ('file_write', tools._build_file_write_handler(tmp_path, allowed_roots=[tmp_path]), tools.ToolSideEffectClass.WRITE),
    ):
        registry.register(tools.ToolSpec(name, name, tools.ToolRiskLevel.LOW, effect, False, 10), handler)
    makes = scenario in {'make', 'same_name'}
    steps = [('request_tool_scope', {
        'capabilities': ['local_files'], 'tool_names': ['file_search', 'file_read', 'file_write'],
        'required_tool_names': ['file_write'] if makes else ['file_search'],
        'artifact_extensions': ['.csv'] if makes or evidence else [],
        'source_artifact_delivery_requested': bool(evidence),
        **({'source_artifact_request_evidence': evidence} if evidence else {})})]
    steps.append(('file_read', {'path': str(found[0])}) if scenario == 'read'
                 else ('file_search', {'pattern': 'steuer', 'root': str(archive)}))
    if makes:
        steps.append(('file_write', {'path': str(new), 'content': 'Jahr,Summe\n2025,37\n'}))
    marker = 'MEDIA:' if style == 'media' else ''
    lines = [] if not makes else ['**Neu**', f'MEDIA:{new}']
    for path in found:
        lines += [f'**{path.stem}**', f'{path.name} liegt im Archiv.' if style == 'name' else f'{marker}{path}']

    class Model:
        phase = 0
        asked_again = 0

        def create(self, **kwargs):
            if (reply := workflow_provider_reply(kwargs, completion=True)) is not None:
                return reply
            if 'select_artifact_delivery' in {row['name'] for row in kwargs.get('tools') or ()}:
                return call('select_artifact_delivery', {'status': 'selected', 'selected_ids': ['a0'], 'reason': 'x',
                                                         'required_html_variants': []})
            if not kwargs.get('tools') and self.phase < len(steps):
                return text('{}')
            self.asked_again += 'that this request only found' in str(kwargs['messages'][-1])
            self.phase += 1
            assert self.phase < 14, 'The request never ended'
            if self.phase <= len(steps):
                return call(*steps[self.phase - 1])
            return text('\n'.join(lines))

    return runtime, registry, Model(), new


def _send(runtime, registry, model, prompt, conversation, platform, turn_id=None, reply_context=None):
    from nullion.agent_orchestrator import AgentOrchestrator

    runtime.active_tool_registry, runtime.model_client = registry, model
    orchestrator = AgentOrchestrator(model_client=model)
    if platform == 'web':
        from fastapi.testclient import TestClient
        from nullion.web_app import create_app

        with TestClient(create_app(runtime, orchestrator, registry)) as client:
            data = client.post('/api/chat', json={'text': prompt, 'conversation_id': conversation}).json()
            return data['text'], {row['name']: client.get(row['url']).content for row in data['artifacts']}
    chat_id = conversation.partition(':')[2] if platform == 'telegram' else '90210'
    from nullion.config import NullionSettings, TelegramSettings
    from nullion.messaging_adapters import prepare_reply_for_platform_delivery
    from nullion.messaging_turn_graph import PlatformChatRequest, run_platform_chat_request

    response = run_platform_chat_request(runtime, PlatformChatRequest(
        text=prompt, conversation_id=conversation, platform=platform, chat_id=chat_id, turn_id=turn_id, request_id=turn_id,
        reply_context=reply_context,
        settings=NullionSettings(telegram=TelegramSettings(bot_token='123456:abcdefghijklmnopqrstuvwxyz',
                                                          operator_chat_id='90210', chat_enabled=True)),
        agent_orchestrator=orchestrator, allow_mini_agents=False, append_activity_trace=False))
    if platform == 'slack':
        delivery = prepare_reply_for_platform_delivery(response.text, principal_id=conversation,
                                                       artifact_paths=response.artifact_paths, tool_results=response.tool_results,
                                                       allow_attachments=bool(response.artifact_paths))
        return delivery.text or '', {path.name: path.read_bytes() for path in delivery.attachments}
    from nullion.telegram_app import _deliver_reply
    from nullion.telegram_turn_graph import plan_telegram_post_run_delivery

    texts, uploads = [], {}

    class Message:
        chat = SimpleNamespace(id=int(chat_id))
        message_id = 1

        async def reply_text(self, value, **options):
            texts.append(value)
            return SimpleNamespace(message_id=2)

        async def reply_document(self, document, **options):
            uploads[Path(options.get('filename') or document.name).name] = document.read()
            texts.append(options.get('caption') or '')
            return SimpleNamespace(message_id=3)

    plan = plan_telegram_post_run_delivery(
        text_for_ack=prompt, reply=response.text, artifact_paths=tuple(response.artifact_paths), runtime=runtime,
        conversation_id=conversation, decision_card=None, stream_final_reply=False, streaming_mode=None,
        final_only_streaming_mode=None)
    asyncio.run(_deliver_reply(Message(), response.text, artifact_paths=response.artifact_paths,
                               tool_results=response.tool_results, principal_id=conversation,
                               delivery_contract=plan.delivery_contract))
    return '\n'.join(texts), uploads


PLACES = [('web', 'web:found-files'), ('telegram', 'telegram:90210'), ('slack', 'slack:C0123456789')]


@pytest.mark.parametrize('platform, conversation', PLACES)
@pytest.mark.parametrize('language', ['de', 'ja'])
@pytest.mark.parametrize('scenario, files', [
    ('find', [OLD]), ('find', [OLD, OLDER]), ('read', [OLD])])
@pytest.mark.parametrize('style', ['media', 'path', 'name'])
def test_a_search_sends_nothing(tmp_path, monkeypatch, platform, conversation, language, scenario, files, style):
    runtime, registry, model, _ = _world(tmp_path, monkeypatch, conversation, scenario, style, files, None)
    _, sent = _send(runtime, registry, model, FIND[language], conversation, platform)
    assert sent == {}
    assert model.asked_again <= 1


@pytest.mark.parametrize('platform, conversation', PLACES)
@pytest.mark.parametrize('language', ['de', 'ja'])
@pytest.mark.parametrize('style', ['media', 'path', 'name'])
@pytest.mark.parametrize('scenario', ['make', 'same_name'])
def test_only_the_new_file_goes_out(tmp_path, monkeypatch, platform, conversation, language, style, scenario):
    runtime, registry, model, new = _world(tmp_path, monkeypatch, conversation, scenario, style, [OLD, OLDER], None)
    visible, sent = _send(runtime, registry, model, MAKE[language], conversation, platform)
    assert set(sent) == {new.name}, visible
    assert b'Summe' in sent[new.name], 'The old file with the same name was sent'


@pytest.fixture
def member(tmp_path, monkeypatch):
    import json

    from nullion import users

    people = tmp_path / 'people.json'
    people.write_text(json.dumps({'multi_user_enabled': True, 'users': [
        {'user_id': 'member_ana', 'display_name': 'Ana', 'role': 'member', 'workspace_id': 'workspace_ana',
         'telegram_chat_id': '70707'}]}))
    monkeypatch.setattr(users, '_USERS_PATH', people)
    monkeypatch.setenv('NULLION_TELEGRAM_OPERATOR_CHAT_ID', '90210')
    return 'telegram:70707'


@pytest.mark.parametrize('language', ['de', 'ja'])
def test_a_member_gets_the_file_that_was_made_for_them(tmp_path, monkeypatch, member, language):
    runtime, registry, model, new = _world(tmp_path, monkeypatch, member, 'make', 'media', [OLD], None)
    assert 'workspace_ana' in str(new)
    visible, sent = _send(runtime, registry, model, MAKE[language], member, 'telegram')
    assert set(sent) == {new.name}, visible
    assert b'Summe' in sent[new.name]


def test_a_member_never_gets_a_file_of_the_admin(tmp_path, monkeypatch, member):
    from nullion import chat_operator
    from nullion.artifacts import artifact_root_for_principal

    runtime, registry, model, _ = _world(tmp_path, monkeypatch, member, 'make', 'media', [OLD], None)
    private = artifact_root_for_principal('telegram:90210') / 'privat.csv'
    private.parent.mkdir(parents=True, exist_ok=True)
    private.write_text('Jahr,Betrag\n2025,99\n')
    assert 'workspace_admin' in str(private)
    monkeypatch.setattr(chat_operator, 'handle_chat_operator_message', lambda *args, **extra: f'Hier.\n\nMEDIA:{private}')
    visible, sent = _send(runtime, registry, model, MAKE['de'], member, 'telegram')
    assert sent == {} and '99' not in visible


@pytest.mark.parametrize('platform, conversation', PLACES)
@pytest.mark.parametrize('language', ['de', 'ja'])
def test_a_file_that_was_asked_for_is_sent(tmp_path, monkeypatch, platform, conversation, language):
    prompt, evidence = SEND[language]
    runtime, registry, model, _ = _world(tmp_path, monkeypatch, conversation, 'find', 'media', [OLD], evidence)
    visible, sent = _send(runtime, registry, model, prompt, conversation, platform)
    assert set(sent) == {OLD} and b'Betrag' in sent[OLD], visible
    assert model.asked_again == 0


@pytest.mark.parametrize('language', ['de', 'ja'])
def test_a_job_sends_its_report_and_not_what_it_found(tmp_path, monkeypatch, language):
    from nullion import crons
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.cron_delivery import cron_delivery_artifact_paths_from_result, run_single_agent_cron_turn

    conversation = 'telegram:90210'
    runtime, registry, model, new = _world(tmp_path, monkeypatch, conversation, 'make', 'media', [OLD, OLDER], None)
    monkeypatch.setattr(crons, '_RUNTIME_DB_PATH', tmp_path / 'jobs.db')
    job = crons.add_cron('Steuern', '0 12 * * 1-5', MAKE[language])
    result = run_single_agent_cron_turn(
        job, conversation, label='Scheduled task', orchestrator=AgentOrchestrator(model_client=model), runtime=runtime,
        tool_registry=registry, settings=SimpleNamespace(enabled_skill_packs=()), record_event=lambda *args, **extra: None)
    assert [Path(path).name for path in cron_delivery_artifact_paths_from_result(result)] == [new.name], result


@pytest.mark.parametrize('language', ['de', 'ja'])
def test_an_answer_stays_above_the_question_about_a_large_file(tmp_path, monkeypatch, language):
    monkeypatch.setenv('NULLION_TELEGRAM_ATTACHMENT_UPLOAD_LIMIT_BYTES', '5')
    runtime, registry, model, _ = _world(tmp_path, monkeypatch, 'telegram:90210', 'make', 'name', [OLD], None)
    visible, sent = _send(runtime, registry, model, MAKE[language], 'telegram:90210', 'telegram')
    assert sent == {} and 'Neu' in visible and 'upload limit' in visible, visible
    assert visible.index('Neu') < visible.index('upload limit')


def _write_three_files(model, new, answer):
    create, names = model.create, [new] + [new.with_name(f'neu-{number}.csv') for number in (2, 3)]

    def three_files(**kwargs):
        reply = create(**kwargs)
        for block in list(reply['content']):
            if 'MEDIA:' in str(block.get('text')):
                block['text'] = f'{answer}\n\n' + '\n'.join(f'**Teil {path.stem}**\nMEDIA:{path}' for path in names)
            if block.get('name') == 'file_write':
                reply['content'] += [{**block, 'id': path.stem, 'input': {**block['input'], 'path': str(path)}} for path in names[1:]]
        return reply

    model.create = three_files


@pytest.mark.parametrize('activity', [False, True])
@pytest.mark.parametrize('limit', ['5', '5000'])
@pytest.mark.parametrize('language', ['de', 'ja'])
def test_many_files_are_asked_about_once_below_the_answer(tmp_path, monkeypatch, language, limit, activity):
    monkeypatch.setenv('NULLION_TELEGRAM_ATTACHMENT_UPLOAD_LIMIT_BYTES', limit)
    monkeypatch.setenv('NULLION_MAX_AUTOMATIC_ATTACHMENT_BATCH', '2')
    runtime, registry, model, new = _world(tmp_path, monkeypatch, 'telegram:90210', 'make', 'name', [OLD], None)
    _write_three_files(model, new, 'Antwort.')
    if activity:
        from nullion import run_activity
        monkeypatch.setattr(run_activity, 'append_activity_trace_to_reply', lambda reply, **_: f'{reply}\n\nSpur')
    visible, sent = _send(runtime, registry, model, MAKE[language], 'telegram:90210', 'telegram')
    assert sent == {} and visible.count('I prepared') == 1, visible
    assert visible.index('Antwort') < visible.index('I prepared'), visible
    assert ('upload limit' in visible) == (limit == '5') and ('Spur' in visible) == activity, visible


@pytest.mark.parametrize('language', ['de', 'ja'])
def test_an_answer_stays_if_the_right_version_is_unclear(tmp_path, monkeypatch, language):
    from tests.e2e.test_quoted_reply_review_and_cleanup import call

    runtime, registry, model, new = _world(tmp_path, monkeypatch, 'telegram:90210', 'make', 'name', [OLD], None)
    create = model.create

    def two_versions(**kwargs):
        if 'select_artifact_delivery' in {row['name'] for row in kwargs.get('tools') or ()}:
            return call('select_artifact_delivery', {'status': 'unclear', 'selected_ids': [], 'reason': 'x', 'required_html_variants': []})
        reply = create(**kwargs)
        for block in list(reply['content']):
            if 'MEDIA:' in str(block.get('text')):  # The answer doesn't say which of the two it means.
                block['text'] = '\n'.join(line for line in block['text'].splitlines() if not line.startswith('MEDIA:'))
            if block.get('name') == 'file_write':
                reply['content'].append({**block, 'id': 'second', 'input': {**block['input'], 'path': str(new.with_name('neu-2.csv'))}})
        return reply

    model.create = two_versions
    visible, sent = _send(runtime, registry, model, MAKE[language], 'telegram:90210', 'telegram')
    assert sent == {} and 'Neu' in visible and 'which versions' in visible, visible


@pytest.mark.parametrize('platform, conversation, limit, asked', [
    ('telegram', 'telegram:90210', '5', 'compressed archive'), ('telegram', 'telegram:90210', '5000', 'neu.csv'),
    ('slack', 'slack:C0123456789', '5000', 'neu.csv')])
@pytest.mark.parametrize('language, answer', [
    ('de', 'Was soll ich als Nächstes tun?\n\n1. Bonn anrufen\n2. Berlin anrufen'), ('ja', '次はどうしますか？\n\n1. Bonn に電話\n2. 大阪に電話')])
def test_a_number_answers_the_question_about_files_and_not_the_answer_above_it(
        tmp_path, monkeypatch, platform, conversation, limit, asked, language, answer):
    monkeypatch.setenv('NULLION_TELEGRAM_ATTACHMENT_UPLOAD_LIMIT_BYTES', limit)
    monkeypatch.setenv('NULLION_MAX_AUTOMATIC_ATTACHMENT_BATCH', '2')
    runtime, registry, model, new = _world(tmp_path, monkeypatch, conversation, 'make', 'name', [OLD], None)
    _write_three_files(model, new, answer)
    visible, _ = _send(runtime, registry, model, MAKE[language], conversation, platform, turn_id='eins')
    assert 'I prepared' in visible and '1. Bonn' not in visible, visible
    seen, create = [], model.create
    model.create = lambda **kwargs: seen.append(str(kwargs['messages'])) or create(**kwargs)
    _send(runtime, registry, model, '1', conversation, platform, turn_id='zwei')
    picked = [re.split('option 1:|selection 1:', text, maxsplit=1)[1][:150] for text in seen if re.search('option 1:|selection 1:', text)]
    assert picked and all(asked in text and 'Bonn' not in text for text in picked), picked or 'no option was picked'


@pytest.mark.parametrize('platform, conversation', PLACES)
@pytest.mark.parametrize('suffix', ['.pdf', '.csv'])
@pytest.mark.parametrize('prompt, says', [('Bericht?', 'Zwei Preise sind gefallen.'), ('レポートは？', '価格が二つ下がりました。')])
@pytest.mark.parametrize('case', ['same', 'quoted', 'quoted_another', 'changed', 'not_sent', 'other_format', 'other_format_of_the_last_answer', 'with_a_writer'])
def test_a_job_s_report_comes_again_with_its_file(tmp_path, monkeypatch, platform, conversation, suffix, prompt, says, case):
    """The result arrived after the message that this question follows, and the model read its path in a program's result."""
    from nullion.artifacts import artifact_root_for_principal
    from nullion.cron_delivery import record_cron_delivery_chat_turn
    from nullion.tools import create_plugin_tool_registry, register_workspace_plugin
    from tests.e2e.test_quoted_reply_review_and_cleanup import call, isolate, text
    from tests.workflow_provider_protocol import turn_relationship_reply, workflow_provider_reply

    runtime = isolate(tmp_path, monkeypatch)
    monkeypatch.setenv('NULLION_WORKSPACE_STORAGE_ROOT', str(tmp_path / 'workspaces'))
    registry = register_workspace_plugin(create_plugin_tool_registry(workspace_root=tmp_path), workspace_root=tmp_path)
    report = artifact_root_for_principal(conversation) / f'preise{suffix}'
    report.parent.mkdir(parents=True, exist_ok=True)
    if suffix == '.pdf':
        from pypdf import PdfWriter

        pdf = PdfWriter()
        pdf.add_blank_page(width=200, height=200)
        pdf.write(report)
    else:
        report.write_text('Ware,Preis\nTee,3\n')
    if platform != 'telegram' and case.startswith('quoted'):
        pytest.skip('Slack passes no quoted message on, and the web chat has another form for it')
    told, writer = [], ['file_write'] if case == 'with_a_writer' else []

    class Model:
        started = False
        step = 0

        def create(self, **kwargs):
            if reply := turn_relationship_reply(kwargs, 'follow_up') or workflow_provider_reply(kwargs, completion=True):
                return reply
            if not kwargs.get('tools'):
                return text('{}')
            if not self.started:
                return text('OK' + (f'\n\nMEDIA:{report}' if case == 'other_format_of_the_last_answer' else ''))
            self.step += 1
            assert self.step < 9, 'The request never ended'
            if self.step == 1:
                return call('request_tool_scope', {
                    'capabilities': ['conversation_history'], 'tool_names': ['chat_history_search', *writer],
                    'source_artifact_delivery_requested': True, 'source_artifact_request_evidence': prompt,
                    **({'artifact_extensions': ['.docx']} if case.startswith('other_format') else {}),
                    'required_outcomes': [{'id': 'report', 'kind': 'artifact', 'description': 'X'}]})
            if self.step == 2:
                # Before the lookup, as a model may attach the file right after it.
                assert 'also give the main findings' in str(kwargs['messages'])
                return call('chat_history_search', {'query': 'Preise', 'limit': 5})
            if self.step == 3:
                return {**call('request_tool_scope', {'capabilities': ['conversation_history'], 'outcome_updates': [
                    {'id': 'report', 'status': 'verified', 'evidence': [{
                        'invocation_id': 'code-mode-1', 'json_pointer': '/native_artifact_receipts/0/artifact/path',
                        'value': str(report)}]}]})}
            told.append(str(kwargs['messages']))
            return text(says)

    model = Model()
    _send(runtime, registry, model, 'Start', conversation, platform, turn_id='eins')
    result = record_cron_delivery_chat_turn(
        runtime.store, SimpleNamespace(id='job-1', name='Preise', workspace_id='workspace_admin'), conversation_id=conversation,
        delivery_channel=platform, delivered_text=f'**Preise**\n\n{says}\n\n' + (
            f'{report.name} is not attached.' if case == 'not_sent' else f'MEDIA:{report}'))
    if case == 'changed':
        os.utime(report, (time.time() + 60,) * 2)
    model.started = True
    visible, sent = _send(runtime, registry, model, prompt, conversation, platform, turn_id='zwei', reply_context={
        'quoted': {'reply_to_turn_id': result['turn_id']}, 'quoted_another': {'reply_to_turn_id': 'eins'}}.get(case))
    if case not in {'same', 'quoted'}:
        assert sent == {} and 'The runtime selected the saved file' not in told[0], told[0][-3000:]
        return
    assert sent == {report.name: report.read_bytes()} and says in visible, (visible, told[-1:])
    assert model.step == 4 and 'The runtime selected the saved file' in told[0] and 'outcome_validation_error' not in told[0]
