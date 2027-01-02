"""Automatic Telegram poll recovery must keep chat quiet across repeated rebuilds."""

import os
import time
from types import SimpleNamespace

import pytest

pytestmark = pytest.mark.skipif(os.environ.get('NULLION_RUN_E2E') != '1', reason='Container E2E')


@pytest.mark.parametrize('error_name', ['Conflict', 'TimedOut'])
def test_repeated_polling_failures_rebuild_without_false_online_messages(tmp_path, monkeypatch, error_name):
    from telegram import error
    from nullion import telegram_entrypoint

    attempts, builds, delays, sent = [], [], [], []
    env = tmp_path / '.env'
    env.write_text('NULLION_TELEGRAM_CHAT_ENABLED=true\n')
    env.chmod(0o600)

    def poll():
        attempts.append(None)
        if len(attempts) > 6:
            raise KeyboardInterrupt
        raise getattr(error, error_name)('fixture polling failure')

    def build(**kwargs):
        builds.append(kwargs)
        return SimpleNamespace(run_polling=poll, bot_token='fixture', operator_chat_id='42')

    async def send(*args):
        sent.append(args)

    monkeypatch.setattr(telegram_entrypoint, '_send_operator_telegram_delivery', send)
    monkeypatch.setattr(telegram_entrypoint.signal, 'signal', lambda *_: None)
    # Only this module's pause is replaced. Other threads use the shared time module too.
    monkeypatch.setattr(telegram_entrypoint, 'time', SimpleNamespace(**{**vars(time), 'sleep': delays.append}))
    with pytest.raises(KeyboardInterrupt):
        telegram_entrypoint.main(checkpoint_path=tmp_path/'runtime.db', env_path=env,
            service_builder=build, max_backoff_seconds=8)
    assert len(builds) == 3 and len(attempts) == 7
    assert delays == [1, 2, 4, 8, 8, 8]
    assert sent == []


@pytest.mark.asyncio
@pytest.mark.parametrize("ingress", ["text", "caption", "album"])
async def test_telegram_restart_bypasses_model_when_a_turn_is_active(tmp_path, monkeypatch, ingress):
    import asyncio
    from nullion import operator_commands, telegram_app
    from nullion.config import load_settings
    from nullion.runtime import bootstrap_persistent_runtime

    monkeypatch.setenv('NULLION_HOME', str(tmp_path))
    settings = load_settings(env={
        'NULLION_TELEGRAM_BOT_TOKEN': '123456:abcdefghijklmnopqrstuvwxyz',
        'NULLION_TELEGRAM_OPERATOR_CHAT_ID': '42',
        'NULLION_TELEGRAM_CHAT_ENABLED': 'true',
    })
    runtime = bootstrap_persistent_runtime(tmp_path/'runtime.db')
    model_calls, replies, restarts = [], [], []
    expected_ingress_id = 'telegram-media-group:42:album-restart' if ingress == 'album' else 'telegram-update:9'

    def unavailable(**kwargs):
        model_calls.append(kwargs)
        raise TimeoutError('fixture model unavailable')

    service = telegram_app.ChatOperatorService(runtime=runtime, settings=settings,
        bot_token=settings.telegram.bot_token, operator_chat_id='42',
        model_client=SimpleNamespace(create=unavailable))
    await service._turn_dispatch_tracker.register('telegram:42', 'An active request', turn_id='active')

    def restart():
        # A service manager can replace Telegram before the handler returns.
        restored = bootstrap_persistent_runtime(tmp_path/'runtime.db')
        assert restored.store.has_conversation_ingress_id('telegram:42', expected_ingress_id)
        restarts.append(True)
        return 'Restart requested.'

    async def deliver(message, reply, **kwargs):
        replies.append(reply)

    monkeypatch.setattr(operator_commands, '_begin_gateway_restart_notice', lambda: None)
    monkeypatch.setattr(operator_commands, '_schedule_desktop_reload_for_restart', lambda **kwargs: None)
    monkeypatch.setattr(operator_commands, '_restart_launchd_service_if_available', restart)
    monkeypatch.setattr(telegram_app, '_deliver_reply', deliver)
    async def download_attachments(*args, **kwargs):
        return []

    monkeypatch.setattr(telegram_app, '_download_telegram_attachments', download_attachments)
    monkeypatch.setattr(telegram_app, '_download_telegram_attachment_messages', download_attachments)
    monkeypatch.setattr(telegram_app, '_TELEGRAM_MEDIA_GROUP_DEBOUNCE_SECONDS', 0.01)
    message = SimpleNamespace(text='/restart' if ingress == 'text' else None,
        caption=None if ingress == 'text' else '/restart',
        photo=[] if ingress == 'text' else [object()], message_id=9, chat_id=42,
        media_group_id='album-restart' if ingress == 'album' else None,
        chat=SimpleNamespace(id=42), from_user=SimpleNamespace(id=42))
    updates = [SimpleNamespace(update_id=9, message=message)]
    if ingress == 'album':
        first = SimpleNamespace(**{**vars(message), 'caption': None, 'message_id': 8})
        updates.insert(0, SimpleNamespace(update_id=8, message=first))

    async def receive(target):
        await asyncio.gather(*(target.on_message(update, SimpleNamespace(bot=None)) for update in updates))

    await receive(service)
    restored = bootstrap_persistent_runtime(tmp_path/'runtime.db')
    rebuilt = telegram_app.ChatOperatorService(runtime=restored, settings=settings,
        bot_token=settings.telegram.bot_token, operator_chat_id='42',
        model_client=SimpleNamespace(create=unavailable))
    await receive(rebuilt)
    assert not model_calls and restarts == [True] and replies == ['Restart requested.']


@pytest.mark.asyncio
async def test_telegram_update_bypasses_blocked_conversation_admission(tmp_path, monkeypatch):
    import asyncio
    import threading
    from nullion import operator_commands, telegram_app
    from nullion.config import load_settings
    from nullion.runtime import bootstrap_persistent_runtime
    from nullion.update_notifications import update_text
    from tests.telegram_status_line import status_line_bot

    monkeypatch.setenv('NULLION_HOME', str(tmp_path))
    settings = load_settings(env={
        'NULLION_TELEGRAM_BOT_TOKEN': '123456:abcdefghijklmnopqrstuvwxyz',
        'NULLION_TELEGRAM_OPERATOR_CHAT_ID': '42',
        'NULLION_TELEGRAM_CHAT_ENABLED': 'true',
    })
    runtime = bootstrap_persistent_runtime(tmp_path/'runtime.db')
    model_calls, replies, updates = [], [], []

    def unavailable(**kwargs):
        model_calls.append(kwargs)
        raise TimeoutError('fixture model unavailable')

    def update_backend(**kwargs):
        updates.append(kwargs['ignore_check_failures'])
        return SimpleNamespace(success=True, from_version='fixture', to_version='fixture', restart_needed=False, steps=[])

    async def deliver(message, reply, **kwargs):
        replies.append(reply)

    service = telegram_app.ChatOperatorService(runtime=runtime, settings=settings,
        bot_token=settings.telegram.bot_token, operator_chat_id='42',
        model_client=SimpleNamespace(create=unavailable))
    tracker = service._turn_dispatch_tracker
    active = await tracker.register('telegram:42', '確認中の依頼', turn_id='active')
    admission = tracker._admission_locks.setdefault('telegram:42', asyncio.Lock())
    monkeypatch.setattr(operator_commands, '_run_update_flow', update_backend)
    monkeypatch.setattr(telegram_app, '_deliver_reply', deliver)
    # Another process saved something. A large history takes seconds to reload, and the first reply waited for that.
    runtime.checkpoint()
    steps, checking = [], threading.Event()

    def reload(path):
        assert checking.wait(2), 'the first reply waited for the reload'
        steps.append('reload')
        return runtime.store

    async def first_reply(text, **kwargs):
        steps.append(text)
        checking.set()
        return SimpleNamespace(edit_text=first_edit, delete=first_edit)

    async def first_edit(*args, **kwargs):
        return True

    monkeypatch.setattr(telegram_app, 'load_runtime_store', reload)
    monkeypatch.setattr(telegram_app, '_CHECKPOINT_FILE_SIGNATURES', {})
    monkeypatch.setattr(telegram_app, '_CHECKPOINT_REFRESH_ATTEMPT_AT', {})
    runtime.last_checkpoint_file_signature = None
    message = SimpleNamespace(text='/update', caption=None, message_id=10, chat_id=42,
        chat=SimpleNamespace(id=42), from_user=SimpleNamespace(id=42), reply_text=first_reply,
        is_topic_message=False, get_bot=lambda: status_line_bot(first_reply))
    ingress = SimpleNamespace(update_id=10, message=message)
    async with admission:
        await asyncio.wait_for(service.on_message(ingress, SimpleNamespace(bot=None)), timeout=3)
    assert not model_calls and updates == [False]
    assert replies == [update_text('current', current='fixture')]
    assert 'Checking for updates' in steps[0] and steps[1] == 'reload'
    assert active.publication_gate.can_publish()
