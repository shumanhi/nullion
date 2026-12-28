"""Real shared runner, SQLite, local terminal and client rendering boundaries."""
import asyncio
from datetime import UTC, datetime
import os
from types import SimpleNamespace

import pytest


pytestmark = pytest.mark.skipif(os.environ.get('NULLION_RUN_E2E') != '1', reason='Container E2E')


@pytest.mark.parametrize('detached', [False, True])
@pytest.mark.parametrize('subject', ['Field report', '現地調査'])
def test_real_approval_callback_edits_one_email_review(tmp_path, monkeypatch, subject, detached):
    from nullion import telegram_app
    from nullion.approvals import create_approval_request
    from nullion.config import NullionSettings, TelegramSettings
    from tests.e2e.test_quoted_reply_review_and_cleanup import isolate
    runtime = isolate(tmp_path,monkeypatch)
    approval = create_approval_request(requested_by='telegram:123', action='use_tool',
        resource='tool:email_send',request_kind='capability_grant',context={
            'tool_name':'email_send','tool_permission_scope':'exact_invocation',
            'tool_arguments':{'to':'reader@example.test','subject':subject,
                'body':'Plain fallback','html_body':'<p>Report contents</p>'},
            'html_preview_path':'preview.html'})
    runtime.store.add_approval_request(approval)
    edits = []
    class Message:
        chat = SimpleNamespace(id=123)
        message_id = 1
        document = SimpleNamespace(file_name='preview.html') if detached else None
        caption = None
        async def edit_text(self, text, **kw):
            if detached:
                from telegram.error import BadRequest
                raise BadRequest('There is no text in the message to edit')
            edits.append(text)
        async def edit_caption(self, text, **kw):
            assert kw.get('reply_markup') is None
            edits.append(text)
        async def reply_text(self, text, **kw): edits.append(text)
    class Query:
        message = Message()
        from_user = SimpleNamespace(id=123)
        data = telegram_app._build_callback_data(kind='approval',action='allow_once',record_id=approval.approval_id)
        async def answer(self, *args, **kw): pass
    settings = NullionSettings(telegram=TelegramSettings(bot_token='123456:abcdefghijklmnopqrstuvwxyz',operator_chat_id='123',chat_enabled=True))
    service = telegram_app.ChatOperatorService(runtime,'123456:abcdefghijklmnopqrstuvwxyz','123',settings)
    asyncio.run(service.on_callback_query(SimpleNamespace(callback_query=Query()),None))
    visible = '\n'.join(edits)
    expected_copies = 0 if detached else 1
    assert visible.count('Email draft:') == expected_copies, visible
    assert visible.count(subject) == expected_copies and visible.count('reader@example.test') == expected_copies, visible
    assert 'Approved' in visible
    assert str(runtime.store.get_approval_request(approval.approval_id).status).lower().endswith('approved')
