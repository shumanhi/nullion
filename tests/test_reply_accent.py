"""Every chat reply follows the saved emoji setting, short or long, and never by its words."""
from types import SimpleNamespace

import pytest
from hypothesis import given, strategies as st

from nullion import chat_text, messaging_turn_graph as graph
from nullion.chat_text import finish_chat_reply, starts_with_icon
from nullion.platform_chat import PlatformChatRequest, PlatformChatResponse
from nullion.preferences import Preferences
from nullion.tools import ToolResult

LEVELS = ('none', 'minimal', 'standard', 'expressive')


def result(name, output=None, status='completed'):
    return ToolResult('i-' + name, name, status, output or {})


@pytest.fixture
def level(monkeypatch):
    def choose(value):
        monkeypatch.setattr(chat_text, '_presentation_preferences',
                            lambda preferences=None: preferences or Preferences(emoji_level=value))
    return choose


@pytest.mark.parametrize('kind,shown', [('reply', 'e'), ('question', 'se'), ('scheduled', 'se'), ('email', 'se'),
                                        ('success', 'mse'), ('warning', 'mse'), ('error', 'mse')])
def test_the_level_decides_which_kinds_get_an_emoji(kind, shown):
    for name in LEVELS:
        reply = finish_chat_reply('完了しました。', message_kind=kind, preferences=Preferences(emoji_level=name))
        assert starts_with_icon(reply) is (name[0] in shown) and reply.endswith('完了しました。')


@given(st.text(st.characters(codec='utf-8', exclude_categories=('Cs', 'Cc'), exclude_characters='`[]|<>&*_#~'), min_size=1, max_size=60)
       .filter(lambda text: text.strip()), st.sampled_from(LEVELS), st.sampled_from(('reply', 'question', 'error')))
def test_an_accent_is_added_once_and_the_words_stay(text, name, kind):
    prefs = Preferences(emoji_level=name)
    once = finish_chat_reply(text, message_kind=kind, preferences=prefs)
    assert finish_chat_reply(once, message_kind=kind, preferences=prefs) == once
    plain = chat_text.strip_emoji_characters
    assert ''.join(plain(once).split()) == ''.join(plain(text).split())


@pytest.mark.parametrize('results,fulfilled,kind', [
    ([result('email_read')] * 3 + [result('email_read', status='failed')], False, 'warning'),
    ([result('email_read')] * 3 + [result('email_read', status='failed')], None, 'warning'),
    ([result('email_read')] * 3 + [result('email_read', status='failed')], True, 'email'),
    ([result('any', {'action_receipt': {'object_type': 'email'}})], False, 'warning'),
    ([result('any', {'action_receipt': {'object_type': 'email'}})], True, 'email'),
    ([result('email_read', status='failed')], None, 'error'),
    ([result('request_tool_scope'), result('email_read', status='failed')], False, 'error'),
    ([result('email_read'), result('model_tools', status='failed')], None, 'error'),
])
def test_a_useful_answer_is_never_marked_as_an_error(results, fulfilled, kind):
    assert graph.reply_kind(results, fulfilled=fulfilled) == kind


def test_an_emoji_of_its_own_is_enough_and_blocks_and_files_stay_intact():
    prefs = Preferences(emoji_level='expressive')
    assert finish_chat_reply('Hola 👋 ¿Qué tal?', preferences=prefs) == 'Hola 👋 ¿Qué tal?'
    # Emoji inside code or a check box are content, no accent.
    assert finish_chat_reply('Run `echo 🦊`.', preferences=prefs) == '💬 Run `echo 🦊`.'
    assert finish_chat_reply('- 牛乳\n- 卵', preferences=prefs) == '💬\n\n- 牛乳\n- 卵'
    assert finish_chat_reply('```\nx\n```', preferences=prefs) == '💬\n\n```\nx\n```'
    table = '| 項目 | 値 |\n|---|---|\n| A | 1 |'
    assert finish_chat_reply(table, preferences=prefs) == '💬\n\n' + table
    assert finish_chat_reply('MEDIA:/tmp/a.pdf', preferences=prefs) == 'MEDIA:/tmp/a.pdf'


@pytest.mark.parametrize('platform', ['web', 'telegram', 'slack', 'discord'])
@pytest.mark.parametrize('facts,icon', [
    ({}, '💬'),
    ({'needs_input': True}, '❓'),
    ({'tool_results': [result('list_live_trackers')]}, '🔔'),
    ({'tool_results': [result('any', {'action_receipt': {'object_type': 'cron'}})]}, '⏰'),
    ({'tool_results': [result('any', {'action_receipt': {'object_type': 'setting'}})]}, '✅'),
    ({'tool_results': [result('email_search')]}, '✉️'),
    ({'tool_results': [result('web_fetch')]}, '🔎'),
    ({'tool_results': [result('web_fetch'), result('model_tools', status='failed')]}, '❌'),
    ({'tool_results': [result('web_fetch', status='failed')], 'fulfilled': True}, '💬'),
])
def test_every_client_gets_the_accent_of_the_turns_own_facts(monkeypatch, level, platform, facts, icon):
    monkeypatch.setattr(graph, '_run_platform_chat_request', lambda *_: PlatformChatResponse(text='Listo.', **facts))
    request = PlatformChatRequest(platform=platform, text='hola', chat_id='1')
    level('expressive')
    assert graph.run_platform_chat_request(SimpleNamespace(store=None), request).text == f'{icon} Listo.'
    level('none')
    assert graph.run_platform_chat_request(SimpleNamespace(store=None), request).text == 'Listo.'


def test_a_setup_tip_keeps_the_answers_own_accent(monkeypatch, level):
    monkeypatch.setattr(graph, '_run_platform_chat_request', lambda *_: PlatformChatResponse(text='Listo.'))
    monkeypatch.setattr('nullion.web_research_policy.search_key_tip', lambda *_, **__: '💡 Setup tip: x')
    request = PlatformChatRequest(platform='web', text='hola', chat_id='1')
    level('expressive')
    assert graph.run_platform_chat_request(SimpleNamespace(store=None), request).text == '💬 Listo.\n\n💡 Setup tip: x'
    level('none')
    assert graph.run_platform_chat_request(SimpleNamespace(store=None), request).text == 'Listo.\n\nSetup tip: x'


@pytest.mark.parametrize('facts', [{'reply_already_sent': True}, {'suspended_for_approval': True}, {'native_table_markdown': '|a|'}])
def test_a_streamed_answer_an_approval_and_a_native_table_stay_as_they_are(monkeypatch, level, facts):
    level('expressive')
    monkeypatch.setattr(graph, '_run_platform_chat_request', lambda *_: PlatformChatResponse(text='Listo.', **facts))
    request = PlatformChatRequest(platform='telegram', text='hola', chat_id='1')
    assert graph.run_platform_chat_request(SimpleNamespace(store=None), request).text == 'Listo.'


def test_what_a_client_says_itself_follows_the_setting_too(level):
    from nullion.session_stop import stop_session_reply
    from nullion.error_text import UNEXPECTED_ERROR
    from nullion.web_app import _chat_error_text, _finished_resume

    level('expressive')
    assert stop_session_reply(2) == '✅ Stopped 2 active tasks in this session.'
    assert stop_session_reply(0).startswith('💬 ')
    assert _chat_error_text(ValueError('kaputt')) == f'❌ Error: {UNEXPECTED_ERROR}'
    assert _finished_resume({'type': 'message', 'text': 'Hecho.'})['text'] == '💬 Hecho.'
    card = {'type': 'approval_required', 'text': 'x'}
    assert _finished_resume(card) is card and _finished_resume(None) is None
    level('none')
    assert stop_session_reply(1) == 'Stopped 1 active task in this session.'
    assert _chat_error_text(ValueError('kaputt')) == f'Error: {UNEXPECTED_ERROR}'


def test_a_decision_drops_its_icons_with_the_setting_but_keeps_the_reviewed_text(level, monkeypatch):
    from nullion import telegram_app

    display = SimpleNamespace(title='✉️ Send', label='email', detail='Hi 🎉', is_web_request=False)
    monkeypatch.setattr(telegram_app, 'approval_display_from_request', lambda approval: display)
    monkeypatch.setattr(telegram_app, '_approval_detail', lambda *args: 'Hi 🎉')
    approval = SimpleNamespace(approval_id='a', action='email_send', request_kind='x', context={}, resource=None)
    level('expressive')
    assert telegram_app._approval_decision_messages(approval, 'allow_once')[1].startswith('✅ ✉️ Approved')
    level('none')
    shown = telegram_app._approval_decision_messages(approval, 'deny')[1]
    assert shown.startswith('Denied') and 'Hi 🎉' in shown


def test_the_prompt_asks_for_an_emoji_in_short_replies_only_at_the_liveliest_level():
    from nullion.preferences import build_presentation_prompt

    for name in LEVELS:
        assert ('even one sentence or a question' in build_presentation_prompt(Preferences(emoji_level=name))) is (name == 'expressive')
