"""An answer that came from a file is never replaced by the name of that file, in any app."""
from types import SimpleNamespace

import pytest

from nullion import chat_operator, platform_chat, web_app
from nullion.tools import ToolResult

ANSWERS = [
    'Page views rose 15.5% (71 to 82), while requests fell 66.3%.',
    'Las visitas subieron un 15,5 % y las solicitudes bajaron.',
    '\u95b2\u89a7\u6570\u306f71\u304b\u308982\u306b\u5897\u3048\u307e\u3057\u305f\u3002',
]


def _results(path, content=None):
    """A search by name and a read, as they are kept with the finished turn: only the start of a long file."""
    rows = [
        ToolResult('scope', 'request_tool_scope', 'completed', {'artifact_extensions': [], 'read_only_local_scope': True}),
        ToolResult('search', 'file_search', 'completed', {
            'matches': [str(path)], 'match_details': [{'path': str(path), 'match_type': 'filename'}], 'search_contents': False}),
    ]
    if content is not None:
        rows.append(ToolResult('read', 'file_read', 'completed', {'path': str(path), **content}))
    return rows


SHORT, LONG = {'content': '<h1>Traffic</h1>'}, {'preview': '{"content": "<h1>Traffic</h1>', 'original_chars': 36700}


@pytest.mark.parametrize('answer', ANSWERS)
@pytest.mark.parametrize('content', [SHORT, LONG, {}, None])
@pytest.mark.parametrize('platform', ['telegram', 'slack', 'discord', 'web'])
def test_the_delivered_text_is_the_answer(tmp_path, monkeypatch, platform, content, answer):
    path = tmp_path / 'traffic.html'
    path.write_text('<h1>Traffic</h1>', encoding='utf-8')
    rows = [{'invocation_id': row.invocation_id, 'tool_name': row.tool_name, 'status': row.status, 'output': row.output}
            for row in _results(path, content)]
    store = SimpleNamespace(list_recent_conversation_events=lambda conversation_id, *, event_type=None, limit=25: [
        {'user_message': 'q', 'assistant_reply': answer, 'tool_results': rows}])
    monkeypatch.setattr(chat_operator, 'handle_chat_operator_message', lambda *args, **kwargs: answer)
    response = platform_chat.run_platform_chat_request(SimpleNamespace(store=store), platform_chat.PlatformChatRequest(
        platform=platform, conversation_id='one', text='q'))
    assert response.text == answer and response.artifact_paths == []


@pytest.mark.parametrize('answer', ANSWERS)
@pytest.mark.parametrize('content', [SHORT, LONG, {}, None])
def test_every_step_on_the_way_keeps_the_answer(tmp_path, answer, content):
    path = tmp_path / 'traffic.html'
    results = _results(path, content)
    assert chat_operator._sanitize_chat_reply(prompt='q', reply=answer, tool_results=results) == answer
    assert chat_operator._local_discovery_results_reply(answer, (str(path),), results) == answer
    assert (web_app._web_local_discovery_reply_for_tool_results(results, reply=answer) or answer) == answer


@pytest.mark.parametrize('content', [LONG, None])
@pytest.mark.parametrize('before,after,left', [
    ('{answer}\n', '', '{answer}\n'), ('{answer} ', '', '{answer}\n'), ('{answer}\n`', '`', '{answer}\n'),
    ('{answer} **', '**', '{answer}\n'), ('See old-traffic.html.\n', '', 'See old-traffic.html.\n')])
def test_a_found_file_that_the_answer_wanted_to_send_is_named_as_not_attached(tmp_path, content, before, after, left):
    path = tmp_path / 'traffic.html'
    text = before.format(answer=ANSWERS[0]) + f'MEDIA:{path}' + after
    reply = chat_operator._local_discovery_results_reply(text, (str(path),), _results(path, content))
    assert reply == left.format(answer=ANSWERS[0]) + '`traffic.html` (not attached)'


@pytest.mark.parametrize('reply', ['', None, '(no reply)', 'Done \u2014 attached the requested file.', "I couldn't attach the requested file."])
def test_without_an_answer_the_found_files_are_named(tmp_path, reply):
    path = tmp_path / 'traffic.html'
    assert chat_operator._local_discovery_results_reply(reply, (str(path),), _results(path)) == 'I found 1 file:\n- traffic.html'
