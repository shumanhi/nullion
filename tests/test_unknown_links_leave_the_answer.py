"""A link that nobody showed is taken out. The answer around it stays."""
from types import SimpleNamespace

import pytest

from nullion.agent_turn.reply import _drop_unknown_links
from nullion.request_outcomes import answer_without_links
from nullion.tools import ToolResult

READ, GUESSED, GIVEN = 'https://zoo.test/panda', 'https://made.test/up', 'https://mine.test/list?a=1&b=2'


def _publish(text, unverified):
    page = {'status': 'completed', 'requested_url': READ, 'page_url': READ, 'read_kind': 'text'}
    read = ToolResult('r', 'browser_read_pages', 'completed', {
        'result_kind': 'browser_page_collection', 'pages': [page],
        'documents': [{'url': READ, 'text': 'Der Rote Panda.', 'links': []}]}, None)
    turn = SimpleNamespace(results=[read], state={'user_message': f'Vergleiche mit {GIVEN}'})
    parsed = SimpleNamespace(content=[{'type': 'text', 'text': text}])
    attempt = SimpleNamespace(response={'stop_reason': 'end_turn', 'content': parsed.content})
    _drop_unknown_links(turn, attempt, parsed, unverified)
    assert attempt.response['content'] is parsed.content or attempt.response['content'] == parsed.content
    return parsed.content[0]['text']


def test_only_the_unknown_link_goes():
    text = f'Der Rote Panda lebt im [Himalaya]({GUESSED}).\n\n- [Zoo]({READ})\n- {GUESSED}\n\nDeine Liste: {GIVEN}'
    assert _publish(text, {READ, GUESSED, GIVEN}) == (
        f'Der Rote Panda lebt im Himalaya.\n\n- [Zoo]({READ})\n\nDeine Liste: {GIVEN}')


@pytest.mark.parametrize('text', ['Zwei Bilder von Roten Pandas.', f'Bild vom [Zoo]({READ})'])
def test_an_answer_with_nothing_unknown_goes_out_unchanged(text):
    assert _publish(text, {READ} if READ in text else set()) == text


def test_an_answer_of_nothing_but_unknown_links_says_so():
    assert _publish(f'- {GUESSED}\n- <{GUESSED}>', {GUESSED}) == 'I couldn’t verify those source links.'


def test_words_and_other_lines_stay_as_they_are():
    text = f'Eins\n\n---\n\n**[Zwei]({GUESSED})** und {GUESSED}.\n| a | b |'
    kept = answer_without_links(text, {GUESSED})
    assert kept.startswith('Eins\n\n---\n\n') and 'Zwei' in kept and 'made.test' not in kept and kept.endswith('| a | b |')
